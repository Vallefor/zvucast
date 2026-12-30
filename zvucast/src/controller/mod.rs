//! Контроллер: HTTP API + WS-сервер для агентов. Держит Registry и StateStore
//! (зоны, мета узлов), принимает телеметрию/события по WS, мультиплексирует
//! команды (Start/Stop) и пушит SetEndpoints/SetMix/SetChannelMap; зонный пушер
//! дополнительно гоняет Start/Stop по diff «играющего множества» и факту
//! re-hello узлов.
//! Task 10: трансфер роли мастера online-узлу (POST /api/master/transfer) и
//! статус мастера (GET /api/master).

mod nodes;
mod pusher;
mod transfer;
mod updates;
mod ws;
mod zones;

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::Path as FsPath;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Json, Path, Request};
use axum::http::{header, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::Router;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::{watch, Mutex};
use zproto::CtlMsg;

use crate::discovery;
use crate::registry::{Registry, RegistryError};
use crate::state::{State as MasterState, StateStore};
use crate::update::ReleaseCache;
use crate::uplink::ActiveLink;

#[cfg(test)]
use self::nodes::merge_setup;
pub use self::pusher::{spawn_endpoint_pusher, spawn_silence_ticker};

use self::nodes::{
    get_dscp, list_nodes, node_start, node_stop, patch_node, set_dscp, start_all, stop_all,
};
use self::transfer::{
    master_info, master_transfer, precheck_bound, TRANSFER_WAIT_TIMEOUT,
};
use self::updates::{get_release, node_update, update_all};
use self::ws::ws_handler;
use self::zones::{create_zone, delete_zone, list_zones, patch_zone, zone_start, zone_stop};

/// Телеметрия старше этого таймаута → узел в offline по sweep.
const SWEEP_TIMEOUT: Duration = Duration::from_secs(5);

/// Дебаунс пуша SetEndpoints: серия изменений реестра (hello/offline) должна
/// схлопнуться в один пуш, а не гнать штурм команд.
const PUSH_DEBOUNCE: Duration = Duration::from_secs(1);

/// DSCP по умолчанию для RTP-потока (CS5 — voice-admitted; см. spec DSCP).
const DEFAULT_DSCP: u8 = 40;

/// Продакшен-конфиг. Контроллер только читает `sync_interface`, файл не переписывает.
pub const CONFIG_PATH: &str = "/etc/zvucast.toml";

/// Пауза между попытками дождаться `/etc/zvucast.toml` на старте.
const CONFIG_RETRY: Duration = Duration::from_millis(250);

type CmdResult = Result<Json<Value>, (StatusCode, String)>;

#[derive(Clone)]
pub struct AppState {
    pub(super) reg: Arc<Mutex<Registry>>,
    pub(super) dscp: Arc<AtomicU8>,
    pub(super) store: Arc<Mutex<StateStore>>,
    /// Счётчик мутаций state — второй триггер pusher'а (первый — версия
    /// реестра). Бампится в `update_state` после каждой записи.
    state_version: watch::Sender<u64>,
    /// Собственный listen-адрес — для GET /api/master. run() подставляет
    /// реальный; конструкторы дают дефолт.
    pub(super) listen_addr: String,
    /// Локальный стоп контроллера после успешного трансфера. По умолчанию —
    /// `systemctl disable --now` через 500 мс в отдельном потоке (чтобы ответ
    /// REST успел уйти). Тесты подменяют заглушкой: systemd не трогаем.
    pub(super) post_transfer_stop: Arc<dyn Fn() + Send + Sync>,
    /// Ожидание поднятия контроллера на цели трансфера. По умолчанию
    /// TRANSFER_WAIT_TIMEOUT; тесты уменьшают, чтобы не ждать 10 с.
    transfer_wait: Duration,
    /// Id зон в холде тишины. Пишет тикер, читают пушер и zone_views.
    /// Замок не брать вместе со `store` или `reg`: сначала клон, потом следующий.
    pub(super) silence_holds: Arc<Mutex<HashSet<String>>>,
    /// Текущее состояние выхода усилителя по node_id. Пишет тикер, читают ws/nodes,
    /// чтобы на hello и при смене GPIO агент сразу получил SetAmpDrive без окна фолбэка.
    pub(super) amp_drive: Arc<Mutex<HashMap<String, bool>>>,
    /// Последний релиз GitHub. `page` отдаёт запись моложе 5 минут.
    releases: Arc<ReleaseCache>,
    /// Узлы, которым ушла ApplyUpdate: id → версия в команде.
    /// Снимается hello с этой версией, заметкой `rolled_back` или `UpdateFailed`.
    pub(super) updating: Arc<Mutex<HashMap<String, String>>>,
}

/// Счётчик для уникальных путей эфемерного state в `AppState::new`.
static EPHEMERAL_SEQ: AtomicU64 = AtomicU64::new(0);

impl AppState {
    /// State в одноразовом temp-файле — для тестов, где state не важен.
    pub fn new() -> Self {
        let n = EPHEMERAL_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir()
            .join(format!("zvucast-ephemeral-{}-{n}.json", std::process::id()));
        Self::with_state(&path)
    }

    /// Загружает state из `path` (нет файла — default) и предзаливает мету
    /// узлов (display_name, channel_map) в реестр: view узла собирается из
    /// реестра, источник правды меты — state.
    pub fn with_state(path: &FsPath) -> Self {
        let store = StateStore::load(path);
        let mut reg = Registry::new();
        for (node_id, meta) in &store.state().nodes {
            reg.set_meta(node_id, meta.display_name.clone());
        }
        let (state_version, _rx) = watch::channel(0u64);
        Self {
            reg: Arc::new(Mutex::new(reg)),
            dscp: Arc::new(AtomicU8::new(DEFAULT_DSCP)),
            store: Arc::new(Mutex::new(store)),
            state_version,
            listen_addr: "0.0.0.0:8080".to_string(),
            post_transfer_stop: default_post_transfer_stop(),
            transfer_wait: TRANSFER_WAIT_TIMEOUT,
            silence_holds: Arc::new(Mutex::new(HashSet::new())),
            amp_drive: Arc::new(Mutex::new(HashMap::new())),
            releases: Arc::new(ReleaseCache::new()),
            updating: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Подстановка реального listen-адреса (вызывает run()).
    pub fn set_listen_addr(&mut self, addr: impl Into<String>) {
        self.listen_addr = addr.into();
    }

    /// Тестовый hook: подмена локального стопа после трансфера (по умолчанию
    /// — systemctl, тесты ставят заглушку и фиксируют факт вызова).
    pub fn set_post_transfer_stop(&mut self, f: Arc<dyn Fn() + Send + Sync>) {
        self.post_transfer_stop = f;
    }

    /// Тестовый hook: уменьшение таймаута ожидания поднятия контроллера
    /// на цели трансфера (по умолчанию 10 с — в тестах долго).
    pub fn set_transfer_wait(&mut self, d: Duration) {
        self.transfer_wait = d;
    }

    /// Мутация state единым helper'ом: persist на диск + bump триггера
    /// pusher'а. Ошибка записи — 500 вызывающему handler'у.
    async fn update_state(&self, f: impl FnOnce(&mut MasterState)) -> Result<(), (StatusCode, String)> {
        self.store
            .lock()
            .await
            .update(f)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("запись state: {e}")))?;
        self.state_version.send_modify(|v| *v += 1);
        Ok(())
    }
}

/// Дефолтный пост-трансферный стоп: ответ REST уходит, через 500 мс в
/// отдельном потоке гасим свой контроллер — роль мастера передана.
fn default_post_transfer_stop() -> Arc<dyn Fn() + Send + Sync> {
    Arc::new(|| {
        std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(500));
            match std::process::Command::new("systemctl")
                .args(["disable", "--now", "zvucast-controller"])
                .output()
            {
                Ok(out) if out.status.success() => {
                    tracing::info!("трансфер: локальный контроллер остановлен (systemctl)")
                }
                Ok(out) => tracing::warn!(
                    "трансфер: systemctl disable --now zvucast-controller: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                ),
                Err(e) => tracing::warn!("трансфер: systemctl недоступен: {e}"),
            }
        });
    })
}

impl Default for AppState {
    fn default() -> Self {
        Self::new()
    }
}

pub fn app(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/assets/{*path}", get(assets))
        .route("/api/nodes", get(list_nodes))
        .route("/api/nodes/{node_id}", patch(patch_node))
        .route("/api/nodes/{name}/start", post(node_start))
        .route("/api/nodes/{name}/stop", post(node_stop))
        .route("/api/nodes/{node_id}/update", post(node_update))
        .route("/api/start-all", post(start_all))
        .route("/api/stop-all", post(stop_all))
        .route("/api/release", get(get_release))
        .route("/api/update-all", post(update_all))
        .route("/api/dscp", get(get_dscp).post(set_dscp))
        .route("/api/zones", get(list_zones).post(create_zone))
        .route("/api/zones/{id}", patch(patch_zone).delete(delete_zone))
        .route("/api/zones/{id}/start", post(zone_start))
        .route("/api/zones/{id}/stop", post(zone_stop))
        .route("/api/master", get(master_info))
        .route("/api/master/transfer", post(master_transfer))
        .route("/ws", get(ws_handler))
        .fallback(spa_fallback)
        .with_state(state)
}


/// Ждёт toml. Пока `load` падает, сокет 5005 и HTTP не открываются.
async fn wait_config(config_path: &FsPath) -> crate::config::AgentConfig {
    loop {
        match crate::config::load(config_path) {
            Ok(cfg) => return cfg,
            Err(e) => {
                tracing::warn!("конфиг {}: {e:#}", config_path.display());
                tokio::time::sleep(CONFIG_RETRY).await;
            }
        }
    }
}

/// Первая публикация `Some`. До неё предпроверка не уходит.
async fn wait_first_link(
    uplink: &mut tokio::sync::watch::Receiver<Option<ActiveLink>>,
) -> anyhow::Result<ActiveLink> {
    loop {
        if let Some(link) = uplink.borrow().clone() {
            return Ok(link);
        }
        uplink
            .changed()
            .await
            .map_err(|_| anyhow::anyhow!("наблюдатель интерфейса закрылся"))?;
    }
}

/// `config_path` в проде — [`CONFIG_PATH`]. Отдельный флаг CLI не обязателен.
pub async fn run(listen: &str, state_path: &FsPath, config_path: &FsPath) -> anyhow::Result<()> {
    let cfg = wait_config(config_path).await;
    tracing::info!(
        "controller: конфиг прочитан, sync_interface {}",
        cfg.sync_interface
    );
    let mut uplink = crate::uplink::watch(cfg.sync_interface);
    let link = wait_first_link(&mut uplink).await?;
    tracing::info!(
        "controller: активный интерфейс {} ({})",
        link.name,
        link.ipv4
    );
    precheck_bound(state_path, &link).await?;
    // Респондер сам перевязывает сокет. Повторной предпроверки нет:
    // свой ответ на 5005 не должен гасить уже поднятый контроллер.
    tokio::spawn(discovery::serve_uplink(uplink));
    let listener = TcpListener::bind(listen).await?;
    let mut state = AppState::with_state(state_path);
    state.set_listen_addr(listen);
    spawn_endpoint_pusher(state.clone());
    tracing::info!(
        "controller слушает http://{listen} (state: {}); api: /api/*, ws: /ws",
        state_path.display()
    );
    axum::serve(
        listener,
        app(state).into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;
    Ok(())
}

/// Веб-UI: собранный React-SPA из web/dist, встроен на этапе компиляции
/// (rust-embed). Плейсхолдер web/dist/index.html коммитится — cargo build
/// работает без npm; `just build-web` перезаписывает dist собранным SPA.
#[derive(rust_embed::Embed)]
#[folder = "../web/dist/"]
struct WebAssets;

/// Дашборд: index.html собранного SPA.
async fn index() -> impl IntoResponse {
    static_asset(FsPath::new("index.html"))
}

/// GET /assets/{*path} — статика сборки (js/css с хешами в именах).
/// В axum 0.8 wildcard захватывает хвост без префикса маршрута —
/// подставляем «assets/» сами.
async fn assets(Path(path): Path<String>) -> Response {
    static_asset(&FsPath::new("assets").join(path.as_str()))
}

/// SPA fallback: прочие не-API GET → index.html (клиентский роутинг),
/// /api/*, /ws и не-GET без fallback'а — честный 404.
async fn spa_fallback(req: Request) -> Response {
    let path = req.uri().path();
    if req.method() == Method::GET && !path.starts_with("/api/") && path != "/ws" {
        static_asset(FsPath::new("index.html"))
    } else {
        (StatusCode::NOT_FOUND, "not found").into_response()
    }
}

/// Файл из встроенного dist: content-type по расширению, 404 для
/// отсутствующих (fallback отдаёт index.html до сюда не дойдёт).
fn static_asset(path: &FsPath) -> Response {
    match WebAssets::get(path.to_string_lossy().as_ref()) {
        Some(c) => (
            [(
                header::CONTENT_TYPE,
                mime_guess::from_path(path).first_or_octet_stream().to_string(),
            )],
            c.data.into_owned(),
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}


/// Команда всем узлам: Offline-ошибки игнорируются (по спеке), Closed —
/// mark_offline, переполнение — warn; возвращает список node_id, куда дошло.
async fn broadcast(st: &AppState, cmd: CtlMsg) -> Vec<String> {
    let mut reg = st.reg.lock().await;
    let mut sent = Vec::new();
    for name in reg.names() {
        match reg.send_cmd(&name, cmd.clone()) {
            Ok(()) => sent.push(name),
            Err(RegistryError::Offline) => {}
            Err(RegistryError::Closed) => {
                reg.mark_offline(&name);
            }
            Err(RegistryError::Full) => {
                tracing::warn!(node = name, "канал команд переполнен — команда пропущена");
            }
            Err(RegistryError::UnknownNode) => unreachable!("node_id из reg.names()"),
        }
    }
    sent
}


#[cfg(test)]
mod tests {
    use super::*;
    use super::transfer::*;
    use crate::agent::successor_marker_path;
    use crate::discovery::CONTROLLER_PORT;
    use std::time::Instant;
    use zproto::{SetupIssue, SoloistState};

    #[test]
    fn spotify_appends_soloist_only_when_the_agent_reported() {
        let local = vec![SetupIssue { id: "pipewire".into(), command: "apt".into(), detail: String::new() }];
        let merged = merge_setup(true, local.clone(), SoloistState::Missing, "curl soloist", true).unwrap();
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[1].id, "soloist");
        assert_eq!(merged[1].detail, "бинарника нет");
        assert_eq!(merged[1].command, "curl soloist");

        let expired = merge_setup(true, vec![], SoloistState::Expired, "curl soloist", true).unwrap();
        assert_eq!(expired[0].detail, "soloist --version завершился с кодом 10");
        let failed = merge_setup(true, vec![], SoloistState::Failed, "", true).unwrap();
        assert_eq!(failed[0].detail, "soloist --version не ответил");
        assert_eq!(failed[0].command, "");

        assert!(merge_setup(true, local.clone(), SoloistState::Ok, "curl soloist", true).unwrap().iter().all(|i| i.id != "soloist"));
        assert!(merge_setup(true, vec![], SoloistState::Unknown, "", true).unwrap().is_empty());
        assert!(merge_setup(true, local.clone(), SoloistState::Missing, "curl soloist", false).unwrap().iter().all(|i| i.id != "soloist"));
        assert!(merge_setup(false, local, SoloistState::Missing, "curl soloist", true).is_none());
    }

    #[test]
    fn app_builds_router() {
        // Маршруты собираются в валидный Router (синтаксис путей и т.п.).
        let _ = app(AppState::new());
    }

    /// wait_controller_up: против мёртвого порта — Err не раньше дедлайна;
    /// против поднявшегося TCP-listener (имитация контроллера) — Ok.
    #[tokio::test]
    async fn wait_controller_up_polls_tcp_connect() {
        // 127.0.0.2:8080 никто не слушает → таймаут
        let t0 = Instant::now();
        let err = wait_controller_up("127.0.0.2", Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(err.contains("127.0.0.2:8080"), "{err}");
        assert!(
            t0.elapsed() >= Duration::from_secs(1),
            "таймаут не раньше дедлайна: {:?}",
            t0.elapsed()
        );

        // «контроллер поднялся» — listener на ip:CONTROLLER_PORT
        let listener = tokio::net::TcpListener::bind(("127.0.0.2", CONTROLLER_PORT))
            .await
            .unwrap();
        let _held = listener.local_addr().unwrap(); // listener жив до конца теста
        wait_controller_up("127.0.0.2", Duration::from_secs(3))
            .await
            .expect("контроллер на 127.0.0.2:8080 поднялся");
    }

    /// C1: маркер преемника одноразово пропускает discovery-предпроверку —
    /// контроллер легитимно стартует при живом старом мастере (трансфер),
    /// маркер при этом потреблён; повторный старт без маркера снова падает
    /// с «уже есть мастер», как и любой посторонний контроллер.
    #[tokio::test]
    async fn successor_marker_skips_precheck_once() {
        // живой мастер в сети — fake discovery responder
        let dest = "127.0.0.1:15321";
        let responder = tokio::spawn(crate::discovery::responder(dest));
        tokio::time::sleep(Duration::from_millis(50)).await;

        let dir = std::env::temp_dir().join(format!("zvsm-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let state_path = dir.join("state.json");
        std::fs::remove_file(&state_path).ok();
        std::fs::remove_file(successor_marker_path(&state_path)).ok();

        // без маркера — отказ, как раньше (защита от второго мастера)
        let err = master_precheck(&state_path, dest).await.unwrap_err();
        assert!(
            err.to_string().contains("уже есть мастер"),
            "без маркера при живом мастере — bail: {err:#}"
        );

        // с маркером — старт разрешён и маркер удалён
        std::fs::write(successor_marker_path(&state_path), b"").unwrap();
        master_precheck(&state_path, dest)
            .await
            .expect("маркер преемника пропускает предпроверку");
        assert!(
            !successor_marker_path(&state_path).exists(),
            "маркер одноразовый — потреблён при старте"
        );

        // повторный старт без маркера — снова отказ
        let err = master_precheck(&state_path, dest).await.unwrap_err();
        assert!(
            err.to_string().contains("уже есть мастер"),
            "повторный старт без маркера — снова bail: {err:#}"
        );

        responder.abort();
        std::fs::remove_dir_all(&dir).ok();
    }
}
