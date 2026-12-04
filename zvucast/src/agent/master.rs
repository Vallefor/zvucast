use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Html;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use tokio::sync::watch;

use crate::discovery::query_bound;

/// State-файл, который читает контроллер при старте (путь из systemd-юнита
/// zvucast-controller). BecomeMaster и claim перезаписывают его; fn'ы
/// параметризованы путём, чтобы тесты не трогали /etc.
pub const STATE_PATH: &str = "/etc/zvucast/state.json";
/// Stub-сервер агента: страница «мастер не найден» и ручной claim, пока агент
/// не подключён к мастеру.
pub(super) const STUB_LISTEN: &str = "0.0.0.0:8081";
/// Таймаут discovery-предпроверки claim: живой мастер должен ответить ~1 с.
const CLAIM_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(1);

// --- Трансфер/claim мастера (Task 10). ---

/// Как включить/выключить локальный контроллер. Прод — systemctl; в тестах —
/// заглушка (systemd не трогаем).
pub trait MasterCtl: Send + Sync {
    fn enable_controller(&self) -> anyhow::Result<()>;
    fn disable_controller(&self) -> anyhow::Result<()>;
}

/// Прод-impl: `systemctl enable --now` / `disable --now zvucast-controller`.
/// Агент работает под systemd от root — systemctl доступен.
pub struct SystemdCtl;

impl SystemdCtl {
    fn systemctl(&self, args: [&str; 3]) -> anyhow::Result<()> {
        let out = std::process::Command::new("systemctl")
            .args(args)
            .output()
            .context("запуск systemctl")?;
        anyhow::ensure!(
            out.status.success(),
            "systemctl {} {} {}: {}",
            args[0],
            args[1],
            args[2],
            String::from_utf8_lossy(&out.stderr).trim()
        );
        Ok(())
    }
}

impl MasterCtl for SystemdCtl {
    fn enable_controller(&self) -> anyhow::Result<()> {
        self.systemctl(["enable", "--now", "zvucast-controller"])
    }

    fn disable_controller(&self) -> anyhow::Result<()> {
        self.systemctl(["disable", "--now", "zvucast-controller"])
    }
}

/// Маркер одноразового пропуска discovery-предпроверки контроллера: агент
/// ставит его при BecomeMaster (трансфер стартует контроллер при ещё живом
/// старом мастере — без пропуска тот bail'ится в crash-loop и трансфер всегда
/// даёт 502), контроллер при старте удаляет и пропускает только проверку.
pub fn successor_marker_path(state_path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.successor", state_path.display()))
}

fn remove_successor_marker(state_path: &Path) {
    let _ = std::fs::remove_file(successor_marker_path(state_path));
}

/// Записать state, поставить маркер преемника и включить контроллер — узел
/// становится мастером. Путь параметризован ради тестов; прод использует
/// [`STATE_PATH`].
pub fn become_master_to(path: &Path, state_json: &str, ctl: &dyn MasterCtl) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("каталог {}", parent.display()))?;
    }
    let marker = successor_marker_path(path);
    std::fs::write(&marker, b"")
        .with_context(|| format!("запись маркера в {}", marker.display()))?;
    let result = std::fs::write(path, state_json)
        .with_context(|| format!("запись state в {}", path.display()))
        .and_then(|_| ctl.enable_controller());
    if result.is_err() {
        // без стёртого маркера повторный старт контроллера миновал бы
        // discovery-предпроверку (некоординированный мастер)
        let _ = std::fs::remove_file(&marker);
    }
    result
}

/// Прод-обёртка: state пишется в [`STATE_PATH`].
pub fn become_master(state_json: &str, ctl: &dyn MasterCtl) -> Result<()> {
    become_master_to(Path::new(STATE_PATH), state_json, ctl)
}

/// Откат трансфера: снять маркер преемника и выключить локальный контроллер —
/// иначе при поздней смерти старого мастера узел стартанёт сам, со stale-state.
pub fn disable_master_to(path: &Path, ctl: &dyn MasterCtl) -> Result<()> {
    remove_successor_marker(path);
    ctl.disable_controller()
}

/// Прод-обёртка: маркер снимается рядом с [`STATE_PATH`].
pub fn disable_master(ctl: &dyn MasterCtl) -> Result<()> {
    disable_master_to(Path::new(STATE_PATH), ctl)
}

/// Предпроверка claim (review, Important #1): отвечает ли в сети живой
/// мастер. `Ok(Some(addr))` — мастер жив, claim следует отклонить (409).
/// Ошибка самого запроса (нет линка, привязка не удалась, нет route) НЕ
/// блокирует claim — блокирует только ответ мастера. Запрос уходит с
/// опубликованного интерфейса. `discovery_dest` параметризован ради тестов.
pub(super) async fn claim_precheck(
    discovery_dest: &str,
    timeout: Duration,
    uplink: &watch::Receiver<Option<crate::uplink::ActiveLink>>,
) -> std::io::Result<Option<String>> {
    let Some(link) = uplink.borrow().clone() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotConnected,
            "нет активного интерфейса",
        ));
    };
    query_bound(discovery_dest, timeout, &link.name, link.ipv4).await
}

/// Состояние stub-сервера: флаг живой ws-сессии с мастером (ставит ws_client),
/// путь state, способ включить контроллер и куда слать discovery-запрос
/// предпроверки claim.
#[derive(Clone)]
struct StubState {
    ws_connected: Arc<AtomicBool>,
    state_path: Arc<PathBuf>,
    ctl: Arc<dyn MasterCtl>,
    discovery_dest: String,
    uplink: watch::Receiver<Option<crate::uplink::ActiveLink>>,
}

/// Stub-приложение агента (:8081). Отдельная fn от spawn'а: тесты собирают
/// роутер на temp-пути с фейковым ctl и loopback-dest предпроверки.
pub fn stub_app(
    state_path: &Path,
    ws_connected: Arc<AtomicBool>,
    ctl: Arc<dyn MasterCtl>,
    discovery_dest: String,
    uplink: watch::Receiver<Option<crate::uplink::ActiveLink>>,
) -> Router {
    Router::new()
        .route("/", get(stub_index))
        .route("/api/master/status", get(stub_status))
        .route("/api/master/claim", post(stub_claim))
        .with_state(StubState {
            ws_connected,
            state_path: Arc::new(state_path.to_path_buf()),
            ctl,
            discovery_dest,
            uplink,
        })
}

async fn stub_index() -> Html<&'static str> {
    Html(include_str!("../../static/stub.html"))
}

async fn stub_status(State(st): State<StubState>) -> Json<Value> {
    Json(json!({ "ws_connected": st.ws_connected.load(Ordering::Relaxed) }))
}

/// Ручной claim: мастер жив — 409; иначе свежий default-state и запуск
/// контроллер — 200. Default-state: новый мастер стартует с чистой
/// конфигурацией.
///
/// «Мастер жив» проверяем дважды (review, Important #1): флагом ws_connected
/// и discovery-запросом — ws_connected=false бывает при backoff-сне до 30 с
/// при живом мастере, и claim в этом окне дал бы split-brain.
///
/// Известное ограничение: два одновременных claim'а на разных узлах в пределах
/// окна опроса (~1 с) оба пройдут — ручная аварийная процедура без
/// автоматического взаимоисключения между узлами (v1).
async fn stub_claim(State(st): State<StubState>) -> Result<Json<Value>, (StatusCode, String)> {
    if st.ws_connected.load(Ordering::Relaxed) {
        return Err((
            StatusCode::CONFLICT,
            "мастер жив — claim отклонён".to_string(),
        ));
    }
    match claim_precheck(&st.discovery_dest, CLAIM_DISCOVERY_TIMEOUT, &st.uplink).await {
        Ok(Some(addr)) => {
            return Err((
                StatusCode::CONFLICT,
                format!("мастер жив: {addr} — claim отклонён"),
            ));
        }
        Ok(None) => {}
        Err(e) => tracing::warn!("claim: discovery-запрос не удался ({e:#}) — продолжаю claim"),
    }
    let state_json = serde_json::to_string(&crate::state::State::default()).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("сериализация state: {e}"),
        )
    })?;
    // fs + systemctl блокирующие — в spawn_blocking, не стопая worker-thread
    // (review, Minor).
    let state_path = st.state_path.clone();
    let ctl = st.ctl.clone();
    tokio::task::spawn_blocking(move || become_master_to(&state_path, &state_json, ctl.as_ref()))
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("claim-задача не завершилась: {e}"),
            )
        })?
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("claim: {e:#}")))?;
    Ok(Json(json!({ "ok": true })))
}

