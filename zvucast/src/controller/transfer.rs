use std::path::Path as FsPath;
use std::time::{Duration, Instant};

use axum::extract::rejection::JsonRejection;
use axum::extract::{Json, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value};
use zproto::CtlMsg;

use crate::agent::successor_marker_path;
use crate::discovery::{self, CONTROLLER_PORT, DISCOVERY_PORT};
use crate::registry::RegistryError;
use crate::uplink::ActiveLink;

use super::{broadcast, AppState};

/// Ожидание поднятия контроллера на новом мастере после трансфера
/// (20 × 500 мс — квант опроса wait_controller_up).
pub(super) const TRANSFER_WAIT_TIMEOUT: Duration = Duration::from_secs(10);

/// Одноразовый маркер легитимного преемника (трансфер): агент ставит его
/// перед `systemctl enable --now`, контроллер при старте удаляет и пропускает
/// ТОЛЬКО discovery-предпроверку. Неудалённый маркер пропуск не даёт:
/// одноразовость обязательна — иначе защита от двух мастеров мертва при
/// каждом рестарте.
pub(super) fn consume_successor_marker(state_path: &FsPath) -> bool {
    let marker = successor_marker_path(state_path);
    if !marker.is_file() {
        return false;
    }
    if let Err(e) = std::fs::remove_file(&marker) {
        tracing::warn!(
            "маркер преемника не удалён ({}): {e} — предпроверка не пропущена",
            marker.display()
        );
        return false;
    }
    true
}

/// Маркер преемника одноразово пропускает предпроверку: трансфер стартует
/// новый контроллер при ещё живом старом. Без пропуска новый процесс
/// падал бы в crash-loop (Restart=always), и трансфер всегда кончался 502.
pub(super) fn successor_skips_precheck(state_path: &FsPath) -> bool {
    if !consume_successor_marker(state_path) {
        return false;
    }
    tracing::info!("маркер преемника потреблён: discovery-предпроверка пропущена (трансфер)");
    true
}

/// Непривязанный запрос. Тест маркера зовёт эту функцию, не `run`:
/// `run` ждёт конфиг и первую публикацию интерфейса.
#[cfg(test)]
pub(super) async fn master_precheck(state_path: &FsPath, discovery_dest: &str) -> anyhow::Result<()> {
    if successor_skips_precheck(state_path) {
        return Ok(());
    }
    if let Some(addr) = discovery::query_once(discovery_dest, Duration::from_secs(1)).await? {
        anyhow::bail!("в сети уже есть мастер {addr}, отказываюсь стартовать");
    }
    Ok(())
}

/// Один запрос с уже опубликованного интерфейса. Ответ мастера — в сети
/// уже есть контроллер, второй не стартует. Ошибка отправки тоже не даёт
/// стартовать: убедиться, что мастера нет, не удалось. Тишина — можно
/// поднимать веб и респондер.
pub(super) async fn precheck_bound(state_path: &FsPath, link: &ActiveLink) -> anyhow::Result<()> {
    if successor_skips_precheck(state_path) {
        return Ok(());
    }
    if let Some(addr) = discovery::query_bound(
        &format!("255.255.255.255:{DISCOVERY_PORT}"),
        Duration::from_secs(1),
        &link.name,
        link.ipv4,
    )
    .await?
    {
        anyhow::bail!("в сети уже есть мастер {addr}, отказываюсь стартовать");
    }
    Ok(())
}


// --- Мастер: статус и трансфер (Task 10). ---

#[derive(Deserialize)]
pub(super) struct TransferBody {
    node_id: String,
}

/// GET /api/master: адрес своего WS и кто сейчас мастер
/// (`state.master_node_id`; None — не задан / этот контроллер и есть мастер).
pub(super) async fn master_info(State(st): State<AppState>) -> Json<Value> {
    let node_id = st.store.lock().await.state().master_node_id.clone();
    Json(json!({
        "addr": format!("ws://{}/ws", st.listen_addr),
        "node_id": node_id,
    }))
}

/// Трансфер роли мастера online-узлу:
/// 1. резолв цели (404 неизвестен / 409 offline)
/// 2. BecomeMaster с сериализованным state контроллера
/// 3. ожидание поднятия контроллера на ip:CONTROLLER_PORT (`wait_controller_up`);
///    таймаут → 502 и best-effort откат (DisableController цели: гасим её
///    контроллер и маркер — иначе enabled-юнит стартанёт сам при поздней
///    смерти старого мастера, некоординированно, со stale-state)
/// 4. master_node_id в state
/// 5. ControllerMoved всем узлам — агенты переподключаются на новый адрес
/// 6. ответ REST, затем локальный стоп (hook: в проде systemctl через 500 мс)
///
/// Шаги 3–6 живут в `tokio::spawn`, не в future запроса. Иначе обрыв
/// клиента (curl/UI не дождались connect сквозь DROP) отменяет handler
/// посередине: BecomeMaster уже включил контроллер на цели, а
/// DisableController не уходит — второй мастер остаётся.
pub(super) async fn master_transfer(
    State(st): State<AppState>,
    body: Result<Json<TransferBody>, JsonRejection>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let Json(b) = body.map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    // Резолв + online + ip. Раздельные чтение и отправка: замки reg и store
    // не держим одновременно (инвариант модуля).
    let (target, ip) = {
        let reg = st.reg.lock().await;
        let Some(node_id) = reg.resolve(&b.node_id) else {
            return Err((StatusCode::NOT_FOUND, format!("узел {} не найден", b.node_id)));
        };
        let view = reg
            .list()
            .into_iter()
            .find(|v| v.node_id == node_id)
            .expect("resolve вернул node_id из реестра");
        if !view.online {
            return Err((StatusCode::CONFLICT, format!("узел {node_id} offline — трансфер невозможен")));
        }
        (node_id, view.ip)
    };
    let state_json = {
        let store = st.store.lock().await;
        serde_json::to_string(store.state())
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("сериализация state: {e}")))?
    };
    {
        let mut reg = st.reg.lock().await;
        if let Err(e) = reg.send_cmd(&target, CtlMsg::BecomeMaster { state: state_json }) {
            if matches!(e, RegistryError::Closed) {
                reg.mark_offline(&target);
            }
            let code = match e {
                RegistryError::UnknownNode => StatusCode::NOT_FOUND,
                RegistryError::Offline | RegistryError::Closed => StatusCode::CONFLICT,
                RegistryError::Full => StatusCode::SERVICE_UNAVAILABLE,
            };
            return Err((code, format!("BecomeMaster не доставлен: {e}")));
        }
    }
    let job = tokio::spawn(finish_transfer(st, target, ip));
    match job.await {
        Ok(result) => result,
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("трансфер прерван: {e}"),
        )),
    }
}

/// Хвостовая часть трансфера (после доставленного BecomeMaster).
/// Отдельная задача: см. комментарий у `master_transfer`.
async fn finish_transfer(
    st: AppState,
    target: String,
    ip: String,
) -> Result<Json<Value>, (StatusCode, String)> {
    if let Err(msg) = wait_controller_up(&ip, st.transfer_wait).await {
        // 502: цель контроллер не подняла — best-effort откат. Без него
        // enabled-юнит на цели стартанул бы сам при поздней смерти старого
        // мастера (некоординированно, со stale-state), а живой маркер
        // преемника лишил бы её discovery-предпроверки.
        let mut reg = st.reg.lock().await;
        if let Err(e) = reg.send_cmd(&target, CtlMsg::DisableController) {
            if matches!(e, RegistryError::Closed) {
                reg.mark_offline(&target);
            }
            tracing::warn!(node = target, "откат трансфера: DisableController не доставлен: {e}");
        }
        return Err((StatusCode::BAD_GATEWAY, msg));
    }
    st.update_state(|s| s.master_node_id = Some(target.clone()))
        .await?;
    broadcast(
        &st,
        CtlMsg::ControllerMoved {
            addr: format!("ws://{ip}:{CONTROLLER_PORT}/ws"),
        },
    )
    .await;
    (st.post_transfer_stop)();
    Ok(Json(json!({
        "ok": true,
        "url": format!("http://{ip}:{CONTROLLER_PORT}/"),
    })))
}

/// Квант одной попытки TCP-connect в `wait_controller_up`.
///
/// Попытка не длиннее кванта: при DROP фаервола (UFW на цели) голый
/// `TcpStream::connect` сидит в SYN-SENT до системного tcp_syn_retries
/// (~2 мин) и дедлайн трансфера не наступает. Клиент к тому моменту
/// уже оборвал HTTP, и откат не выполнялся.
const CONNECT_ATTEMPT: Duration = Duration::from_millis(500);

/// Ожидание поднятия контроллера на `ip:CONTROLLER_PORT`: TCP-connect
/// квантами по [`CONNECT_ATTEMPT`] до дедлайна. Тестируется против
/// локального TcpListener.
pub(super) async fn wait_controller_up(ip: &str, timeout: Duration) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    let addr = format!("{ip}:{CONTROLLER_PORT}");
    while Instant::now() < deadline {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        let slice = left.min(CONNECT_ATTEMPT);
        let started = Instant::now();
        let connected = tokio::time::timeout(slice, tokio::net::TcpStream::connect(addr.as_str()))
            .await
            .ok()
            .and_then(Result::ok)
            .is_some();
        if connected {
            return Ok(());
        }
        // Ранний отказ (connection refused) не должен крутить цикл вхолостую:
        // добиваем квант, но не вылезаем за дедлайн.
        let spent = started.elapsed();
        if spent < slice {
            tokio::time::sleep(slice - spent).await;
        }
    }
    Err(format!("контроллер на {addr} не поднялся за {timeout:?}"))
}

