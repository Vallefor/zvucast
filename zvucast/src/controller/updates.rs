use axum::extract::{Json, Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value};
use zproto::CtlMsg;

use crate::registry::RegistryError;
use crate::update::{
    asset_url_ok, fetch_latest, update_body_ok, update_offer, update_order, Offer, Release,
    ReleaseCache,
};

use super::AppState;

/// не ходит в сеть: пустой fetch только если записи моложе 5 минут нет.
async fn page_release(cache: &ReleaseCache) -> Result<Release, String> {
    if let Ok(rel) = cache.page(|| Err("нет кэша".into())) {
        return Ok(rel);
    }
    if cache.failure_is_recent() {
        return Err("релиз недоступен".into());
    }
    match fetch_latest().await {
        Ok(pair) => {
            cache.note_success();
            cache.fresh(move || Ok(pair.clone()))
        }
        Err(err) => {
            cache.note_failure();
            Err(err)
        }
    }
}

async fn fresh_release(cache: &ReleaseCache) -> Result<Release, String> {
    match fetch_latest().await {
        Ok(pair) => {
            cache.note_success();
            cache.fresh(move || Ok(pair.clone()))
        }
        Err(err) => {
            cache.note_failure();
            Err(err)
        }
    }
}

fn release_json(rel: &Release) -> Value {
    let mut assets = serde_json::Map::new();
    for (target, asset) in &rel.assets {
        assets.insert(target.clone(), json!({ "url": asset.url, "sha256": asset.sha256 }));
    }
    json!({ "version": rel.version, "assets": Value::Object(assets) })
}

#[derive(Deserialize, Default)]
pub(super) struct ReleaseQuery {
    #[serde(default)]
    fresh: String,
}

pub(super) async fn get_release(
    State(st): State<AppState>,
    Query(q): Query<ReleaseQuery>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let load = if q.fresh == "1" || q.fresh == "true" {
        fresh_release(&st.releases).await
    } else {
        page_release(&st.releases).await
    };
    match load {
        Ok(rel) => Ok(Json(release_json(&rel))),
        Err(_) => Err((StatusCode::BAD_GATEWAY, "релиз недоступен".into())),
    }
}

pub(super) async fn node_update(
    State(st): State<AppState>,
    Path(id): Path<String>,
    body: String,
) -> Result<Json<Value>, (StatusCode, String)> {
    if !update_body_ok(&body) {
        return Err((StatusCode::BAD_REQUEST, "тело непустое".into()));
    }
    let (node_id, online, target) = {
        let reg = st.reg.lock().await;
        let Some(node_id) = reg.resolve(&id) else {
            return Err((StatusCode::NOT_FOUND, format!("узел {id} не найден")));
        };
        let view = reg.list().into_iter().find(|v| v.node_id == node_id);
        let Some(view) = view else {
            return Err((StatusCode::NOT_FOUND, format!("узел {id} не найден")));
        };
        (view.node_id, view.online, view.target)
    };
    if !online || target.is_empty() || target == "unknown" {
        return Err((StatusCode::BAD_REQUEST, "узел offline или без target".into()));
    }
    if st.updating.lock().await.contains_key(&node_id) {
        return Err((StatusCode::CONFLICT, "уже обновляется".into()));
    }
    let release = fresh_release(&st.releases)
        .await
        .map_err(|_| (StatusCode::BAD_GATEWAY, "релиз недоступен".to_string()))?;
    apply_update(&st, &node_id, &target, &release).await?;
    Ok(Json(json!({ "sent": node_id })))
}

pub(super) async fn update_all(State(st): State<AppState>) -> Result<Json<Value>, (StatusCode, String)> {
    let release = fresh_release(&st.releases)
        .await
        .map_err(|_| (StatusCode::BAD_GATEWAY, "релиз недоступен".to_string()))?;
    dispatch_updates(&st, &release).await
}

/// Рассылка ApplyUpdate. Проверка ассетов — до первой отправки. Ошибка
/// `send_cmd`, пока ни один id не ушёл, возвращается как есть и дальше
/// ничего не шлётся. Если хотя бы один ушёл, ответ 200 и массив этих id:
/// страница ставит ожидание только на 2xx. Сбойный id снимает `apply_update`.
async fn dispatch_updates(
    st: &AppState,
    release: &Release,
) -> Result<Json<Value>, (StatusCode, String)> {
    let master = st.store.lock().await.state().master_node_id.clone();
    let views = st.reg.lock().await.list();
    let ready: Vec<String> = views
        .iter()
        .filter(|n| {
            let present = release.assets.contains_key(&n.target);
            update_offer(n.online, &n.target, &n.version, &release.version, present) == Offer::Ready
        })
        .map(|n| n.node_id.clone())
        .collect();
    let refs: Vec<&str> = ready.iter().map(String::as_str).collect();
    let ordered: Vec<String> = update_order(&refs, master.as_deref()).into_iter().map(str::to_string).collect();
    {
        let updating = st.updating.lock().await;
        if ordered.iter().any(|id| updating.contains_key(id)) {
            return Err((StatusCode::CONFLICT, "уже обновляется".into()));
        }
    }
    for id in &ordered {
        let view = views.iter().find(|n| &n.node_id == id).expect("id из list");
        let Some(asset) = release.assets.get(&view.target) else {
            return Err((StatusCode::BAD_GATEWAY, "релиз недоступен".into()));
        };
        if !asset_url_ok(&asset.url, &view.target) || asset.sha256.is_empty() {
            return Err((StatusCode::BAD_GATEWAY, "релиз недоступен".into()));
        }
    }
    let mut sent = Vec::new();
    for id in &ordered {
        let view = views.iter().find(|n| &n.node_id == id).expect("id из list");
        match apply_update(st, id, &view.target, release).await {
            Ok(()) => sent.push(id.clone()),
            Err(e) if sent.is_empty() => return Err(e),
            Err(_) => return Ok(Json(json!(sent))),
        }
    }
    Ok(Json(json!(sent)))
}

/// ApplyUpdate только после `asset_url_ok`. Id в множестве — пока команда
/// ушла и узел не вернулся версией релиза, не прислал `rolled_back` и не
/// прислал `UpdateFailed`.
async fn apply_update(
    st: &AppState,
    node_id: &str,
    target: &str,
    release: &Release,
) -> Result<(), (StatusCode, String)> {
    let Some(asset) = release.assets.get(target) else {
        return Err((StatusCode::BAD_GATEWAY, "релиз недоступен".into()));
    };
    if !asset_url_ok(&asset.url, target) || asset.sha256.is_empty() {
        return Err((StatusCode::BAD_GATEWAY, "релиз недоступен".into()));
    }
    {
        let mut updating = st.updating.lock().await;
        if updating.contains_key(node_id) {
            return Err((StatusCode::CONFLICT, "уже обновляется".into()));
        }
        updating.insert(node_id.to_string(), release.version.clone());
    }
    let cmd = CtlMsg::ApplyUpdate {
        version: release.version.clone(),
        url: asset.url.clone(),
        sha256: asset.sha256.clone(),
    };
    let mut reg = st.reg.lock().await;
    if let Err(e) = reg.send_cmd(node_id, cmd) {
        if matches!(e, RegistryError::Closed) {
            reg.mark_offline(node_id);
        }
        drop(reg);
        st.updating.lock().await.remove(node_id);
        let code = match e {
            RegistryError::UnknownNode => StatusCode::NOT_FOUND,
            RegistryError::Offline | RegistryError::Closed => StatusCode::BAD_REQUEST,
            RegistryError::Full => StatusCode::SERVICE_UNAVAILABLE,
        };
        return Err((code, e.to_string()));
    }
    Ok(())
}

pub(super) async fn clear_updating_if_release(st: &AppState, node_id: &str, version: &str) {
    let hit = {
        let mut updating = st.updating.lock().await;
        if updating.get(node_id).is_some_and(|sent| sent == version) {
            updating.remove(node_id);
            true
        } else {
            false
        }
    };
    if !hit {
        return;
    }
    let mut reg = st.reg.lock().await;
    if reg.list().iter().any(|n| n.node_id == node_id && n.update_note.as_deref() == Some("failed")) {
        reg.set_update_note(node_id, None);
    }
}

pub(super) async fn record_node_event(st: &AppState, node_id: &str, kind: zproto::EventKind, detail: String) {
    let rolled_back = kind == zproto::EventKind::UpdateFinished && detail == "rolled_back";
    let failed = kind == zproto::EventKind::UpdateFailed;
    {
        let mut reg = st.reg.lock().await;
        if rolled_back {
            reg.set_update_note(node_id, Some("rolled_back".into()));
        }
        if failed {
            reg.set_update_note(node_id, Some("failed".into()));
        }
        reg.event(node_id, kind, detail);
    }
    if rolled_back || failed {
        st.updating.lock().await.remove(node_id);
    }
}

#[cfg(test)]
mod updating_set {
    use super::*;
    use crate::registry::HelloInfo;
    use serde_json::json;
    use tokio::sync::mpsc;
    use zproto::Role;

    #[tokio::test]
    async fn hello_with_sent_version_clears_when_cache_is_empty_or_other() {
        let st = AppState::new();
        st.updating.lock().await.insert("n1".into(), "0.1.0".into());
        clear_updating_if_release(&st, "n1", "0.1.0").await;
        assert!(!st.updating.lock().await.contains_key("n1"), "пустой кэш");

        st.updating.lock().await.insert("n1".into(), "0.1.0".into());
        st.releases
            .fresh(|| {
                Ok((
                    r#"{"tag_name":"v9.9.9","prerelease":false,"assets":[]}"#.to_string(),
                    String::new(),
                ))
            })
            .unwrap();
        clear_updating_if_release(&st, "n1", "0.1.0").await;
        assert!(!st.updating.lock().await.contains_key("n1"), "в кэше другая версия");

        st.updating.lock().await.insert("n1".into(), "0.1.0".into());
        clear_updating_if_release(&st, "n1", "0.0.1").await;
        assert!(st.updating.lock().await.contains_key("n1"));
    }

    fn release_010() -> Release {
        crate::update::parse_release(
            r#"{"tag_name":"v0.1.0","prerelease":false,"assets":[
                {"name":"zvucast-aarch64","browser_download_url":"https://github.com/Vallefor/zvucast/releases/download/v0.1.0/zvucast-aarch64"}
            ]}"#,
            "abc  zvucast-aarch64\n",
        )
        .unwrap()
    }

    async fn register(st: &AppState, version: &str) -> mpsc::Receiver<CtlMsg> {
        let (tx, rx) = mpsc::channel(1);
        st.reg.lock().await.hello(HelloInfo {
            node_id: "n1".into(),
            name: "n1".into(),
            roles: vec![Role::Rx],
            version: version.to_string(),
            target: "aarch64".to_string(),
            ip: "192.0.2.10".into(),
            tx,
        });
        rx
    }

    #[tokio::test]
    async fn offline_and_closed_are_bad_request_and_drop_the_id() {
        let release = release_010();

        let st = AppState::new();
        let rx = register(&st, "0.1.0+dev").await;
        st.reg.lock().await.mark_offline("n1");
        let err = apply_update(&st, "n1", "aarch64", &release).await.unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(!st.updating.lock().await.contains_key("n1"));
        drop(rx);

        let st = AppState::new();
        let rx = register(&st, "0.1.0+dev").await;
        drop(rx);
        let err = apply_update(&st, "n1", "aarch64", &release).await.unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(!st.updating.lock().await.contains_key("n1"));
    }

    #[tokio::test]
    async fn empty_sha256_is_unavailable_and_does_not_insert() {
        let st = AppState::new();
        let mut rx = register(&st, "0.1.0").await;
        let release = crate::update::parse_release(
            r#"{"tag_name":"v0.1.0","prerelease":false,"assets":[
                {"name":"zvucast-aarch64","browser_download_url":"https://github.com/Vallefor/zvucast/releases/download/v0.1.0/zvucast-aarch64"}
            ]}"#,
            "",
        )
        .unwrap();
        assert!(release.assets["aarch64"].sha256.is_empty());
        let err = apply_update(&st, "n1", "aarch64", &release).await.unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_GATEWAY);
        assert_eq!(err.1, "релиз недоступен");
        assert!(!st.updating.lock().await.contains_key("n1"));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn update_failed_clears_the_id_and_a_second_update_is_not_blocked() {
        let st = AppState::new();
        let mut rx = register(&st, "0.1.0+dev").await;
        st.updating.lock().await.insert("n1".into(), "0.1.0".into());
        let blocked = apply_update(&st, "n1", "aarch64", &release_010()).await.unwrap_err();
        assert_eq!(blocked.0, StatusCode::CONFLICT);
        assert!(rx.try_recv().is_err(), "отказ не шлёт команду");

        record_node_event(&st, "n1", zproto::EventKind::UpdateFailed, "служба завершилась".into()).await;
        assert!(!st.updating.lock().await.contains_key("n1"));
        let note = st.reg.lock().await.list().into_iter().find(|n| n.node_id == "n1").unwrap().update_note;
        assert_eq!(note.as_deref(), Some("failed"));
        assert_eq!(
            st.reg.lock().await.last_event("n1").map(|(k, _)| *k),
            Some(zproto::EventKind::UpdateFailed)
        );

        apply_update(&st, "n1", "aarch64", &release_010()).await.unwrap();
        assert!(st.updating.lock().await.contains_key("n1"));
        assert!(matches!(rx.try_recv().unwrap(), CtlMsg::ApplyUpdate { .. }));
    }

    #[tokio::test]
    async fn rolled_back_twice_clears_the_id_and_a_second_update_is_not_blocked() {
        let st = AppState::new();
        let mut rx = register(&st, "0.1.0+dev").await;
        st.updating.lock().await.insert("n1".into(), "0.1.0".into());
        record_node_event(&st, "n1", zproto::EventKind::UpdateFinished, "rolled_back".into()).await;
        record_node_event(&st, "n1", zproto::EventKind::UpdateFinished, "rolled_back".into()).await;
        assert!(!st.updating.lock().await.contains_key("n1"));
        let note = st.reg.lock().await.list().into_iter().find(|n| n.node_id == "n1").unwrap().update_note;
        assert_eq!(note.as_deref(), Some("rolled_back"));
        apply_update(&st, "n1", "aarch64", &release_010()).await.unwrap();
        assert!(matches!(rx.try_recv().unwrap(), CtlMsg::ApplyUpdate { .. }));
    }

    async fn hello_node(st: &AppState, id: &str, ip: &str) -> mpsc::Receiver<CtlMsg> {
        let (tx, rx) = mpsc::channel(1);
        st.reg.lock().await.hello(HelloInfo {
            node_id: id.into(),
            name: id.into(),
            roles: vec![Role::Rx],
            version: "0.1.0+dev".into(),
            target: "aarch64".into(),
            ip: ip.into(),
            tx,
        });
        rx
    }

    #[tokio::test]
    async fn update_all_returns_ids_already_sent_when_a_later_send_fails() {
        let st = AppState::new();
        let mut rx_a = hello_node(&st, "a", "192.0.2.10").await;
        let rx_b = hello_node(&st, "b", "192.0.2.11").await;
        drop(rx_b);
        let body = dispatch_updates(&st, &release_010()).await.unwrap();
        assert_eq!(body.0, json!(["a"]));
        assert!(st.updating.lock().await.contains_key("a"));
        assert!(!st.updating.lock().await.contains_key("b"));
        assert!(matches!(rx_a.try_recv().unwrap(), CtlMsg::ApplyUpdate { .. }));
    }

    #[tokio::test]
    async fn update_all_errors_and_sends_nothing_when_the_first_send_fails() {
        let st = AppState::new();
        let rx_a = hello_node(&st, "a", "192.0.2.10").await;
        let mut rx_b = hello_node(&st, "b", "192.0.2.11").await;
        drop(rx_a);
        let err = dispatch_updates(&st, &release_010()).await.unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(rx_b.try_recv().is_err(), "после первого сбоя рассылка останавливается");
        let updating = st.updating.lock().await;
        assert!(!updating.contains_key("a"));
        assert!(!updating.contains_key("b"));
    }
}

