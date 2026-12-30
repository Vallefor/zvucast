use std::sync::atomic::Ordering;
use std::time::Instant;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Json, Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use zproto::{ChannelMap, CtlMsg, FeedKind, Role, SetupIssue, SoloistState};

use crate::registry::{NodeView, Registry, RegistryError};
use crate::state::clear_feed;

use super::zones::{
    feeds_cmd, node_soloist_key_raw, sendspin_cmd, soloist_cmd, stream_ports,
    virtual_zones_cmd, FeedSnap,
};
use super::{broadcast, AppState, CmdResult, SWEEP_TIMEOUT};

#[derive(Serialize)]
pub(super) struct NodeApi {
    #[serde(flatten)]
    node: NodeView,
    /// Эффективный DSCP: свой у передатчика или общий.
    dscp: u8,
    inputs: Vec<crate::inputs::InputView>,
    outputs: Vec<crate::inputs::InputView>,
    virtual_output: bool,
    supports_virtual_output: bool,
    /// Ключ Spotify этого передатчика. Нет поля — Soloist на узле не запускается.
    #[serde(skip_serializing_if = "Option::is_none")]
    soloist_key: Option<String>,
    /// Галочка «Включить Spotify».
    spotify: bool,
    /// Галочка «Включить Sendspin».
    sendspin: bool,
    /// Линия усилителя. `null` — выход не выбран.
    amp_gpio: Option<u32>,
    /// Галочка «Инвертировать»: играет — низкий уровень, молчит — высокий.
    amp_invert: bool,
    /// Сводка установки. `null` — агент отчёт не присылал.
    setup: Option<Vec<SetupIssue>>,
}

/// Сводка для `GET /api/nodes`. Без отчёта агента — `None`, даже если Spotify включён.
/// Строка Soloist дописывается только при включённом Spotify и сбое бинарника.
pub(crate) fn merge_setup(
    reported: bool,
    mut issues: Vec<SetupIssue>,
    soloist: SoloistState,
    soloist_command: &str,
    spotify: bool,
) -> Option<Vec<SetupIssue>> {
    if !reported {
        return None;
    }
    if spotify {
        let detail = match soloist {
            SoloistState::Missing => Some("бинарника нет"),
            SoloistState::Expired => Some("soloist --version завершился с кодом 10"),
            SoloistState::Failed => Some("soloist --version не ответил"),
            SoloistState::Ok | SoloistState::Unknown => None,
        };
        if let Some(detail) = detail {
            issues.push(SetupIssue {
                id: "soloist".into(),
                command: soloist_command.to_string(),
                detail: detail.into(),
            });
        }
    }
    Some(issues)
}

pub(super) async fn list_nodes(State(st): State<AppState>) -> Json<Vec<NodeApi>> {
    // sweep вызывается на каждом GET, а не фоновой задачей: так
    // детерминированнее (зафиксировано в брифе). Основной путь offline —
    // mark_offline из ws-хендлера при разрыве; sweep страхует от «мёртвых»
    // соединений, где разрыв не был замечен.
    let mut reg = st.reg.lock().await;
    reg.sweep(Instant::now(), SWEEP_TIMEOUT);
    let views = reg.list();
    let discovered: Vec<_> = views
        .iter()
        .map(|v| {
            (
                v.node_id.clone(),
                reg.capture_inputs(&v.node_id),
                v.roles.contains(&Role::Tx),
                reg.playback_outputs(&v.node_id),
                v.roles.contains(&Role::Rx),
                reg.supports_virtual_output(&v.node_id),
                reg.setup_of(&v.node_id),
            )
        })
        .collect();
    drop(reg);
    let global = st.dscp.load(Ordering::Relaxed);
    let store = st.store.lock().await;
    let state = store.state();
    let apis = views
        .into_iter()
        .zip(discovered)
        .map(|(node, (_, found, is_tx, outs, is_rx, supports, (reported, issues, soloist, command)))| {
            let meta = state.nodes.get(&node.node_id);
            let dscp = meta.and_then(|m| m.dscp).unwrap_or(global);
            let prefs = meta.map(|m| m.inputs.as_slice()).unwrap_or(&[]);
            let inputs = if is_tx {
                let found = if found.is_empty() {
                    crate::inputs::fallback_inputs()
                } else {
                    found
                };
                crate::inputs::visible_inputs(crate::inputs::merge_inputs(&found, prefs))
            } else {
                Vec::new()
            };
            let out_prefs = meta.map(|m| m.outputs.as_slice()).unwrap_or(&[]);
            let outputs = if is_rx {
                let outs = if outs.is_empty() {
                    crate::inputs::fallback_outputs()
                } else {
                    outs
                };
                crate::inputs::merge_outputs(&outs, out_prefs)
            } else {
                Vec::new()
            };
            let virtual_output = meta.is_some_and(|m| m.virtual_output);
            let soloist_key = meta.and_then(|m| node_soloist_key_raw(m.soloist_key.as_deref()));
            let spotify = meta.is_some_and(|m| m.spotify);
            let sendspin = meta.is_some_and(|m| m.sendspin);
            let amp_gpio = meta.and_then(|m| m.amp_gpio);
            let amp_invert = meta.is_some_and(|m| m.amp_invert);
            let setup = merge_setup(reported, issues, soloist, &command, spotify);
            NodeApi {
                node,
                dscp,
                inputs,
                outputs,
                virtual_output,
                supports_virtual_output: supports,
                soloist_key,
                spotify,
                sendspin,
                amp_gpio,
                amp_invert,
                setup,
            }
        })
        .collect();
    Json(apis)
}

pub(super) async fn get_dscp(State(st): State<AppState>) -> Json<Value> {
    Json(json!({ "dscp": st.dscp.load(Ordering::Relaxed) }))
}

#[derive(Deserialize)]
pub(super) struct DscpBody {
    dscp: u8,
}

pub(super) async fn set_dscp(
    State(st): State<AppState>,
    body: Result<Json<DscpBody>, JsonRejection>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let Json(b) = body.map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    if b.dscp > 63 {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("dscp {} вне диапазона 0..=63", b.dscp),
        ));
    }
    st.dscp.store(b.dscp, Ordering::Relaxed);
    // Триггер пуша: tx-узлы должны получить свежий dscp с ближайшим
    // SetEndpoints (дебаунс pusher'а схлопывает серию bump'ов в один пуш).
    st.reg.lock().await.bump_version();
    Ok(Json(json!({ "dscp": b.dscp })))
}

pub(super) async fn node_start(Path(name): Path<String>, State(st): State<AppState>) -> CmdResult {
    send_node_cmd(&st, &name, CtlMsg::Start).await
}

pub(super) async fn node_stop(Path(name): Path<String>, State(st): State<AppState>) -> CmdResult {
    send_node_cmd(&st, &name, CtlMsg::Stop).await
}

/// Команда узлу по пути /api/nodes/{name}/...: идентификатор резолвится
/// сначала как node_id, затем как имя (алиас для старых скриптов/доков,
/// спека §3). Ответ и команда — по node_id.
async fn send_node_cmd(st: &AppState, id_or_name: &str, cmd: CtlMsg) -> CmdResult {
    let mut reg = st.reg.lock().await;
    let Some(node_id) = reg.resolve(id_or_name) else {
        return Err((StatusCode::NOT_FOUND, format!("узел {id_or_name} не найден")));
    };
    match reg.send_cmd(&node_id, cmd) {
        Ok(()) => Ok(Json(json!({ "sent": node_id }))),
        Err(e) => {
            let code = match e {
                RegistryError::UnknownNode => StatusCode::NOT_FOUND,
                RegistryError::Offline => StatusCode::CONFLICT,
                // Канал закрыт/переполнен — узел завис или отвалился.
                RegistryError::Closed | RegistryError::Full => StatusCode::SERVICE_UNAVAILABLE,
            };
            if matches!(e, RegistryError::Closed) {
                reg.mark_offline(&node_id);
            }
            Err((code, e.to_string()))
        }
    }
}

pub(super) async fn start_all(State(st): State<AppState>) -> Json<Value> {
    Json(json!({ "started": broadcast(&st, CtlMsg::Start).await }))
}

pub(super) async fn stop_all(State(st): State<AppState>) -> Json<Value> {
    Json(json!({ "stopped": broadcast(&st, CtlMsg::Stop).await }))
}

/// `page`/`fresh` синхронные, а `fetch_latest` — нет. Попадание в кэш

#[derive(Deserialize, Default)]
pub(super) struct PatchNode {
    /// None — поле не тронуто; Some(None) — явный null (сброс); Some(Some(v)) — значение.
    /// `Option<Option<T>>` сам по себе null не отличит от absent (serde
    /// отдаёт null внешнему Option) — нужен deserialize_with.
    #[serde(default, deserialize_with = "de_touched")]
    display_name: Option<Option<String>>,
    #[serde(default, deserialize_with = "de_touched")]
    channel_map: Option<Option<ChannelMap>>,
    dscp: Option<u8>,
    inputs: Option<Vec<InputPatch>>,
    outputs: Option<Vec<InputPatch>>,
    virtual_output: Option<bool>,
    /// Пустая строка снимает ключ. Поле отсутствует — не трогать.
    soloist_key: Option<String>,
    /// None — не трогать.
    spotify: Option<bool>,
    sendspin: Option<bool>,
    capture_volume: Option<f64>,
    playback_volume: Option<f64>,
    device_volumes: Option<Vec<zproto::DeviceVolume>>,
    /// None — не трогать. Some(None) — отпустить выход. Some(Some(n)) — линия.
    #[serde(default, deserialize_with = "de_touched")]
    amp_gpio: Option<Option<u32>>,
    /// None — не трогать. Галочка «Инвертировать».
    #[serde(default)]
    amp_invert: Option<bool>,
}

#[derive(Deserialize)]
struct InputPatch {
    id: String,
    name: Option<String>,
    enabled: Option<bool>,
}

/// absent → None (default), null → Some(None), значение → Some(Some(v)).
fn de_touched<'de, D, T>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

fn apply_chan_patches(prefs: &mut Vec<crate::inputs::InputPref>, patches: Vec<InputPatch>) {
    for p in patches {
        if let Some(pref) = prefs.iter_mut().find(|i| i.id == p.id) {
            if let Some(name) = p.name { pref.name = name; }
            if let Some(enabled) = p.enabled { pref.enabled = enabled; }
        } else {
            prefs.push(crate::inputs::InputPref {
                id: p.id,
                name: p.name.unwrap_or_default(),
                enabled: p.enabled.unwrap_or(true),
            });
        }
    }
}

/// PATCH /api/nodes/{node_id}: display_name узла.
/// Идентификатор резолвится как node_id, затем как имя (как в start/stop).
/// `channel_map` в теле игнорируется: карта живёт в зоне, в NodeMeta не
/// пишется и SetChannelMap отсюда не уходит.
pub(super) async fn patch_node(
    Path(id_or_name): Path<String>,
    State(st): State<AppState>,
    body: Result<Json<PatchNode>, JsonRejection>,
) -> Result<Json<NodeView>, (StatusCode, String)> {
    let Json(b) = body.map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    if let Some(v) = b.capture_volume {
        if !crate::volume::accepted(v) {
            return Err((StatusCode::BAD_REQUEST, format!("capture_volume {v} вне 0..=1.5")));
        }
    }
    if let Some(v) = b.playback_volume {
        if !crate::volume::accepted(v) {
            return Err((StatusCode::BAD_REQUEST, format!("playback_volume {v} вне 0..=1.5")));
        }
    }
    if let Some(list) = &b.device_volumes {
        for item in list {
            if !crate::volume::accepted(item.volume) {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!("громкость {} = {} вне 0..=1.5", item.device, item.volume),
                ));
            }
        }
    }
    let node_id = {
        let reg = st.reg.lock().await;
        reg.resolve(&id_or_name).ok_or((
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("неизвестный узел {id_or_name}"),
        ))?
    };
    if b.amp_gpio.is_some() || b.amp_invert.is_some() {
        let plays = {
            let reg = st.reg.lock().await;
            reg.roles_of(&node_id).is_some_and(|roles| roles.contains(&Role::Rx))
        };
        if !plays {
            return Err((StatusCode::BAD_REQUEST, "gpio только у узла с воспроизведением".into()));
        }
        if let Some(Some(line)) = b.amp_gpio {
            if !crate::amp::line_ok(line) {
                return Err((StatusCode::BAD_REQUEST, format!("gpio {line} вне 2..=27")));
            }
        }
    }
    let mut meta = {
        let store = st.store.lock().await;
        store.state().nodes.get(&node_id).cloned().unwrap_or_default()
    };
    // channel_map в теле не применяем: не пишем в NodeMeta и не пушим.
    let _ = b.channel_map;
    let mut changed = false;
    if let Some(display_name) = b.display_name.clone() {
        meta.display_name = display_name.clone();
        st.reg.lock().await.set_meta(&node_id, display_name);
        changed = true;
    }
    if let Some(dscp) = b.dscp {
        if dscp > 63 {
            return Err((StatusCode::BAD_REQUEST, format!("dscp {dscp} вне диапазона 0..=63")));
        }
        meta.dscp = Some(dscp);
        changed = true;
    }
    let patched_inputs = b.inputs.is_some();
    let patched_outputs = b.outputs.is_some();
    if let Some(patches) = b.inputs {
        apply_chan_patches(&mut meta.inputs, patches);
        changed = true;
    }
    if let Some(patches) = b.outputs {
        apply_chan_patches(&mut meta.outputs, patches);
        changed = true;
    }
    let was_virtual = meta.virtual_output;
    let was_spotify = meta.spotify;
    let was_sendspin = meta.sendspin;
    if let Some(enabled) = b.virtual_output {
        meta.virtual_output = enabled;
        changed = true;
    }
    if let Some(key) = b.soloist_key.as_deref() {
        meta.soloist_key = node_soloist_key_raw(Some(key));
        changed = true;
    }
    if let Some(enabled) = b.spotify {
        meta.spotify = enabled;
        changed = true;
    }
    if let Some(enabled) = b.sendspin {
        meta.sendspin = enabled;
        changed = true;
    }
    if let Some(pin) = b.amp_gpio {
        meta.amp_gpio = pin;
        changed = true;
    }
    if let Some(invert) = b.amp_invert {
        meta.amp_invert = invert;
        changed = true;
    }
    let amp_cmd = (b.amp_gpio.is_some() || b.amp_invert.is_some()).then_some(CtlMsg::SetAmpGpio {
        line: meta.amp_gpio,
        invert: meta.amp_invert,
    });
    let drop_virtual = b.virtual_output == Some(false) && was_virtual;
    let drop_spotify = b.spotify == Some(false) && was_spotify;
    let drop_sendspin = b.sendspin == Some(false) && was_sendspin;
    let prefs = meta.inputs.clone();
    let output_prefs = meta.outputs.clone();
    if changed {
        st.update_state(|s| {
            if drop_virtual || drop_spotify || drop_sendspin {
                for zone in &mut s.zones {
                    if drop_virtual {
                        clear_feed(zone, &node_id, FeedKind::Virtual);
                    }
                    if drop_spotify {
                        clear_feed(zone, &node_id, FeedKind::Spotify);
                    }
                    if drop_sendspin {
                        clear_feed(zone, &node_id, FeedKind::Sendspin);
                    }
                }
            }
            s.nodes.insert(node_id.clone(), meta);
        })
        .await?;
    }
    let push_soloist = b.virtual_output.is_some()
        || b.soloist_key.is_some()
        || b.spotify.is_some()
        || b.sendspin.is_some();
    let zones_cmd = if push_soloist {
        let store = st.store.lock().await;
        let state = store.state();
        Some((
            b.virtual_output.is_some().then(|| virtual_zones_cmd(state, &node_id)),
            soloist_cmd(state, &node_id),
            sendspin_cmd(state, &node_id),
            FeedSnap::from_state(state),
        ))
    } else {
        None
    };
    let held = st.silence_holds.lock().await.clone();
    let amp_on = st.amp_drive.lock().await.get(&node_id).copied().unwrap_or(false);
    {
        let mut reg = st.reg.lock().await;
        if let Some((zones, soloist, sendspin, snap)) = zones_cmd {
            if reg.supports_virtual_output(&node_id) {
                if let Some(zones) = zones {
                    let _ = reg.send_cmd(&node_id, zones);
                }
                let _ = reg.send_cmd(&node_id, soloist);
                let _ = reg.send_cmd(&node_id, sendspin);
                let ports = stream_ports(&reg, &snap);
                let _ = reg.send_cmd(&node_id, feeds_cmd(&snap, &reg, &ports, &node_id, &held));
            }
        }
        if patched_inputs {
            push_capture_target(&mut reg, &node_id, &prefs);
        }
        if patched_outputs {
            push_playback_target(&mut reg, &node_id, &output_prefs);
        }
        if b.capture_volume.is_some() || b.playback_volume.is_some() || b.device_volumes.is_some() {
            let _ = reg.send_cmd(
                &node_id,
                CtlMsg::SetVolume {
                    capture: b.capture_volume,
                    playback: b.playback_volume,
                    devices: b.device_volumes.unwrap_or_default(),
                },
            );
        }
        if let Some(cmd) = amp_cmd {
            let has_line = matches!(cmd, CtlMsg::SetAmpGpio { line: Some(_), .. });
            let _ = reg.send_cmd(&node_id, cmd);
            if has_line {
                let _ = reg.send_cmd(&node_id, CtlMsg::SetAmpDrive { on: amp_on });
            }
        }
    }
    let reg = st.reg.lock().await;
    let view = reg
        .list()
        .into_iter()
        .find(|v| v.node_id == node_id)
        .ok_or((StatusCode::NOT_FOUND, format!("узел {node_id} не найден")))?;
    Ok(Json(view))
}

pub(super) fn push_capture_target(reg: &mut Registry, node_id: &str, prefs: &[crate::inputs::InputPref]) {
    let found = reg.capture_inputs(node_id);
    let views = crate::inputs::merge_inputs(&found, prefs);
    let device_key = crate::inputs::capture_target(&views);
    let _ = reg.send_cmd(node_id, CtlMsg::SetCaptureTarget { device_key });
}

pub(super) fn push_playback_target(reg: &mut Registry, node_id: &str, prefs: &[crate::inputs::InputPref]) {
    let found = reg.playback_outputs(node_id);
    let views = crate::inputs::merge_outputs(&found, prefs);
    let device_keys = crate::inputs::playback_targets(&views);
    let _ = reg.send_cmd(node_id, CtlMsg::SetPlaybackTarget { device_keys });
}

