use std::net::SocketAddr;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, State};
use axum::response::IntoResponse;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use zproto::{AgentMsg, CtlMsg, Role};

use crate::registry::HelloInfo;
use crate::state::owner_ids;

use super::nodes::{push_capture_target, push_playback_target};
use super::updates::{clear_updating_if_release, record_node_event};
use super::zones::{
    feeds_cmd, sendspin_cmd, soloist_cmd, stream_ports, virtual_zones_cmd, zone_channel_cmd,
    FeedSnap,
};
use super::AppState;

pub(super) async fn ws_handler(
    State(st): State<AppState>,
    ws: WebSocketUpgrade,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, st, addr.ip().to_string()))
}


async fn handle_socket(socket: WebSocket, st: AppState, ip: String) {
    let (mut sink, mut stream) = socket.split();

    // Первый кадр обязан быть Hello — иначе закрываем соединение.
    let (node_id, name, roles, version, target, inputs, outputs, supports_virtual_output, link, setup, soloist, soloist_command) = loop {
        match stream.next().await {
            Some(Ok(Message::Text(text))) => match serde_json::from_str::<AgentMsg>(&text) {
                Ok(AgentMsg::Hello {
                    node_id,
                    name,
                    roles,
                    version,
                    target,
                    inputs,
                    outputs,
                    supports_virtual_output,
                    link,
                    setup,
                    soloist,
                    soloist_command,
                }) => break (node_id, name, roles, version, target, inputs, outputs, supports_virtual_output, link, setup, soloist, soloist_command),
                _ => {
                    tracing::warn!("ws: первое сообщение не Hello — закрываем");
                    return;
                }
            },
            Some(Ok(Message::Close(_))) | None => return,
            // ping/pong tungstenite обрабатывает сам
            Some(Ok(_)) => {}
            Some(Err(e)) => {
                tracing::warn!("ws: ошибка соединения до Hello: {e}");
                return;
            }
        }
    };

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<CtlMsg>(16);
    // Проба для финального mark_offline: после re-hello канал в реестре
    // заменён, и stale-хендлер не должен гасить уже живой узел.
    let my_tx = cmd_tx.clone();
    {
        let mut reg = st.reg.lock().await;
        reg.hello(HelloInfo {
            node_id: node_id.clone(),
            name: name.clone(),
            roles: roles.clone(),
            version: version.clone(),
            target,
            ip,
            tx: cmd_tx,
        });
        let reported = setup.is_some();
        reg.set_setup(&node_id, reported, setup.unwrap_or_default(), soloist, soloist_command);
    }
    clear_updating_if_release(&st, &node_id, &version).await;
    let reported = if inputs.is_empty() && roles.contains(&Role::Tx) {
        crate::inputs::fallback_inputs()
    } else {
        inputs
    };
    let reported_out = if outputs.is_empty() && roles.contains(&Role::Rx) {
        crate::inputs::fallback_outputs()
    } else {
        outputs
    };
    {
        let mut reg = st.reg.lock().await;
        reg.set_capture_inputs(&node_id, reported);
        reg.set_playback_outputs(&node_id, reported_out.clone());
        reg.set_supports_virtual_output(&node_id, supports_virtual_output);
        reg.set_link(&node_id, link);
    }
    tracing::info!(node = name, %node_id, "узел зарегистрирован");

    // Карта зоны-владельца, если узел — член активной зоны. Выключенный
    // выход из настроек узла в эту карту не входит. Замки по одному.
    let owned = {
        let store = st.store.lock().await;
        let stt = store.state();
        let zone = owner_ids(stt).get(&node_id).and_then(|zid| {
            stt.zones.iter().find(|z| &z.id == zid).cloned()
        });
        let prefs = stt.nodes.get(&node_id).map(|n| n.outputs.clone()).unwrap_or_default();
        (zone, prefs, FeedSnap::from_state(stt))
    };
    if let Some(zone) = owned.0 {
        let views = crate::inputs::merge_outputs(&reported_out, &owned.1);
        let reg = st.reg.lock().await;
        let ports = stream_ports(&reg, &owned.2);
        let cmd = zone_channel_cmd(&zone, &node_id, &ports, &views);
        if let Err(e) = reg.send_cmd(&node_id, cmd) {
            tracing::info!(node = name, %node_id, "SetChannelMap зоны на hello не доставлен: {e}");
        }
    }

    if supports_virtual_output {
        let (prefs, zones_cmd, soloist, sendspin, snap) = {
            let store = st.store.lock().await;
            let state = store.state();
            let meta = state.nodes.get(&node_id);
            (
                meta.map(|n| n.inputs.clone()).unwrap_or_default(),
                virtual_zones_cmd(state, &node_id),
                soloist_cmd(state, &node_id),
                sendspin_cmd(state, &node_id),
                FeedSnap::from_state(state),
            )
        };
        let held = st.silence_holds.lock().await.clone();
        let mut reg = st.reg.lock().await;
        push_capture_target(&mut reg, &node_id, &prefs);
        let _ = reg.send_cmd(&node_id, zones_cmd);
        let _ = reg.send_cmd(&node_id, soloist);
        let _ = reg.send_cmd(&node_id, sendspin);
        let ports = stream_ports(&reg, &snap);
        let _ = reg.send_cmd(&node_id, feeds_cmd(&snap, &reg, &ports, &node_id, &held));
    } else if roles.contains(&Role::Tx) {
        let prefs = {
            let store = st.store.lock().await;
            store
                .state()
                .nodes
                .get(&node_id)
                .map(|n| n.inputs.clone())
                .unwrap_or_default()
        };
        let mut reg = st.reg.lock().await;
        push_capture_target(&mut reg, &node_id, &prefs);
    }

    if roles.contains(&Role::Rx) {
        let amp = {
            let store = st.store.lock().await;
            store.state().nodes.get(&node_id).and_then(|n| {
                let line = n.amp_gpio.filter(|line| crate::amp::line_ok(*line))?;
                Some((line, n.amp_invert))
            })
        };
        let amp_on = st.amp_drive.lock().await.get(&node_id).copied().unwrap_or(false);
        let mut reg = st.reg.lock().await;
        push_playback_target(&mut reg, &node_id, &owned.1);
        if let Some((line, invert)) = amp {
            let _ = reg.send_cmd(&node_id, CtlMsg::SetAmpGpio { line: Some(line), invert });
            let _ = reg.send_cmd(&node_id, CtlMsg::SetAmpDrive { on: amp_on });
        }
    }

    loop {
        tokio::select! {
            frame = stream.next() => match frame {
                Some(Ok(Message::Text(text))) => match serde_json::from_str::<AgentMsg>(&text) {
                    Ok(AgentMsg::Telemetry(t)) => st.reg.lock().await.telemetry(&node_id, t),
                    Ok(AgentMsg::Setup { setup, soloist, soloist_command }) => {
                        st.reg.lock().await.set_setup(&node_id, true, setup, soloist, soloist_command);
                    }
                    Ok(AgentMsg::Event { kind, detail }) => {
                        record_node_event(&st, &node_id, kind, detail).await;
                    }
                    Ok(AgentMsg::Hello { .. }) => {
                        tracing::warn!(node = name, %node_id, "повторный Hello по живому сокету — игнорируем")
                    }
                    Ok(AgentMsg::Inputs { inputs }) => {
                        let prefs = {
                            let store = st.store.lock().await;
                            store.state().nodes.get(&node_id).map(|n| n.inputs.clone()).unwrap_or_default()
                        };
                        let mut reg = st.reg.lock().await;
                        reg.set_capture_inputs(&node_id, inputs);
                        push_capture_target(&mut reg, &node_id, &prefs);
                    }
                    Err(e) => tracing::warn!(node = name, "ws: неразобранное сообщение: {e}: {text}"),
                },
                Some(Ok(Message::Close(_))) | None => break,
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    tracing::warn!(node = name, "ws: ошибка соединения: {e}");
                    break;
                }
            },
            cmd = cmd_rx.recv() => match cmd {
                Some(ctl) => {
                    let text = serde_json::to_string(&ctl).unwrap_or_default();
                    if sink.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
                // Все sender'ы дропнуты (канал заменён re-hello) — выходим.
                None => break,
            },
        }
    }

    let mut reg = st.reg.lock().await;
    if reg.is_current_tx(&node_id, &my_tx) {
        reg.mark_offline(&node_id);
    }
}

