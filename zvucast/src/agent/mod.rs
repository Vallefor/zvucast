//! Сборка агента: gst-домен (до двух пайплайнов + супервизор) + async-домен
//! (ws + zsync).
//!
//! ГРАНИЦА ПОТОКОВ: все gst-объекты (!Send) живут строго в одном выделенном
//! std::thread («gst-домен», fn `gst_domain`). Async-сторона (tokio: ws_client,
//! zsync) с gst-доменом общается только каналами:
//!   async → gst: tokio mpsc<CtlMsg> → bridge-задача → std mpsc<CtlMsg>
//!     (bridge перехватывает CtlMsg::BecomeMaster: пишет state и включает
//!     контроллер — до gst она не доходит);
//!   gst → async: tokio watch<Telemetry> (по-ролевые state/stats/ptp-offset);
//!   внутри gst-домена: по std mpsc<SupEvent> от bus-watch-потока Runner
//!   каждой половины (sup-каналы tx/rx раздельные).
//! Никакой другой код gst-объекты не трогает.
//!
//! Помимо ws_client агент поднимает stub-сервер (:8081, `stub_app`): страница
//! «мастер не найден» и ручной claim мастерства, пока ws_client не подключён
//! к живому мастеру (флаг `ws_connected`).

mod gst_domain;
mod master;

use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc as std_mpsc;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use zproto::{AgentMsg, CtlMsg, PipelineState, Role, RoleRx, RoleTx, Telemetry};

use crate::config::AgentConfig;
use crate::discovery::DISCOVERY_PORT;
use crate::supervisor::Runner;
use crate::ws_client;

use self::gst_domain::{gst_domain, GstDomainParams};
use self::master::STUB_LISTEN;
pub use self::master::{
    become_master, become_master_to, disable_master, disable_master_to, stub_app,
    successor_marker_path, MasterCtl, SystemdCtl, STATE_PATH,
};

/// Период публикации телеметрии в watch-канал.
const TELEM_PERIOD: Duration = Duration::from_millis(500);
/// Квант poll-цикла gst-домена: задержка доставки команд/sup-событий ≤ TICK.
const TICK: Duration = Duration::from_millis(50);
/// Число мгновенных рестартов пайплайна до перехода на медленный бэкофф
/// (RestartPolicy: N быстрых → 10 с).
const RESTART_MAX_FAST: u32 = 3;
/// Итог apply-скрипта. Агент читает его до сокета и удаляет до отправки.
const APPLY_STATUS_PATH: &str = crate::update::APPLY_STATUS_PATH;

/// `{result, from, to}` с result `ok` или `rolled_back`. Файл удаляется здесь,
/// до события, чтобы следующий старт не отправил его снова.
fn take_apply_result(path: &Path) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    let v: Value = serde_json::from_str(&text).ok()?;
    let result = v.get("result").and_then(|x| x.as_str())?;
    let shaped = v.get("from").and_then(|x| x.as_str()).is_some()
        && v.get("to").and_then(|x| x.as_str()).is_some()
        && (result == "ok" || result == "rolled_back");
    if !shaped {
        return None;
    }
    std::fs::remove_file(path).ok()?;
    Some(result.to_string())
}

pub async fn run(cfg: AgentConfig, node_id: String, version: String) -> Result<()> {
    // Роли разрешаются ДО запуска gst-домена и ws_client: и Hello, и набор
    // пайплайнов строятся по итоговому списку. Явный roles в конфиге
    // отключает авто-детект и не требует устройств.
    let roles = resolve_roles(&cfg, &|dev, role| device_probe(&cfg, dev, role))?;
    tracing::info!(?roles, "роли узла");

    // Один наблюдатель на процесс. spawn не открывает PTP: пока публикация
    // None, состояние Idle и смещение i64::MAX. start здесь не зовём — он
    // сразу сел бы на имя из конфига.
    let uplink = crate::uplink::watch(cfg.sync_interface.clone());
    let sync = zsync::spawn(cfg.ptp_priority);
    let ptp_offset = sync.offset_ns.clone();
    let mut ptp_link = uplink.clone();
    tokio::spawn(async move {
        loop {
            let name = ptp_link.borrow_and_update().clone().map(|link| link.name);
            sync.set_interface(name);
            if ptp_link.changed().await.is_err() {
                break;
            }
        }
    });

    let (telem_tx, telem_rx) = watch::channel(initial_telemetry(&roles));
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<CtlMsg>(8);
    // события gst-домена → контроллер (через ws_client); закрытие канала
    // сигнализирует ws_client о смерти gst-домена
    let (events_tx, events_rx) = mpsc::channel::<AgentMsg>(16);
    // Флаг живой ws-сессии с мастером: ws_client ставит/снимает, stub-сервер
    // читает (claim отклоняется, пока мастер жив).
    let ws_connected = Arc::new(AtomicBool::new(false));

    // Stub-сервер (:8081): страница «мастер не найден» + ручной claim. Порт
    // занят — warn, агент продолжает без stub'а. Предпроверка claim шлёт
    // discovery-запрос на broadcast (как ws_client::Discovery::default).
    {
        let stub = stub_app(
            Path::new(STATE_PATH),
            ws_connected.clone(),
            Arc::new(SystemdCtl),
            format!("255.255.255.255:{DISCOVERY_PORT}"),
            uplink.clone(),
        );
        tokio::spawn(async move {
            match tokio::net::TcpListener::bind(STUB_LISTEN).await {
                Ok(listener) => {
                    tracing::info!("stub-сервер: http://{STUB_LISTEN} (мастер не найден)");
                    if let Err(e) = axum::serve(listener, stub).await {
                        tracing::error!("stub-сервер завершился ошибкой: {e}");
                    }
                }
                Err(e) => {
                    tracing::warn!("stub-сервер: bind {STUB_LISTEN}: {e} — продолжаю без него")
                }
            }
        });
    }

    // Список входов снимаем один раз, до gst-потока. Повторный DeviceMonitor
    // при живом пайплайне может зависнуть и больше не отпустить реконнект.
    let inputs = if roles.contains(&Role::Tx) {
        let found = crate::inputs::discover_capture_channels();
        tracing::info!(n = found.len(), "устройства захвата");
        if found.is_empty() {
            crate::inputs::fallback_inputs()
        } else {
            found
        }
    } else {
        Vec::new()
    };
    let outputs = if roles.contains(&Role::Rx) {
        let found = crate::inputs::discover_playback_channels();
        tracing::info!(n = found.len(), "устройства воспроизведения");
        if found.is_empty() {
            crate::inputs::fallback_outputs()
        } else {
            found
        }
    } else {
        Vec::new()
    };

    // gst-домен: единственный владелец gst-объектов.
    let (gst_tx, gst_rx) = std_mpsc::channel::<CtlMsg>();
    let gst_cfg = cfg.clone();
    let gst_roles = roles.clone();
    let gst_ptp = ptp_offset.clone();
    let gst_inputs = inputs.clone();
    let gst_uplink = uplink.clone();
    std::thread::Builder::new()
        .name("zvucast-gst".into())
        .spawn(move || {
            gst_domain(GstDomainParams {
                cfg: gst_cfg,
                roles: gst_roles,
                telem_tx,
                ptp_offset: gst_ptp,
                cmd_rx: gst_rx,
                events: events_tx,
                hardware_inputs: gst_inputs,
                uplink: gst_uplink,
            })
        })?;

    // bridge async → gst. BecomeMaster/DisableController перехватываются
    // здесь (async-домен, до gst): пишем state + включаем/выключаем
    // контроллер — узел становится/перестаёт быть мастером.
    // fs + systemctl блокирующие и systemctl может идти секунды — уходим в
    // spawn_blocking, не стопая worker-thread (review, Minor).
    tokio::spawn(async move {
        while let Some(ctl) = cmd_rx.recv().await {
            if let CtlMsg::BecomeMaster { state } = &ctl {
                let state = state.clone();
                tokio::task::spawn_blocking(move || match become_master(&state, &SystemdCtl) {
                    Ok(()) => tracing::info!("BecomeMaster: state записан, контроллер запущен"),
                    Err(e) => {
                        tracing::error!("BecomeMaster: занять роль мастера не удалось: {e:#}")
                    }
                });
                continue;
            }
            if let CtlMsg::DisableController = &ctl {
                tokio::task::spawn_blocking(move || match disable_master(&SystemdCtl) {
                    Ok(()) => tracing::info!("DisableController: контроллер выключен, маркер снят"),
                    Err(e) => {
                        tracing::error!("DisableController: выключить контроллер не удалось: {e:#}")
                    }
                });
                continue;
            }
            if gst_tx.send(ctl).is_err() {
                break;
            }
        }
    });

    let supports_virtual_output =
        roles.contains(&Role::Tx) && cfg.playback_backend == crate::config::Backend::PipeWire;
    let pending_finished = take_apply_result(Path::new(APPLY_STATUS_PATH));
    let (setup_tx, setup_rx) = watch::channel(crate::setup::SetupSnapshot::pending());
    // Одноразовый осмотр при старте агента (до запуска звука): без минутного
    // цикла не форкает gst-inspect/systemctl во время воспроизведения и сразу
    // даёт контроллеру актуальную сводку готовности без 5с ожидания.
    let setup_backend = cfg.playback_backend;
    let setup_is_tx = roles.contains(&Role::Tx);
    let mut setup_uplink = uplink.clone();
    tokio::spawn(async move {
        let active_iface = tokio::time::timeout(
            Duration::from_millis(500),
            setup_uplink.wait_for(|link| link.is_some()),
        )
        .await
        .ok()
        .and_then(|res| res.ok())
        .and_then(|guard| guard.as_ref().map(|link| link.name.clone()));
        let ctx = crate::setup::InspectCtx {
            backend: setup_backend,
            is_tx: setup_is_tx,
            active_iface,
        };
        if let Ok(snap) = tokio::task::spawn_blocking(move || {
            crate::setup::inspect_with(&crate::setup::SystemHost, &ctx)
        })
        .await
        {
            let _ = setup_tx.send(snap);
        }
    });
    ws_client::run(ws_client::WsClientParams {
        cfg,
        discovery: ws_client::Discovery::default(),
        node_id,
        version,
        roles,
        inputs,
        outputs,
        supports_virtual_output,
        telem: telem_rx,
        ptp_offset,
        ws_connected,
        cmds: cmd_tx,
        events: events_rx,
        uplink,
        setup: setup_rx,
        pending_finished,
    })
    .await
}


/// Разрешение ролей узла. Явный список из конфига: дедуп, канонический
/// порядок [Tx, Rx]; устройства не требуются. None — авто-детект probe'ом.
/// playback_backend=pipewire пробует tx и rx без имени устройства (в probe
/// уходит плейсхолдер). alsa открывать нечего — ошибка: roles надо задать явно.
/// Пустой итог — Err (агенту нечего делать).
pub(crate) fn resolve_roles(
    cfg: &AgentConfig,
    probe: &dyn Fn(&str, Role) -> bool,
) -> Result<Vec<Role>> {
    let canonical = |mut roles: Vec<Role>| -> Vec<Role> {
        roles.sort_by_key(|r| match r {
            Role::Tx => 0,
            Role::Rx => 1,
        });
        roles.dedup();
        roles
    };
    match &cfg.roles {
        Some(list) => {
            let roles = canonical(list.clone());
            anyhow::ensure!(
                !roles.is_empty(),
                "roles задан, но пуст — укажи хотя бы одну роль или убери поле для авто-детекта"
            );
            Ok(roles)
        }
        None => {
            let mut roles = Vec::new();
            if cfg.playback_backend == crate::config::Backend::PipeWire {
                // Плейсхолдер любой: имя устройства из конфига не читаем.
                for role in [Role::Tx, Role::Rx] {
                    if probe("pipewire", role) {
                        roles.push(role);
                    } else {
                        tracing::warn!(
                            "авто-детект: pipewire {role:?} недоступен — роль пропущена"
                        );
                    }
                }
            } else {
                anyhow::bail!("нечего открывать для авто-детекта — задай roles явно");
            }
            let roles = canonical(roles);
            anyhow::ensure!(
                !roles.is_empty(),
                "авто-детект не нашёл ни одной рабочей роли \
                 (для playback_backend=\"pipewire\" проверь, что PipeWire запущен и агент видит его сокет)"
            );
            Ok(roles)
        }
    }
}

/// Проба устройства вывода/захвата через gst. playback_backend=PipeWire
/// пробует обе роли pipewiresink'ом и имя устройства не задаёт (выход
/// выбирает WirePlumber). pipewiresrc здесь не собирается: из Ready его
/// dispose роняет процесс в libgstpipewire (см. Drop у Runner). Иначе
/// ALSA-проба: alsasrc (tx) / alsasink (rx) с property device переводится
/// в Ready — устройство существует и не занято.
/// Ошибка probe'а выключает роль (спека §8); явный список roles в конфиге —
/// способ отключить ошибочно детектируемую роль.
pub(crate) fn device_probe(cfg: &AgentConfig, device: &str, role: Role) -> bool {
    use gstreamer::prelude::*;
    let _ = gstreamer::init();
    let factory = probe_factory(cfg, role);
    if cfg.playback_backend == crate::config::Backend::PipeWire {
        let Ok(el) = gstreamer::ElementFactory::make(factory).build() else {
            return false;
        };
        let ok = el.set_state(gstreamer::State::Ready).is_ok();
        let _ = el.set_state(gstreamer::State::Null);
        return ok;
    }
    let Ok(el) = gstreamer::ElementFactory::make(factory)
        .property("device", device)
        .build()
    else {
        return false;
    };
    let ok = el.set_state(gstreamer::State::Ready).is_ok();
    let _ = el.set_state(gstreamer::State::Null);
    ok
}

/// Фабрика элемента пробы без открытия устройства.
/// PipeWire (любая роль) — pipewiresink; Alsa tx — alsasrc; Alsa rx — alsasink.
fn probe_factory(cfg: &AgentConfig, role: Role) -> &'static str {
    match (cfg.playback_backend, role) {
        (crate::config::Backend::PipeWire, _) => "pipewiresink",
        (crate::config::Backend::Alsa, Role::Tx) => "alsasrc",
        (crate::config::Backend::Alsa, Role::Rx) => "alsasink",
    }
}


/// Телеметрия tx-половины. Несобранный пайплайн (None) → state=Error:
/// роль есть в наборе, но пайплайн не жив — это и есть ошибочное состояние.
pub(crate) fn tx_telemetry(slot: &Option<Runner>) -> RoleTx {
    match slot {
        Some(r) => {
            let s = r.stats();
            RoleTx {
                state: r.state(),
                rms_l: s.rms_l,
                rms_r: s.rms_r,
            }
        }
        None => RoleTx {
            state: PipelineState::Error,
            rms_l: 0.0,
            rms_r: 0.0,
        },
    }
}

/// Телеметрия rx-половины. queue_ms=-1 у None — «нет данных», как прежде.
pub(crate) fn rx_telemetry(slot: &Option<Runner>) -> RoleRx {
    match slot {
        Some(r) => {
            let s = r.stats();
            RoleRx {
                state: r.state(),
                dropped: s.dropped,
                rendered: s.rendered,
                queue_ms: s.queue_ms,
            }
        }
        None => RoleRx {
            state: PipelineState::Error,
            dropped: 0,
            rendered: 0,
            queue_ms: -1,
        },
    }
}

/// Стартовое значение watch-канала телеметрии: половины по набору ролей в
/// Stopped, ptp — «нет данных» (i64::MAX) до первого тика zsync.
pub(crate) fn initial_telemetry(roles: &[Role]) -> Telemetry {
    Telemetry {
        tx: roles.contains(&Role::Tx).then_some(RoleTx {
            state: PipelineState::Stopped,
            rms_l: 0.0,
            rms_r: 0.0,
        }),
        rx: roles.contains(&Role::Rx).then_some(RoleRx {
            state: PipelineState::Stopped,
            dropped: 0,
            rendered: 0,
            queue_ms: -1,
        }),
        ptp_offset_ns: i64::MAX,
        uptime_s: 0,
        capture_volume: None,
        playback_volume: None,
        device_volumes: Vec::new(),
        feeds: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::gst_domain::*;
    use super::master::claim_precheck;
    use crate::supervisor::RestartPolicy;
    use std::cell::RefCell;
    use std::time::Instant;
    use zproto::{ChannelMap, ZoneEndpoints};
    use gstreamer::prelude::*;
    use zproto::{ChanSel, Endpoint};

    #[test]
    fn amplifier_follows_playback() {
        assert!(!rx_playing(&None));
        let idle = RoleHalf::new();
        assert!(!rx_playing(&Some(idle)));
        let mut half = RoleHalf::new();
        half.gate.on_start();
        assert!(rx_playing(&Some(half)));
        let mut stopped = RoleHalf::new();
        stopped.gate.on_start();
        stopped.gate.on_stop();
        assert!(!rx_playing(&Some(stopped)));
    }

    #[test]
    fn feed_tail_stays_quiet_and_plays_only_when_built() {
        gstreamer::init().unwrap();
        let cfg = crate::config::PipelineCfg::default_tx();
        let zones = vec![zproto::ZoneEndpoints {
            zone_id: "hall".into(),
            endpoints: vec![],
        }];
        let pipe = crate::pipeline::build_tx_unicast_pw(
            &cfg,
            &zones,
            0,
            Some("mic"),
            &mut crate::pipeline::LoopbackUdp,
        )
        .unwrap();
        let feeds = vec![zproto::FeedSend {
            zone_id: "hall".into(),
            kind: zproto::FeedKind::Spotify,
            monitor: "zvucast-spotify-hall-monitor".into(),
            endpoints: vec![Endpoint {
                ip: "192.0.2.10".into(),
                port: 5010,
            }],
        }];
        crate::pipeline::reconcile_feed_tails(&pipe, &feeds, 0, &mut crate::pipeline::LoopbackUdp)
            .unwrap();
        let runner = Runner::from_pipeline_for_test(pipe);
        let missing = runner.feed_levels(&[zproto::FeedSend {
            zone_id: "bed".into(),
            kind: zproto::FeedKind::Sendspin,
            monitor: "absent".into(),
            endpoints: vec![],
        }]);
        assert!(missing.is_empty(), "несобранной ветки в feeds нет — уровень не выдумываем");
        let before = runner.feed_levels(&feeds);
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].zone_id, "hall");
        assert_eq!(before[0].kind, zproto::FeedKind::Spotify);
        assert_eq!(before[0].state, PipelineState::Stopped);
        assert_eq!(before[0].rms_l, 0.0, "неиграющий хвост не выглядит громким");
        assert_eq!(before[0].rms_r, 0.0);
        runner.start().unwrap();
        let _ = runner.pipeline().state(gstreamer::ClockTime::from_seconds(2));
        let after = runner.feed_levels(&feeds);
        assert_eq!(after[0].state, PipelineState::Playing, "ветка собрана и играет");
        assert_eq!(after[0].rms_l, -700.0, "нет сигнала — тихий уровень, не 0");
        assert_eq!(after[0].rms_r, -700.0);
        let (bus_tx, _bus_rx) = std::sync::mpsc::channel();
        runner.spawn_bus_watch(bus_tx);
        let feed_src = runner
            .pipeline()
            .by_name("feed-spotify-hall")
            .unwrap()
            .dynamic_cast::<gstreamer_app::AppSrc>()
            .unwrap();
        let frame = {
            let mut bytes = vec![0u8; 1920];
            for chunk in bytes.chunks_exact_mut(4) {
                chunk[..2].copy_from_slice(&16_000i16.to_le_bytes());
                chunk[2..].copy_from_slice(&16_000i16.to_le_bytes());
            }
            bytes
        };
        for _ in 0..20 {
            let mut buf = gstreamer::Buffer::from_slice(frame.clone());
            {
                let b = buf.get_mut().unwrap();
                b.set_duration(gstreamer::ClockTime::from_mseconds(10));
            }
            feed_src.push_buffer(buf).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let mut feed_rms = -90.0;
        while std::time::Instant::now() < deadline {
            feed_rms = runner.feed_levels(&feeds)[0].rms_l;
            if feed_rms > -30.0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(
            feed_rms > -30.0,
            "сигнал фида виден на его level, rms={feed_rms}"
        );
        let mic = runner.stats();
        assert_eq!(mic.rms_l, 0.0, "lev микрофона не берёт уровень фида");
        assert_eq!(mic.rms_r, 0.0);
        runner.stop();
    }

    /// Живой SetFeeds: хвост с udpsink, затем пересборка в fakesink и обратно.
    /// Сырые кадры захвата без PTS обязаны остаться видны на level.
    #[test]
    fn virtual_feed_measures_raw_capture_chunks() {
        gstreamer::init().unwrap();
        let zone_id = "01303ec9-e89b-4de1-913c-335be5bd5644";
        let cfg = crate::config::PipelineCfg::default_tx();
        let zones = vec![zproto::ZoneEndpoints {
            zone_id: zone_id.into(),
            endpoints: vec![],
        }];
        let pipe = crate::pipeline::build_tx_unicast_pw(
            &cfg,
            &zones,
            0,
            Some("mic"),
            &mut crate::pipeline::LoopbackUdp,
        )
        .unwrap();
        let speakers = vec![Endpoint {
            ip: "192.0.2.10".into(),
            port: 5010,
        }];
        let with_speakers = vec![zproto::FeedSend {
            zone_id: zone_id.into(),
            kind: zproto::FeedKind::Virtual,
            monitor: format!("zvucast-{zone_id}-monitor"),
            endpoints: speakers,
        }];
        let held = vec![zproto::FeedSend {
            zone_id: zone_id.into(),
            kind: zproto::FeedKind::Virtual,
            monitor: format!("zvucast-{zone_id}-monitor"),
            endpoints: vec![],
        }];
        let runner = Runner::from_pipeline_for_test(pipe);
        runner.start().unwrap();
        let _ = runner.pipeline().state(gstreamer::ClockTime::from_seconds(2));
        let (bus_tx, _bus_rx) = std::sync::mpsc::channel();
        runner.spawn_bus_watch(bus_tx);
        let frame = {
            let mut bytes = vec![0u8; 128 * 2 * 2];
            for chunk in bytes.chunks_exact_mut(4) {
                chunk[..2].copy_from_slice(&16_000i16.to_le_bytes());
                chunk[2..].copy_from_slice(&16_000i16.to_le_bytes());
            }
            bytes
        };
        let pump = |feeds: &[zproto::FeedSend], phase: &str| {
            crate::pipeline::reconcile_feed_tails(
                runner.pipeline(),
                feeds,
                0,
                &mut crate::pipeline::LoopbackUdp,
            )
            .unwrap();
            let feed_src = runner
                .pipeline()
                .by_name(&format!("feed-virtual-{zone_id}"))
                .unwrap()
                .dynamic_cast::<gstreamer_app::AppSrc>()
                .unwrap();
            for _ in 0..80 {
                let buf = gstreamer::Buffer::from_slice(frame.clone());
                feed_src.push_buffer(buf).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(3));
            }
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            let mut feed_rms = -90.0;
            while std::time::Instant::now() < deadline {
                feed_rms = runner.feed_levels(feeds)[0].rms_l;
                if feed_rms > -30.0 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            assert!(
                feed_rms > -30.0,
                "{phase}: rms={feed_rms} appsrc={:?}",
                feed_src.current_state()
            );
        };
        pump(&with_speakers, "udpsink на живом пайплайне");
        pump(&held, "пересборка в fakesink, пока играет");
        pump(&with_speakers, "обратно в udpsink, пока играет");
        runner.stop();
    }

    /// Срыв живого reconcile не записывает набор как применённый: runner снят,
    /// гейт вооружён, повтор того же списка не no-op.
    #[test]
    fn failed_feed_apply_does_not_stick_and_arms_the_gate() {
        gstreamer::init().unwrap();
        struct FailUdp;
        impl crate::pipeline::LocalUdp for FailUdp {
            fn tx(&mut self) -> anyhow::Result<std::net::UdpSocket> {
                anyhow::bail!("сокет вида недоступен");
            }
            fn rx(&mut self, _port: u16) -> anyhow::Result<std::net::UdpSocket> {
                anyhow::bail!("сокет вида недоступен");
            }
        }
        let previous = vec![zproto::FeedSend {
            zone_id: "hall".into(),
            kind: zproto::FeedKind::Sendspin,
            monitor: "zvucast-sendspin-hall-monitor".into(),
            endpoints: vec![],
        }];
        let next = vec![zproto::FeedSend {
            zone_id: "hall".into(),
            kind: zproto::FeedKind::Spotify,
            monitor: "zvucast-spotify-hall-monitor".into(),
            endpoints: vec![Endpoint {
                ip: "192.0.2.10".into(),
                port: 5010,
            }],
        }];
        let wanted = RefCell::new(previous.clone());
        let applied = RefCell::new(previous.clone());
        let failed = RefCell::new(false);
        let mut half = RoleHalf::new();
        half.runner = Some(Runner::from_pipeline_for_test(gstreamer::Pipeline::new()));

        assert_eq!(
            handle_set_feeds(
                &wanted,
                &applied,
                &failed,
                previous.clone(),
                &mut half,
                0,
                Some(&mut FailUdp),
            ),
            SetFeedsOutcome::Unchanged,
            "применённый набор не открывает сокет"
        );
        assert!(half.runner.is_some());
        assert!(half.gate.restart_at.is_none());

        assert_eq!(
            handle_set_feeds(
                &wanted,
                &applied,
                &failed,
                next.clone(),
                &mut half,
                0,
                Some(&mut FailUdp),
            ),
            SetFeedsOutcome::Rebuild
        );
        assert_eq!(
            applied.borrow().as_slice(),
            previous.as_slice(),
            "срыв не делает новый набор применённым"
        );
        assert_eq!(
            wanted.borrow().as_slice(),
            next.as_slice(),
            "make_tx собирает хвосты из нового списка"
        );
        assert!(*failed.borrow());
        assert!(half.runner.is_none(), "runner снят");
        assert!(half.gate.restart_at.is_some(), "гейт вооружён");

        assert_ne!(
            handle_set_feeds(
                &wanted,
                &applied,
                &failed,
                next.clone(),
                &mut half,
                0,
                Some(&mut FailUdp),
            ),
            SetFeedsOutcome::Unchanged,
            "тот же SetFeeds не no-op, пока ошибка не залечена"
        );
        assert_eq!(applied.borrow().as_slice(), previous.as_slice());
        assert!(half.runner.is_none());

        feeds_built(&applied, &failed, &wanted.borrow());
        assert_eq!(
            handle_set_feeds(
                &wanted,
                &applied,
                &failed,
                next,
                &mut half,
                0,
                Some(&mut FailUdp),
            ),
            SetFeedsOutcome::Unchanged,
            "после make_tx тот же набор уже применён"
        );
    }

    #[test]
    fn open_plan_follows_the_backend_table() {
        use crate::config::Backend;
        let alsa = "plughw:CARD=Generic_1";
        let node = "alsa_input.usb-mic";
        let sink = "alsa_output.pci.analog-stereo";

        assert_eq!(tx_open(Backend::Alsa, Some(alsa)), TxOpen::Alsa(alsa.into()));
        assert_eq!(tx_open(Backend::Alsa, None), TxOpen::Missing);
        assert_eq!(tx_open(Backend::Alsa, Some(node)), TxOpen::Missing);
        assert_eq!(tx_open(Backend::PipeWire, Some(node)), TxOpen::PipeWire(node.into()));
        assert_eq!(
            tx_open(Backend::PipeWire, Some("zvucast")),
            TxOpen::PipeWire("zvucast-monitor".into())
        );
        assert_eq!(
            tx_open(Backend::PipeWire, Some("zvucast-hall")),
            TxOpen::PipeWire("zvucast-hall-monitor".into())
        );
        assert_eq!(
            tx_open(Backend::PipeWire, Some("zvucast-hall-monitor")),
            TxOpen::PipeWire("zvucast-hall-monitor".into())
        );
        assert_eq!(tx_open(Backend::PipeWire, Some(alsa)), TxOpen::Silence);
        assert_eq!(tx_open(Backend::PipeWire, None), TxOpen::Silence);

        assert_eq!(rx_open(Backend::Alsa, Some(alsa)), RxOpen::Alsa(alsa.into()));
        assert_eq!(rx_open(Backend::Alsa, None), RxOpen::Missing);
        assert_eq!(rx_open(Backend::Alsa, Some("zvucast")), RxOpen::Missing);
        assert_eq!(rx_open(Backend::Alsa, Some("zvucast-hall")), RxOpen::Missing);
        assert_eq!(rx_open(Backend::PipeWire, Some(sink)), RxOpen::PipeWire(Some(sink.into())));
        assert_eq!(rx_open(Backend::PipeWire, None), RxOpen::PipeWire(None));
        assert_eq!(rx_open(Backend::PipeWire, Some(alsa)), RxOpen::PipeWire(None));
        assert_eq!(rx_open(Backend::PipeWire, Some("zvucast")), RxOpen::PipeWire(None));
        assert_eq!(rx_open(Backend::PipeWire, Some("zvucast-hall")), RxOpen::PipeWire(None));
    }

    fn cfg_for_mixed() -> AgentConfig {
        AgentConfig {
            name: "test".into(),
            id: None,
            roles: None,
            controller: "ws://127.0.0.1:9/ws".into(),
            playback_backend: crate::config::Backend::Alsa,
            sync_interface: "end0".into(),
            ptp_priority: 128,
            pipeline: crate::config::PipelineCfg::default_rx(),
        }
    }

    #[test]
    fn resolve_roles_autodetect_uses_probe() {
        // Alsa открывать нечего: удачный probe роли не добавляет.
        let cfg = cfg_for_mixed();
        let err = resolve_roles(&cfg, &|_, _| true).unwrap_err();
        assert!(err.to_string().contains("roles"), "{err}");

        // PipeWire: probe выбирает роли. Плейсхолдер не из конфига.
        let mut cfg = cfg_for_mixed();
        cfg.playback_backend = crate::config::Backend::PipeWire;
        let roles = resolve_roles(&cfg, &|_, role| role == Role::Rx).unwrap();
        assert_eq!(roles, vec![Role::Rx]);
        let roles = resolve_roles(&cfg, &|_, _| true).unwrap();
        assert_eq!(roles, vec![Role::Tx, Role::Rx]);
        assert!(resolve_roles(&cfg, &|_, _| false).is_err());
    }

    #[test]
    fn resolve_roles_explicit_does_not_need_devices() {
        let mut cfg = cfg_for_mixed();
        cfg.roles = Some(vec![Role::Tx]);
        let roles = resolve_roles(&cfg, &|_, _| true).unwrap();
        assert_eq!(roles, vec![Role::Tx]);

        let mut cfg = cfg_for_mixed();
        cfg.roles = Some(vec![Role::Rx]);
        cfg.playback_backend = crate::config::Backend::Alsa;
        let roles = resolve_roles(&cfg, &|_, _| true).unwrap();
        assert_eq!(roles, vec![Role::Rx]);

        let mut cfg = cfg_for_mixed();
        cfg.roles = Some(vec![Role::Rx, Role::Rx, Role::Tx]);
        let roles = resolve_roles(&cfg, &|_, _| true).unwrap();
        assert_eq!(
            roles,
            vec![Role::Tx, Role::Rx],
            "дедуп + канонический порядок"
        );

        let mut cfg = cfg_for_mixed();
        cfg.roles = Some(vec![]);
        assert!(
            resolve_roles(&cfg, &|_, _| true).is_err(),
            "пустой список — ошибка"
        );
    }

    #[test]
    fn resolve_roles_alsa_without_devices_asks_for_roles() {
        let mut cfg = cfg_for_mixed();
        cfg.roles = None;
        cfg.playback_backend = crate::config::Backend::Alsa;
        let e = resolve_roles(&cfg, &|_, _| true).unwrap_err();
        assert!(
            e.to_string().contains("roles"),
            "без устройств роли надо задать явно: {e}"
        );
    }

    #[test]
    fn resolve_roles_pipewire_skips_device_requirement() {
        let mut cfg = cfg_for_mixed();
        cfg.roles = Some(vec![Role::Rx]);
        cfg.playback_backend = crate::config::Backend::PipeWire;
        let roles = resolve_roles(&cfg, &|_, _| true).unwrap();
        assert_eq!(roles, vec![Role::Rx]);
    }

    #[test]
    fn resolve_roles_pipewire_autodetect_without_device() {
        let mut cfg = cfg_for_mixed();
        cfg.roles = None;
        cfg.playback_backend = crate::config::Backend::PipeWire;
        let roles = resolve_roles(&cfg, &|_, role| role == Role::Rx).unwrap();
        assert_eq!(roles, vec![Role::Rx]);

        // probe подтверждает обе роли; имя устройства из конфига не читается.
        let roles = resolve_roles(&cfg, &|_, _| true).unwrap();
        assert_eq!(roles, vec![Role::Tx, Role::Rx]);

        let seen = std::cell::RefCell::new(Vec::new());
        let roles = resolve_roles(&cfg, &|dev, role| {
            seen.borrow_mut().push((dev.to_string(), role));
            true
        })
        .unwrap();
        let seen = seen.into_inner();
        assert_eq!(roles, vec![Role::Tx, Role::Rx]);
        assert!(
            seen.iter().any(|(_, role)| *role == Role::Tx)
                && seen.iter().any(|(_, role)| *role == Role::Rx),
            "pipewire пробует tx и rx: {seen:?}"
        );
        assert!(
            seen.iter().all(|(dev, _)| !dev.contains("CARD")),
            "плейсхолдер, устройство не читается: {seen:?}"
        );
    }

    #[test]
    fn probe_factory_follows_backend_and_role() {
        let mut cfg = cfg_for_mixed();
        cfg.playback_backend = crate::config::Backend::PipeWire;
        assert_eq!(probe_factory(&cfg, Role::Tx), "pipewiresink");
        assert_eq!(probe_factory(&cfg, Role::Rx), "pipewiresink");

        cfg.playback_backend = crate::config::Backend::Alsa;
        assert_eq!(probe_factory(&cfg, Role::Tx), "alsasrc");
        assert_eq!(probe_factory(&cfg, Role::Rx), "alsasink");
    }

    #[test]
    fn telemetry_split_by_role() {
        let err = rx_telemetry(&None);
        assert_eq!(err.state, PipelineState::Error);
        assert_eq!(err.queue_ms, -1);
        let err = tx_telemetry(&None);
        assert_eq!(err.state, PipelineState::Error);

        let t = initial_telemetry(&[Role::Tx, Role::Rx]);
        assert!(t.tx.is_some() && t.rx.is_some());
        assert_eq!(t.tx.as_ref().unwrap().state, PipelineState::Stopped);
        assert_eq!(t.rx.as_ref().unwrap().state, PipelineState::Stopped);
        assert_eq!(
            t.ptp_offset_ns,
            i64::MAX,
            "нет данных от zsync до первого тика"
        );
        assert_eq!(t.uptime_s, 0);
        let only_tx = initial_telemetry(&[Role::Tx]);
        assert!(only_tx.rx.is_none(), "нет роли rx — половина null");
    }

    /// Тестовая фабрика Runner'ов без ALSA: audiotestsrc → fakesink
    /// (как sine_pipeline в supervisor). gst::init идемпотентен.
    fn fakesink_runner() -> Result<Runner> {
        gstreamer::init().unwrap();
        let pipe =
            gstreamer::parse::launch("audiotestsrc ! audio/x-raw,rate=48000,channels=2 ! fakesink")
                .unwrap()
                .downcast::<gstreamer::Pipeline>()
                .unwrap();
        Ok(Runner::from_pipeline_for_test(pipe))
    }

    /// set_state(Playing) — асинхронный переход (preroll): поллим state,
    /// как stats_flow_for_test_pipeline в supervisor.
    fn wait_state(r: &Runner, want: PipelineState) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while r.state() != want && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(r.state(), want);
    }

    /// Ревью: Failed после Stop НЕ должен возвращать пайплайн в Playing —
    /// рестарт не вооружается (want_playing == false после Stop).
    #[test]
    fn stop_then_failed_does_not_restart() {
        let mut gate = PlayGate::default();
        let mut policy = RestartPolicy::new(RESTART_MAX_FAST);
        let mut slot = Some(fakesink_runner().unwrap());

        gate.on_start();
        slot.as_ref().unwrap().start().unwrap();
        wait_state(slot.as_ref().unwrap(), PipelineState::Playing);

        gate.on_stop();
        // Error на шине после Stop (гонка teardown ≤ BUS_WATCH_POLL)
        gate.on_failed(&mut policy);
        assert!(
            gate.restart_at.is_none(),
            "Failed после Stop не вооружает рестарт — иначе пайплайн вернётся в Playing"
        );
        assert!(!gate.due());

        // поведение цикла: Runner дропаем, слот пуст, рестарт не планируется
        drop_runner(&mut slot);
        assert!(slot.is_none());
        assert!(
            !gate.due(),
            "рестарт так и не вооружён — в Playing не вернёмся"
        );
    }

    /// Ревью: Failed при want_playing (юзер ждёт звук) вооружает рестарт,
    /// который собирает пайплайн и возвращает его в Playing.
    #[test]
    fn failed_with_want_playing_restarts_to_playing() {
        let mut gate = PlayGate::default();
        let mut policy = RestartPolicy::new(RESTART_MAX_FAST);
        let mut slot = Some(fakesink_runner().unwrap());

        gate.on_start();
        slot.as_ref().unwrap().start().unwrap();
        gate.on_failed(&mut policy);
        assert!(
            gate.restart_at.is_some(),
            "Failed при want_playing вооружает рестарт"
        );

        drop_runner(&mut slot);
        let deadline = Instant::now() + Duration::from_secs(2);
        while !gate.due() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            gate.due(),
            "рестарт назрел (первые N попыток — без задержки)"
        );

        let kind = gate.take_kind();
        assert_eq!(kind, RestartKind::BuildAndStart);
        run_restart(&fakesink_runner, &mut slot, kind).unwrap();
        wait_state(slot.as_ref().unwrap(), PipelineState::Playing);
        drop_runner(&mut slot);
    }

    /// Ревью (а): ретрай первичной сборки (ALSA занят при старте агента)
    /// не запускает пайплайн сам — сборка без старта, пока нет Start.
    #[test]
    fn build_retry_without_start_stays_stopped() {
        let mut gate = PlayGate::default();
        let mut policy = RestartPolicy::new(RESTART_MAX_FAST);
        let mut slot: Option<Runner> = None;

        // имитация упавшей первичной сборки: ретрай вооружён, Start не было
        gate.arm(&mut policy);
        let kind = gate.take_kind();
        assert_eq!(
            kind,
            RestartKind::BuildOnly,
            "без Start рестарт — только сборка"
        );
        run_restart(&fakesink_runner, &mut slot, kind).unwrap();
        assert_eq!(
            slot.as_ref().unwrap().state(),
            PipelineState::Stopped,
            "автостарта при ретрае сборки нет — ждём Start"
        );
        drop_runner(&mut slot);
    }

    /// Start при несобранном пайплайне (первичная сборка упала / Failed во
    /// время Stop) вооружает сборку, которая запускается сама —
    /// want_playing уже true (мёртвой ветки «ждём рестарт» нет).
    #[test]
    fn start_with_no_runner_builds_and_plays() {
        let mut gate = PlayGate::default();
        let mut policy = RestartPolicy::new(RESTART_MAX_FAST);
        let mut slot: Option<Runner> = None;

        gate.on_start();
        gate.arm(&mut policy); // ветка Start без runner в gst_domain
        let kind = gate.take_kind();
        assert_eq!(kind, RestartKind::BuildAndStart);
        run_restart(&fakesink_runner, &mut slot, kind).unwrap();
        wait_state(slot.as_ref().unwrap(), PipelineState::Playing);
        drop_runner(&mut slot);
    }

    /// Тестовый Runner без ALSA: зеркалит выбор транспорта
    /// Runner::new_tx (всегда tee: пустой набор — веток нет, тишина;
    /// иначе queue→udpsink на каждый эндпоинт), но вместо alsasrc —
    /// audiotestsrc, чтобы ветку можно было довести до Playing.
    fn transport_runner(t: &Transport) -> Runner {
        let pipe = gstreamer::Pipeline::new();
        let src = gstreamer::ElementFactory::make("audiotestsrc")
            .build()
            .unwrap();
        let tee = gstreamer::ElementFactory::make("tee").build().unwrap();
        pipe.add_many([&src, &tee]).unwrap();
        gstreamer::Element::link_many([&src, &tee]).unwrap();
        for ep in t.zones.iter().flat_map(|z| &z.endpoints) {
            let queue = gstreamer::ElementFactory::make("queue").build().unwrap();
            let sink = gstreamer::ElementFactory::make("udpsink")
                .property("host", &ep.ip)
                .property("port", ep.port as i32)
                .property("qos-dscp", t.dscp as i32)
                .build()
                .unwrap();
            pipe.add_many([&queue, &sink]).unwrap();
            tee.link(&queue).unwrap();
            queue.link(&sink).unwrap();
        }
        Runner::from_pipeline_for_test(pipe)
    }

    fn udpsink_hosts(r: &Runner) -> Vec<String> {
        let children = r.pipeline().children();
        let mut hosts: Vec<String> = children
            .iter()
            .filter(|e| e.factory().unwrap().name() == "udpsink")
            .map(|s| s.property::<String>("host"))
            .collect();
        hosts.sort();
        hosts
    }

    /// SetEndpoints пересобирает только tx-половину: у rx-половины свои
    /// runner/gate/policy — ни остановки, ни вооружения пересборки.
    #[test]
    fn set_endpoints_touches_only_tx_half() {
        gstreamer::init().unwrap();
        let transport = RefCell::new(Transport::default());
        let mut tx_half = RoleHalf::new();
        let mut rx_half = RoleHalf::new();

        tx_half.gate.on_start();
        run_restart(
            &fakesink_runner,
            &mut tx_half.runner,
            RestartKind::BuildAndStart,
        )
        .unwrap();
        rx_half.gate.on_start();
        run_restart(
            &fakesink_runner,
            &mut rx_half.runner,
            RestartKind::BuildAndStart,
        )
        .unwrap();
        wait_state(rx_half.runner.as_ref().unwrap(), PipelineState::Playing);

        let out = handle_set_endpoints(
            &transport,
            vec![ZoneEndpoints {
                zone_id: "зал".into(),
                endpoints: vec![Endpoint {
                    ip: "192.0.2.36".into(),
                    port: 5004,
                }],
            }],
            40,
            &mut tx_half,
        );
        assert_eq!(out, SetEndpointsOutcome::Changed);
        assert!(tx_half.gate.due(), "tx пересобирается");
        assert!(!rx_half.gate.due(), "rx не вооружает пересборку");
        assert!(rx_half.runner.is_some(), "rx-runner на месте");
        wait_state(rx_half.runner.as_ref().unwrap(), PipelineState::Playing);

        drop_runner(&mut tx_half.runner);
        drop_runner(&mut rx_half.runner);
    }

    /// Stop от контроллера действует на обе половины разом (v1): want_playing
    /// снят, пайплайны остановлены, запланированные рестарты отменены.
    #[test]
    fn stop_stops_both_halves() {
        gstreamer::init().unwrap();
        let mut tx_half = RoleHalf::new();
        let mut rx_half = RoleHalf::new();
        for h in [&mut tx_half, &mut rx_half] {
            h.gate.on_start();
            run_restart(&fakesink_runner, &mut h.runner, RestartKind::BuildAndStart).unwrap();
            wait_state(h.runner.as_ref().unwrap(), PipelineState::Playing);
        }
        for h in [&mut tx_half, &mut rx_half] {
            stop_half(h);
        }
        for h in [&tx_half, &rx_half] {
            assert!(!h.gate.want_playing);
            assert!(!h.gate.due(), "Stop отменяет запланированный рестарт");
            assert_eq!(h.runner.as_ref().unwrap().state(), PipelineState::Stopped);
        }
        drop_runner(&mut tx_half.runner);
        drop_runner(&mut rx_half.runner);
    }

    /// tx: SetEndpoints меняет пайплайн только при реальном изменении набора
    /// или dscp. Пересборка — играющая (want_playing сохранён), пустой набор
    /// — тишина: tee без веток, udpsink нет.
    #[test]
    fn set_endpoints_rebuilds_only_on_real_change() {
        gstreamer::init().unwrap();
        let transport = RefCell::new(Transport::default());
        let builds = std::cell::Cell::new(0usize);
        let mut half = RoleHalf::new();

        let make_runner = || -> Result<Runner> {
            builds.set(builds.get() + 1);
            Ok(transport_runner(&transport.borrow()))
        };

        half.gate.on_start();
        run_restart(&make_runner, &mut half.runner, RestartKind::BuildAndStart).unwrap();
        wait_state(half.runner.as_ref().unwrap(), PipelineState::Playing);
        assert_eq!(builds.get(), 1);

        let eps = |ips: &[&str]| {
            vec![ZoneEndpoints {
                zone_id: "зал".into(),
                endpoints: ips
                    .iter()
                    .map(|ip| Endpoint {
                        ip: (*ip).into(),
                        port: 5004,
                    })
                    .collect(),
            }]
        };
        let eps1 = eps(&["192.0.2.36", "192.0.2.99"]);

        handle_set_endpoints(&transport, eps1.clone(), 24, &mut half);
        assert!(half.gate.due(), "изменение транспорта вооружает пересборку");
        let kind = half.gate.take_kind();
        assert_eq!(kind, RestartKind::BuildAndStart, "want_playing сохранён");
        run_restart(&make_runner, &mut half.runner, kind).unwrap();
        wait_state(half.runner.as_ref().unwrap(), PipelineState::Playing);
        assert_eq!(builds.get(), 2);
        let mut want: Vec<String> = eps1[0].endpoints.iter().map(|e| e.ip.clone()).collect();
        want.sort();
        assert_eq!(udpsink_hosts(half.runner.as_ref().unwrap()), want);

        // повторный идентичный набор — дедупликация, пересборки нет
        handle_set_endpoints(&transport, eps1.clone(), 24, &mut half);
        assert_eq!(builds.get(), 2, "идентичный набор не пересобирает");
        assert!(!half.gate.due());
        wait_state(half.runner.as_ref().unwrap(), PipelineState::Playing);

        // изменился только dscp — пересборка
        handle_set_endpoints(&transport, eps1.clone(), 40, &mut half);
        assert!(half.gate.due());
        run_restart(&make_runner, &mut half.runner, half.gate.take_kind()).unwrap();
        assert_eq!(builds.get(), 3);

        // пустой набор → тишина: tee без веток, udpsink нет
        handle_set_endpoints(&transport, vec![], 40, &mut half);
        run_restart(&make_runner, &mut half.runner, half.gate.take_kind()).unwrap();
        assert_eq!(builds.get(), 4);
        assert!(udpsink_hosts(half.runner.as_ref().unwrap()).is_empty());

        drop_runner(&mut half.runner);
    }

    /// Пустой набор микрофона dscp запоминает, но tx не пересобирает:
    /// udpsink микрофона нет. Повтор той же метки — no-op. Колонка микрофона
    /// по-прежнему вооружает пересборку.
    #[test]
    fn set_endpoints_empty_set_remembers_dscp_without_mic_rebuild() {
        gstreamer::init().unwrap();
        let transport = RefCell::new(Transport::default());
        let builds = std::cell::Cell::new(0usize);
        let mut half = RoleHalf::new();

        let make_runner = || -> Result<Runner> {
            builds.set(builds.get() + 1);
            Ok(transport_runner(&transport.borrow()))
        };

        half.gate.on_start();
        run_restart(&make_runner, &mut half.runner, RestartKind::BuildAndStart).unwrap();
        wait_state(half.runner.as_ref().unwrap(), PipelineState::Playing);
        assert_eq!(builds.get(), 1);

        let out = handle_set_endpoints(&transport, vec![], 40, &mut half);
        assert_eq!(out, SetEndpointsOutcome::FeedDscp);
        assert_eq!(transport.borrow().dscp, 40);
        assert!(
            !half.gate.due(),
            "dscp при пустом наборе не вооружает пересборку микрофона"
        );
        assert!(half.runner.is_some());
        assert_eq!(builds.get(), 1);

        let out = handle_set_endpoints(&transport, vec![], 40, &mut half);
        assert_eq!(out, SetEndpointsOutcome::Unchanged);
        let out = handle_set_endpoints(&transport, vec![], 24, &mut half);
        assert_eq!(out, SetEndpointsOutcome::FeedDscp);
        assert_eq!(transport.borrow().dscp, 24);
        assert!(!half.gate.due());
        assert_eq!(builds.get(), 1, "пересборок микрофона так и не было");
        wait_state(half.runner.as_ref().unwrap(), PipelineState::Playing);

        let out = handle_set_endpoints(
            &transport,
            vec![ZoneEndpoints {
                zone_id: "зал".into(),
                endpoints: vec![Endpoint {
                    ip: "192.0.2.36".into(),
                    port: 5004,
                }],
            }],
            40,
            &mut half,
        );
        assert_eq!(out, SetEndpointsOutcome::Changed);
        assert_eq!(transport.borrow().dscp, 40);
        assert!(half.gate.due(), "появился эндпоинт — пересборка вооружена");

        drop_runner(&mut half.runner);
    }

    /// Вид без колонок микрофона получает dscp из SetEndpoints на свой udpsink.
    /// Повтор той же метки хвост не трогает. Колонка микрофона роняет runner.
    #[test]
    fn empty_endpoints_rebuild_feed_tails_with_stored_dscp() {
        gstreamer::init().unwrap();
        let cfg = crate::config::PipelineCfg::default_tx();
        let pipe = crate::pipeline::build_tx_unicast_pw(
            &cfg,
            &[],
            0,
            Some("mic"),
            &mut crate::pipeline::LoopbackUdp,
        )
        .unwrap();
        let feeds = vec![zproto::FeedSend {
            zone_id: "hall".into(),
            kind: zproto::FeedKind::Spotify,
            monitor: "zvucast-spotify-hall-monitor".into(),
            endpoints: vec![Endpoint {
                ip: "192.0.2.10".into(),
                port: 5010,
            }],
        }];
        let mut runner = Runner::from_pipeline_for_test(pipe);
        runner
            .reconcile_feeds(&feeds, 0, &mut crate::pipeline::LoopbackUdp)
            .unwrap();
        assert_eq!(feed_udpsink_dscp(runner.pipeline()), 0);

        let transport = RefCell::new(Transport::default());
        let wanted = RefCell::new(feeds.clone());
        let applied = RefCell::new(Vec::new());
        let failed = RefCell::new(false);
        let mut half = RoleHalf::new();
        half.gate.on_start();
        half.runner = Some(runner);

        let out = handle_set_endpoints(&transport, vec![], 40, &mut half);
        assert_eq!(out, SetEndpointsOutcome::FeedDscp);
        assert_eq!(transport.borrow().dscp, 40);
        assert!(!half.gate.due());
        assert_eq!(
            feed_udpsink_dscp(half.runner.as_ref().unwrap().pipeline()),
            0,
            "метка на хвосте меняется отдельным шагом, не сносом tx"
        );

        retarget_feed_dscp(
            &wanted,
            &applied,
            &failed,
            &mut half,
            transport.borrow().dscp,
            Some(&mut crate::pipeline::LoopbackUdp),
        );
        assert!(!*failed.borrow());
        assert_eq!(applied.borrow().as_slice(), feeds.as_slice());
        assert!(!half.gate.due(), "живой хвост не вооружает пересборку микрофона");
        assert_eq!(feed_udpsink_dscp(half.runner.as_ref().unwrap().pipeline()), 40);

        let out = handle_set_endpoints(&transport, vec![], 40, &mut half);
        assert_eq!(out, SetEndpointsOutcome::Unchanged);

        let out = handle_set_endpoints(
            &transport,
            vec![ZoneEndpoints {
                zone_id: "hall".into(),
                endpoints: vec![Endpoint {
                    ip: "192.0.2.36".into(),
                    port: 5004,
                }],
            }],
            40,
            &mut half,
        );
        assert_eq!(out, SetEndpointsOutcome::Changed, "колонка микрофона роняет tx");
        assert!(half.gate.due());
        assert!(half.runner.is_none());
    }

    fn feed_udpsink_dscp(pipe: &gstreamer::Pipeline) -> i32 {
        let sinks: Vec<_> = pipe
            .children()
            .into_iter()
            .filter(|e| e.factory().unwrap().name() == "udpsink")
            .filter(|e| e.name().starts_with("fsink-"))
            .collect();
        assert_eq!(sinks.len(), 1, "у хвоста вида один udpsink");
        sinks[0].property::<i32>("qos-dscp")
    }

    /// Тестовый Runner без ALSA: зеркалит чтение карты в make_rx — имя
    /// sink'а кодирует применённую карту, чтобы тест видел, что пересборка
    /// подхватила именно новую карту (как udpsink_hosts для транспорта).
    fn channel_map_runner(cm: &ChannelMap) -> Runner {
        let sink_name = format!("sink-{:?}-{:?}", cm.out_l, cm.out_r);
        let pipe = gstreamer::Pipeline::new();
        let src = gstreamer::ElementFactory::make("audiotestsrc")
            .build()
            .unwrap();
        let sink = gstreamer::ElementFactory::make("fakesink")
            .name(sink_name.as_str())
            .build()
            .unwrap();
        pipe.add_many([&src, &sink]).unwrap();
        gstreamer::Element::link_many([&src, &sink]).unwrap();
        Runner::from_pipeline_for_test(pipe)
    }

    fn fakesink_name(r: &Runner) -> String {
        r.pipeline()
            .children()
            .iter()
            .find(|e| e.factory().unwrap().name() == "fakesink")
            .unwrap()
            .name()
            .to_string()
    }

    /// SetChannelMap с изменённой картой пересобирает rx-половину по паттерну
    /// SetEndpoints: runner дропается, пересборка вооружена; want_playing
    /// сохранён → BuildAndStart; пайплайн собирается уже с новой картой.
    #[test]
    fn set_channel_map_rebuilds_rx() {
        gstreamer::init().unwrap();
        let chan_map = RefCell::new(ChannelMap::default());
        let branch_maps = RefCell::new(Vec::new());
        let builds = std::cell::Cell::new(0usize);
        let mut half = RoleHalf::new();

        let make_runner = || -> Result<Runner> {
            builds.set(builds.get() + 1);
            Ok(channel_map_runner(&chan_map.borrow()))
        };

        half.gate.on_start();
        run_restart(&make_runner, &mut half.runner, RestartKind::BuildAndStart).unwrap();
        wait_state(half.runner.as_ref().unwrap(), PipelineState::Playing);
        assert_eq!(builds.get(), 1);

        // карта «только L» отличается от дефолта {L, R} → пересборка
        let map_l = ChannelMap {
            out_l: Some(ChanSel::L),
            out_r: None,
        };
        let out = handle_set_channel_map(&chan_map, &branch_maps, map_l, Vec::new(), &mut half);
        assert_eq!(out, SetChannelMapOutcome::Changed);
        assert!(
            half.runner.is_none(),
            "runner дропнут — пересборка по гейту"
        );
        assert!(half.gate.due(), "изменение карты вооружает пересборку");
        let kind = half.gate.take_kind();
        assert_eq!(kind, RestartKind::BuildAndStart, "want_playing сохранён");
        run_restart(&make_runner, &mut half.runner, kind).unwrap();
        wait_state(half.runner.as_ref().unwrap(), PipelineState::Playing);
        assert_eq!(builds.get(), 2);
        assert_eq!(
            fakesink_name(half.runner.as_ref().unwrap()),
            "sink-Some(L)-None",
            "пересборка подхватила новую карту"
        );

        drop_runner(&mut half.runner);
    }

    /// Тот же набор портов и другой запас: latency на jb{port}, runner жив.
    #[test]
    fn same_ports_new_jb_ms_keeps_the_runner() {
        gstreamer::init().unwrap();
        let mut cfg = crate::config::PipelineCfg::default_rx();
        cfg.port = 17670;
        let pipe = crate::pipeline::build_rx_ports(
            &cfg,
            "null",
            &ChannelMap::default(),
            &[cfg.port],
            &[],
            &mut crate::pipeline::LoopbackUdp,
        )
        .unwrap();
        let mut half = RoleHalf::new();
        half.runner = Some(Runner::from_pipeline_for_test(pipe));
        let mix = RefCell::new(MixPorts { ports: vec![cfg.port], jb_ms: 2 });
        let branch_maps = RefCell::new(Vec::new());
        let out = handle_set_mix(&mix, &branch_maps, vec![cfg.port], &mut half, 40, None);
        assert_eq!(out, SetMixOutcome::Reconciled);
        assert!(half.runner.is_some(), "смена только запаса не роняет runner");
        assert!(!half.gate.due(), "пересборка не вооружается");
        let jb = half
            .runner
            .as_ref()
            .unwrap()
            .pipeline()
            .by_name(&format!("jb{}", cfg.port))
            .unwrap();
        assert_eq!(jb.property::<u32>("latency"), 40);
        assert_eq!(mix.borrow().jb_ms, 40);
        let again = handle_set_mix(&mix, &branch_maps, vec![cfg.port], &mut half, 40, None);
        assert_eq!(again, SetMixOutcome::Unchanged);
        drop_runner(&mut half.runner);
    }

    /// Та же карта — дедуп, как в handle_set_endpoints: runner не трогается,
    /// пересборка не вооружается. Отличная от применённой карта пересобирает.
    #[test]
    fn same_channel_map_is_noop() {
        gstreamer::init().unwrap();
        let chan_map = RefCell::new(ChannelMap::default());
        let branch_maps = RefCell::new(Vec::new());
        let builds = std::cell::Cell::new(0usize);
        let mut half = RoleHalf::new();

        let make_runner = || -> Result<Runner> {
            builds.set(builds.get() + 1);
            Ok(channel_map_runner(&chan_map.borrow()))
        };

        half.gate.on_start();
        run_restart(&make_runner, &mut half.runner, RestartKind::BuildAndStart).unwrap();
        wait_state(half.runner.as_ref().unwrap(), PipelineState::Playing);
        assert_eq!(builds.get(), 1);

        // дефолтная карта == применённой → no-op
        let out = handle_set_channel_map(
            &chan_map,
            &branch_maps,
            ChannelMap::default(),
            Vec::new(),
            &mut half,
        );
        assert_eq!(out, SetChannelMapOutcome::Unchanged);
        assert!(!half.gate.due(), "пересборка не вооружена");
        assert_eq!(builds.get(), 1, "пересборки не было");
        assert_eq!(
            half.runner.as_ref().unwrap().state(),
            PipelineState::Playing,
            "играющий runner не тронут"
        );

        // карта изменилась — пересборка вооружается (контраст с дедупом)
        let map_l = ChannelMap {
            out_l: Some(ChanSel::L),
            out_r: None,
        };
        let out = handle_set_channel_map(&chan_map, &branch_maps, map_l, Vec::new(), &mut half);
        assert_eq!(out, SetChannelMapOutcome::Changed);
        assert!(half.gate.due());

        drop_runner(&mut half.runner);
    }

    // --- Task 10: трансфер/claim мастера. ---

    #[test]
    fn become_master_writes_state_marker_and_enables_controller() {
        let dir = std::env::temp_dir().join(format!("zvbm-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        struct FakeCtl(std::sync::Mutex<bool>);
        impl MasterCtl for FakeCtl {
            fn enable_controller(&self) -> anyhow::Result<()> {
                *self.0.lock().unwrap() = true;
                Ok(())
            }
            fn disable_controller(&self) -> anyhow::Result<()> {
                *self.0.lock().unwrap() = false;
                Ok(())
            }
        }
        let ctl = FakeCtl(false.into());
        let state = dir.join("state.json");
        become_master_to(&state, "{\"version\":1}", &ctl).unwrap();
        assert!(std::fs::read_to_string(&state).unwrap().contains("version"));
        assert!(*ctl.0.lock().unwrap());
        // маркер преемника — контроллер при старте пропустит discovery-проверку
        assert!(
            successor_marker_path(&state).is_file(),
            "маркер преемника записан"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Откал трансфера (502 на старом мастере): маркер снят, контроллер
    /// выключен — иначе при поздней смерти старого мастера узел стартанул бы
    /// сам, некоординированно, со stale-state.
    #[test]
    fn disable_master_removes_marker_and_disables_controller() {
        let dir = std::env::temp_dir().join(format!("zvbm-off-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        struct FakeCtl(std::sync::Mutex<bool>);
        impl MasterCtl for FakeCtl {
            fn enable_controller(&self) -> anyhow::Result<()> {
                *self.0.lock().unwrap() = true;
                Ok(())
            }
            fn disable_controller(&self) -> anyhow::Result<()> {
                *self.0.lock().unwrap() = false;
                Ok(())
            }
        }
        let ctl = FakeCtl(true.into());
        let state = dir.join("state.json");
        std::fs::write(successor_marker_path(&state), b"").unwrap();
        disable_master_to(&state, &ctl).unwrap();
        assert!(!successor_marker_path(&state).exists(), "маркер снят");
        assert!(!*ctl.0.lock().unwrap(), "disable_controller вызван");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Минимальный HTTP/1.1-клиент для stub-тестов: `Connection: close` —
    /// сервер закрывает соединение после ответа, read_to_end завершается.
    async fn http(port: u16, method: &str, path: &str) -> (u16, String) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let req = format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
        );
        s.write_all(req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        s.read_to_end(&mut buf).await.unwrap();
        let text = String::from_utf8(buf).unwrap();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        let status: u16 = head
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        (status, body.to_string())
    }

    /// Stub-impl MasterCtl: фиксирует факт enable_controller в разделяемом флаге.
    #[derive(Clone)]
    struct StubCtl {
        enabled: Arc<std::sync::Mutex<bool>>,
    }
    impl MasterCtl for StubCtl {
        fn enable_controller(&self) -> anyhow::Result<()> {
            *self.enabled.lock().unwrap() = true;
            Ok(())
        }
        fn disable_controller(&self) -> anyhow::Result<()> {
            *self.enabled.lock().unwrap() = false;
            Ok(())
        }
    }

    async fn serve_stub(
        state_path: &std::path::Path,
        flag: Arc<AtomicBool>,
        ctl: Arc<dyn MasterCtl>,
        discovery_dest: String,
        uplink: watch::Receiver<Option<crate::uplink::ActiveLink>>,
    ) -> u16 {
        let app = stub_app(state_path, flag, ctl, discovery_dest, uplink);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        port
    }

    /// Предпроверка claim (review, Important #1): отвечающий мастер (fake
    /// responder) → Some(addr) — claim следует отклонить; тишина → None.
    #[tokio::test]
    async fn claim_precheck_detects_live_master() {
        let bind = "127.0.0.1:15105";
        let task = tokio::spawn(crate::discovery::responder(bind));
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (_uplink_tx, uplink) = watch::channel(Some(crate::uplink::ActiveLink {
            name: "lo".into(),
            ipv4: std::net::Ipv4Addr::LOCALHOST,
            wireless: false,
        }));
        let got = claim_precheck(bind, Duration::from_secs(1), &uplink)
            .await
            .unwrap();
        assert_eq!(got.as_deref(), Some("ws://127.0.0.1:8080/ws"));
        task.abort();

        // тишина (мертвый порт) → None
        let got = claim_precheck("127.0.0.1:15199", Duration::from_millis(150), &uplink)
            .await
            .unwrap();
        assert!(got.is_none());
    }

    /// Stub-сервер агента: страница «мастер не найден», статус (ws_connected)
    /// и claim — при живом мастере нет, claim пишет default-state и включает ctl.
    #[tokio::test]
    async fn stub_page_status_and_claim() {
        let dir = std::env::temp_dir().join(format!("zvstub-a-{}", std::process::id()));
        std::fs::create_dir_all(&dir).ok();
        let path = dir.join("state.json");
        std::fs::remove_file(&path).ok();
        let flag = Arc::new(AtomicBool::new(false));
        let enabled = Arc::new(std::sync::Mutex::new(false));
        // discovery молчит (мертвый порт) — claim должен пройти
        let port = serve_stub(
            &path,
            flag,
            Arc::new(StubCtl {
                enabled: enabled.clone(),
            }),
            "127.0.0.1:15199".to_string(),
            watch::channel(Some(crate::uplink::ActiveLink {
                name: "lo".into(),
                ipv4: std::net::Ipv4Addr::LOCALHOST,
                wireless: false,
            }))
            .1,
        )
        .await;

        // GET / — страница «мастер не найден»
        let (status, body) = http(port, "GET", "/").await;
        assert_eq!(status, 200);
        assert!(body.contains("Master not found"), "страница: {body}");

        // GET /api/master/status → ws_connected=false
        let (status, body) = http(port, "GET", "/api/master/status").await;
        assert_eq!(status, 200);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["ws_connected"], false);

        // claim → 200: default-state записан, контроллер «включен»
        let (status, _) = http(port, "POST", "/api/master/claim").await;
        assert_eq!(status, 200);
        let on_disk = std::fs::read_to_string(&path).unwrap();
        assert!(
            on_disk.contains("\"version\""),
            "state после claim: {on_disk}"
        );
        assert!(*enabled.lock().unwrap(), "enable_controller вызван");

        std::fs::remove_dir_all(&dir).ok();
    }

    /// Мастер жив (WS к нему подключён) — claim отклонён: 409, state не
    /// тронут, контроллер не включён.
    #[tokio::test]
    async fn stub_claim_conflicts_when_master_alive() {
        let dir = std::env::temp_dir().join(format!("zvstub-b-{}", std::process::id()));
        std::fs::create_dir_all(&dir).ok();
        let path = dir.join("state.json");
        std::fs::remove_file(&path).ok();
        let flag = Arc::new(AtomicBool::new(true)); // WS к мастеру жив
        let enabled = Arc::new(std::sync::Mutex::new(false));
        let port = serve_stub(
            &path,
            flag,
            Arc::new(StubCtl {
                enabled: enabled.clone(),
            }),
            "127.0.0.1:15199".to_string(),
            watch::channel(None).1,
        )
        .await;

        let (status, body) = http(port, "POST", "/api/master/claim").await;
        assert_eq!(status, 409);
        assert!(body.contains("мастер"), "текст 409: {body}");
        assert!(!path.exists(), "state не записан");
        assert!(!*enabled.lock().unwrap(), "enable_controller не вызван");

        std::fs::remove_dir_all(&dir).ok();
    }

    /// Split-brain окно (review, Important #1): ws_connected=false (например
    /// backoff-сон до 30 с), но мастер в сети жив — discovery-ответ есть.
    /// Claim обязан быть отклонён: 409, state не тронут, ctl не включён.
    #[tokio::test]
    async fn stub_claim_rejected_when_discovery_finds_master() {
        let dir = std::env::temp_dir().join(format!("zvstub-c-{}", std::process::id()));
        std::fs::create_dir_all(&dir).ok();
        let path = dir.join("state.json");
        std::fs::remove_file(&path).ok();
        // fake-мастер: discovery responder отвечает на предпроверку
        let responder = tokio::spawn(crate::discovery::responder("127.0.0.1:15106"));
        tokio::time::sleep(Duration::from_millis(50)).await;
        let flag = Arc::new(AtomicBool::new(false));
        let enabled = Arc::new(std::sync::Mutex::new(false));
        let port = serve_stub(
            &path,
            flag,
            Arc::new(StubCtl {
                enabled: enabled.clone(),
            }),
            "127.0.0.1:15106".to_string(),
            watch::channel(Some(crate::uplink::ActiveLink {
                name: "lo".into(),
                ipv4: std::net::Ipv4Addr::LOCALHOST,
                wireless: false,
            }))
            .1,
        )
        .await;

        let (status, body) = http(port, "POST", "/api/master/claim").await;
        assert_eq!(status, 409);
        assert!(body.contains("мастер жив"), "текст 409: {body}");
        assert!(!path.exists(), "state не записан");
        assert!(!*enabled.lock().unwrap(), "enable_controller не вызван");

        responder.abort();
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn capture_target_change_drops_the_runner_once() {
        gstreamer::init().unwrap();
        let target = RefCell::new(None);
        let mut half = RoleHalf::new();
        half.runner = Some(Runner::from_pipeline_for_test(gstreamer::Pipeline::new()));
        assert_eq!(
            handle_set_capture_target(&target, None, &mut half),
            SetCaptureTargetOutcome::Unchanged
        );
        assert!(half.runner.is_some());
        assert_eq!(
            handle_set_capture_target(&target, Some("zvucast".into()), &mut half),
            SetCaptureTargetOutcome::Changed
        );
        assert!(half.runner.is_none());
        assert_eq!(target.borrow().as_deref(), Some("zvucast"));
    }

    #[test]
    fn playback_target_change_drops_the_runner_once() {
        gstreamer::init().unwrap();
        let target = RefCell::new(Vec::new());
        let mut half = RoleHalf::new();
        half.runner = Some(Runner::from_pipeline_for_test(gstreamer::Pipeline::new()));
        assert_eq!(
            handle_set_playback_target(&target, vec![], &mut half),
            SetCaptureTargetOutcome::Unchanged
        );
        assert!(half.runner.is_some());
        assert_eq!(
            handle_set_playback_target(&target, vec!["zvucast".into()], &mut half),
            SetCaptureTargetOutcome::Unchanged,
            "виртуальный sink целью не считается"
        );
        assert!(half.runner.is_some());
        assert!(target.borrow().is_empty());

        assert_eq!(
            handle_set_playback_target(
                &target,
                vec!["alsa_output.pci.analog-stereo".into()],
                &mut half,
            ),
            SetCaptureTargetOutcome::Changed
        );
        assert!(half.runner.is_none());
        assert_eq!(
            target.borrow().as_slice(),
            ["alsa_output.pci.analog-stereo".to_string()]
        );

        half.runner = Some(Runner::from_pipeline_for_test(gstreamer::Pipeline::new()));
        assert_eq!(
            handle_set_playback_target(
                &target,
                vec!["alsa_output.pci.analog-stereo".into()],
                &mut half,
            ),
            SetCaptureTargetOutcome::Unchanged
        );
        assert!(half.runner.is_some());

        assert_eq!(
            handle_set_playback_target(&target, vec!["zvucast-hall".into()], &mut half),
            SetCaptureTargetOutcome::Changed
        );
        assert!(half.runner.is_none());
        assert!(target.borrow().is_empty());
    }
}
