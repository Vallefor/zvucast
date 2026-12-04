use std::cell::RefCell;
use std::collections::BTreeSet;
use std::sync::mpsc as std_mpsc;
use std::time::{Duration, Instant};

use anyhow::Result;
use tokio::sync::{mpsc, watch};
use zproto::{
    AgentMsg, BranchChannelMap, CaptureChan, ChannelMap, CtlMsg, EventKind, PipelineState, Role,
    Telemetry, VirtualZone, ZoneEndpoints,
};

use crate::config::AgentConfig;
use crate::supervisor::{RestartPolicy, Runner, SupEvent};

use super::{rx_telemetry, tx_telemetry, RESTART_MAX_FAST, TELEM_PERIOD, TICK};

pub(super) struct GstDomainParams {
    pub(super) cfg: AgentConfig,
    pub(super) roles: Vec<Role>,
    pub(super) telem_tx: watch::Sender<Telemetry>,
    pub(super) ptp_offset: watch::Receiver<i64>,
    pub(super) cmd_rx: std_mpsc::Receiver<CtlMsg>,
    pub(super) events: mpsc::Sender<AgentMsg>,
    pub(super) hardware_inputs: Vec<CaptureChan>,
    pub(super) uplink: watch::Receiver<Option<crate::uplink::ActiveLink>>,
}

/// Гейт «старт только по Start» в gst-домене (фикс ревью).
///
/// `want_playing` ставится только явным Start и снимается Stop'ом. Все
/// рестарт-пути (ретрай первичной сборки, рестарт после Failed) приводят к
/// играющему пайплайну ТОЛЬКО при want_playing:
/// - Failed вооружает рестарт только при want_playing — иначе Error на шине
///   после Stop сам возвращал бы пайплайн в Playing вопреки команде юзера;
/// - ретрай первичной сборки при want_playing == false собирает пайплайн
///   без запуска — автостарта нет даже косвенного.
#[derive(Default)]
pub(super) struct PlayGate {
    pub(super) want_playing: bool,
    pub(super) restart_at: Option<Instant>,
}

/// Чем выполнить назревший рестарт.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RestartKind {
    /// Пайплайн собран, но не играет — ждёт явного Start.
    BuildOnly,
    /// Собрать и сразу запустить.
    BuildAndStart,
}

impl PlayGate {
    pub(super) fn on_start(&mut self) {
        self.want_playing = true;
    }

    pub(super) fn on_stop(&mut self) {
        self.want_playing = false;
        // Stop отменяет и запланированный рестарт: без этого пайплайн
        // «сам возвращается» после Failed, несмотря на команду юзера.
        self.restart_at = None;
    }

    /// Failed вооружает рестарт только если юзер ждёт Playing.
    pub(super) fn on_failed(&mut self, policy: &mut RestartPolicy) {
        if self.want_playing {
            self.arm(policy);
        }
    }

    /// Запланировать (пере)сборку по политике бэкоффа.
    pub(super) fn arm(&mut self, policy: &mut RestartPolicy) {
        self.restart_at = Some(Instant::now() + policy.next_delay());
    }

    pub(super) fn due(&self) -> bool {
        self.restart_at.is_some_and(|at| Instant::now() >= at)
    }

    /// Снимает дедлайн и возвращает, как именно рестартовать.
    pub(super) fn take_kind(&mut self) -> RestartKind {
        self.restart_at = None;
        if self.want_playing {
            RestartKind::BuildAndStart
        } else {
            RestartKind::BuildOnly
        }
    }
}

/// Транспортное состояние tx в gst-домене: группы зон + dscp.
/// Пустые группы микрофона udpsink не шлют, поэтому смена dscp их не
/// пересобирает. Метка всё равно запоминается: хвосты видов метят RTP ею.
#[derive(Default)]
pub(super) struct Transport {
    pub(super) zones: Vec<ZoneEndpoints>,
    pub(super) dscp: u8,
}

fn zones_have_sinks(zones: &[ZoneEndpoints]) -> bool {
    zones.iter().any(|z| !z.endpoints.is_empty())
}

/// Результат обработки SetEndpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SetEndpointsOutcome {
    /// набор и dscp совпали с применёнными — пересборка не нужна.
    Unchanged,
    /// микрофонные группы или dscp при живых колонках — Runner остановлен.
    Changed,
    /// колонок микрофона нет, dscp запомнен. Живые хвосты видов пересобрать.
    FeedDscp,
}

/// Обработка CtlMsg::SetEndpoints — только tx-половина.
/// Пустой набор микрофона dscp запоминает и не роняет runner: хвосты видов
/// пересобирает вызывающий. Зона с колонками микрофона по-прежнему
/// пересобирает весь tx, если набор или dscp изменились.
pub(super) fn handle_set_endpoints(
    transport: &RefCell<Transport>,
    zones: Vec<ZoneEndpoints>,
    dscp: u8,
    half: &mut RoleHalf,
) -> SetEndpointsOutcome {
    let (zones_same, dscp_same, both_silent) = {
        let t = transport.borrow();
        (
            t.zones == zones,
            t.dscp == dscp,
            !zones_have_sinks(&t.zones) && !zones_have_sinks(&zones),
        )
    };
    if zones_same && dscp_same {
        return SetEndpointsOutcome::Unchanged;
    }
    if both_silent && zones_same {
        transport.borrow_mut().dscp = dscp;
        return SetEndpointsOutcome::FeedDscp;
    }
    {
        let mut t = transport.borrow_mut();
        t.zones = zones;
        t.dscp = dscp;
    }
    drop_runner(&mut half.runner);
    half.gate.arm(&mut half.policy);
    SetEndpointsOutcome::Changed
}

/// Смена dscp без колонок микрофона. Набор видов тот же, метка на udpsink новая.
/// Пустой набор и отсутствие runner ничего не собирают: метка уже в Transport.
pub(super) fn retarget_feed_dscp(
    wanted: &RefCell<Vec<zproto::FeedSend>>,
    applied: &RefCell<Vec<zproto::FeedSend>>,
    failed: &RefCell<bool>,
    half: &mut RoleHalf,
    dscp: u8,
    bind: Option<&mut dyn crate::pipeline::LocalUdp>,
) {
    let feeds = wanted.borrow().clone();
    if feeds.is_empty() || half.runner.is_none() {
        return;
    }
    let Some(bind) = bind else {
        return;
    };
    match half
        .runner
        .as_mut()
        .unwrap()
        .reconcile_feeds(&feeds, dscp, bind)
    {
        Ok(()) => {
            *applied.borrow_mut() = feeds;
            *failed.borrow_mut() = false;
            tracing::info!(dscp, "tx: dscp хвостов видов обновлён");
        }
        Err(e) => {
            tracing::warn!("tx: хвост вида не принял dscp, пересобираем: {e:#}");
            *failed.borrow_mut() = true;
            drop_runner(&mut half.runner);
            half.gate.arm(&mut half.policy);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SetCaptureTargetOutcome {
    Unchanged,
    Changed,
}

pub(super) fn handle_set_capture_target(
    current: &RefCell<Option<String>>,
    device_key: Option<String>,
    half: &mut RoleHalf,
) -> SetCaptureTargetOutcome {
    if current.borrow().as_deref() == device_key.as_deref() {
        return SetCaptureTargetOutcome::Unchanged;
    }
    *current.borrow_mut() = device_key;
    drop_runner(&mut half.runner);
    half.gate.arm(&mut half.policy);
    SetCaptureTargetOutcome::Changed
}

/// Виртуальные sink из вектора выкидываются до сравнения.
pub(super) fn playback_device_keys(device_keys: Vec<String>) -> Vec<String> {
    device_keys
        .into_iter()
        .filter(|key| !crate::inputs::is_virtual_sink_name(key))
        .collect()
}

pub(super) fn handle_set_playback_target(
    current: &RefCell<Vec<String>>,
    device_keys: Vec<String>,
    half: &mut RoleHalf,
) -> SetCaptureTargetOutcome {
    let next = playback_device_keys(device_keys);
    if *current.borrow() == next {
        return SetCaptureTargetOutcome::Unchanged;
    }
    *current.borrow_mut() = next;
    drop_runner(&mut half.runner);
    half.gate.arm(&mut half.policy);
    SetCaptureTargetOutcome::Changed
}

/// Чем открыть голову захвата. Строка ALSA — только alsasrc.
/// На PipeWire такая строка и пустая цель оставляют голову тишиной.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum TxOpen {
    Alsa(String),
    PipeWire(String),
    Silence,
    Missing,
}

/// Чем открыть выход. `PipeWire(None)` — запасной sink рабочего стола.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RxOpen {
    Alsa(String),
    PipeWire(Option<String>),
    Missing,
}

pub(super) fn tx_open(backend: crate::config::Backend, key: Option<&str>) -> TxOpen {
    match backend {
        crate::config::Backend::Alsa => match key {
            Some(key) if crate::pipeline::configured_pipewire_node(key).is_none() => {
                TxOpen::Alsa(key.to_string())
            }
            _ => TxOpen::Missing,
        },
        crate::config::Backend::PipeWire => {
            match key.and_then(crate::pipeline::configured_pipewire_node) {
                Some(node) => TxOpen::PipeWire(crate::pipeline::capture_node_name(node)),
                None => TxOpen::Silence,
            }
        }
    }
}

pub(super) fn rx_open(backend: crate::config::Backend, key: Option<&str>) -> RxOpen {
    let key = key.filter(|key| !crate::inputs::is_virtual_sink_name(key));
    match backend {
        crate::config::Backend::Alsa => match key {
            Some(key) if crate::pipeline::configured_pipewire_node(key).is_none() => {
                RxOpen::Alsa(key.to_string())
            }
            _ => RxOpen::Missing,
        },
        crate::config::Backend::PipeWire => RxOpen::PipeWire(
            key.and_then(crate::pipeline::configured_pipewire_node)
                .map(str::to_string),
        ),
    }
}

/// Результат обработки SetChannelMap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SetChannelMapOutcome {
    /// карта совпала с применённой — пересборка не нужна.
    Unchanged,
    /// карта изменена — Runner остановлен, пересборка вооружена.
    Changed,
}

/// Обработка CtlMsg::SetChannelMap — вызывается ТОЛЬКО для rx-половины
/// (узлы без неё фильтруются в gst_domain). Дедуп как в handle_set_endpoints:
/// та же карта → no-op; изменённая → Runner дропается, пересборка вооружается
/// по политике этой половины (BuildAndStart при want_playing — решает гейт
/// в цикле через take_kind).
pub(super) fn branch_pairs(branch_maps: &RefCell<Vec<BranchChannelMap>>) -> Vec<(u16, ChannelMap)> {
    branch_maps
        .borrow()
        .iter()
        .map(|b| (b.port, b.map))
        .collect()
}

pub(super) fn canon_branches(mut branches: Vec<BranchChannelMap>) -> Vec<BranchChannelMap> {
    branches.sort_by_key(|b| b.port);
    branches.dedup_by_key(|b| b.port);
    branches
}

pub(super) fn handle_set_channel_map(
    chan_map: &RefCell<ChannelMap>,
    branch_maps: &RefCell<Vec<BranchChannelMap>>,
    map: ChannelMap,
    branches: Vec<BranchChannelMap>,
    half: &mut RoleHalf,
) -> SetChannelMapOutcome {
    let branches = canon_branches(branches);
    if *chan_map.borrow() == map && *branch_maps.borrow() == branches {
        return SetChannelMapOutcome::Unchanged;
    }
    *chan_map.borrow_mut() = map;
    *branch_maps.borrow_mut() = branches;
    drop_runner(&mut half.runner);
    half.gate.arm(&mut half.policy);
    SetChannelMapOutcome::Changed
}

pub(super) struct MixPorts {
    pub(super) ports: Vec<u16>,
    pub(super) jb_ms: u32,
}

impl Default for MixPorts {
    fn default() -> Self {
        Self { ports: Vec::new(), jb_ms: 2 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SetMixOutcome {
    Unchanged,
    Reconciled,
    Rebuild,
}

fn canon_ports(mut ports: Vec<u16>) -> Vec<u16> {
    ports.sort();
    ports.dedup();
    ports
}

/// SetMix перешивает ветки приёмника, не роняя выход. Нет runner или
/// перешивка не удалась — как SetChannelMap: дроп и сборка заново.
/// Без активного линка порты только запоминаются: `udpsrc` не открываем.
pub(super) fn handle_set_mix(
    mix: &RefCell<MixPorts>,
    branch_maps: &RefCell<Vec<BranchChannelMap>>,
    ports: Vec<u16>,
    half: &mut RoleHalf,
    jb_ms: u32,
    link: Option<&crate::uplink::ActiveLink>,
) -> SetMixOutcome {
    let ports = canon_ports(ports);
    let (ports_same, jb_same) = {
        let cur = mix.borrow();
        (cur.ports == ports, cur.jb_ms == jb_ms)
    };
    if ports_same && jb_same {
        return SetMixOutcome::Unchanged;
    }
    {
        let mut cur = mix.borrow_mut();
        cur.ports = ports.clone();
        cur.jb_ms = jb_ms;
    }
    // Только запас: latency на стоящих jb{port}. Runner не роняем —
    // перешивка портов здесь не нужна и не должна уводить в Rebuild.
    if ports_same {
        if let Some(runner) = half.runner.as_ref() {
            runner.set_jitter_latency(&ports, jb_ms);
        }
        return SetMixOutcome::Reconciled;
    }
    if let Some(runner) = half.runner.as_ref() {
        let branches: Vec<(u16, ChannelMap)> = branch_maps
            .borrow()
            .iter()
            .map(|b| (b.port, b.map))
            .collect();
        let live: &[u16] = if link.is_some() { &ports } else { &[] };
        let owned = link.cloned();
        let mut bind = pipeline_bind(&owned);
        match runner.reconcile_mix(live, jb_ms, &branches, bind.as_mut()) {
            Ok(()) => return SetMixOutcome::Reconciled,
            Err(e) => tracing::warn!("SetMix: перешивка не удалась, пересобираем rx: {e:#}"),
        }
    }
    drop_runner(&mut half.runner);
    half.gate.arm(&mut half.policy);
    SetMixOutcome::Rebuild
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SetFeedsOutcome {
    Unchanged,
    Applied,
    Rebuild,
}

/// Живой `SetFeeds`. Успех записывает набор в `applied`. Срыв reconcile
/// оставляет `applied` прежним, кладёт желаемый список в `wanted` и,
/// как mute, снимает runner и вооружает гейт: `make_tx` соберёт микрофон
/// и хвосты заново. Пока `failed`, тот же вектор — не no-op.
pub(super) fn handle_set_feeds(
    wanted: &RefCell<Vec<zproto::FeedSend>>,
    applied: &RefCell<Vec<zproto::FeedSend>>,
    failed: &RefCell<bool>,
    next: Vec<zproto::FeedSend>,
    half: &mut RoleHalf,
    dscp: u8,
    bind: Option<&mut dyn crate::pipeline::LocalUdp>,
) -> SetFeedsOutcome {
    let retry = *failed.borrow();
    if !retry && applied.borrow().as_slice() == next.as_slice() {
        tracing::debug!("SetFeeds: набор не изменился");
        return SetFeedsOutcome::Unchanged;
    }
    let Some(bind) = bind else {
        *wanted.borrow_mut() = next.clone();
        *applied.borrow_mut() = next;
        *failed.borrow_mut() = false;
        tracing::info!("tx: хвосты видов запомнены, линка нет");
        return SetFeedsOutcome::Applied;
    };
    if half.runner.is_some() {
        let reconciled = half
            .runner
            .as_mut()
            .unwrap()
            .reconcile_feeds(&next, dscp, bind);
        match reconciled {
            Ok(()) => {
                *wanted.borrow_mut() = next.clone();
                *applied.borrow_mut() = next;
                *failed.borrow_mut() = false;
                tracing::info!("tx: хвосты видов обновлены, RTP микрофона на месте");
                SetFeedsOutcome::Applied
            }
            Err(e) => {
                tracing::warn!("tx: хвост вида не встал, пересобираем: {e:#}");
                *wanted.borrow_mut() = next;
                *failed.borrow_mut() = true;
                drop_runner(&mut half.runner);
                half.gate.arm(&mut half.policy);
                SetFeedsOutcome::Rebuild
            }
        }
    } else {
        *wanted.borrow_mut() = next;
        if retry {
            SetFeedsOutcome::Rebuild
        } else {
            *applied.borrow_mut() = wanted.borrow().clone();
            tracing::info!("tx: хвосты видов встанут при сборке");
            SetFeedsOutcome::Applied
        }
    }
}

/// `make_tx` собрал хвосты. Набор считается применённым.
pub(super) fn feeds_built(
    applied: &RefCell<Vec<zproto::FeedSend>>,
    failed: &RefCell<bool>,
    wanted: &[zproto::FeedSend],
) {
    *applied.borrow_mut() = wanted.to_vec();
    *failed.borrow_mut() = false;
}

/// Боевой биндер, когда линк опубликован. Без линка в сборку уходит пустой
/// набор: `tx`/`rx` не вызываются, `LoopbackUdp` только занимает аргумент.
fn pipeline_bind(link: &Option<crate::uplink::ActiveLink>) -> Box<dyn crate::pipeline::LocalUdp> {
    match link {
        Some(link) => Box::new(crate::pipeline::IfaceUdp {
            name: link.name.clone(),
            ipv4: link.ipv4,
        }),
        None => Box::new(crate::pipeline::LoopbackUdp),
    }
}

/// Sendspin и Soloist повторяют имя опубликованного интерфейса.
/// `None` гасит слоты Sendspin. Пустое имя и следующий `sync` гасят Soloist.
pub(super) fn follow_link(
    link: &Option<crate::uplink::ActiveLink>,
    players: &mut crate::sendspin::Players,
    sendspin_zones: &[VirtualZone],
    soloist: &mut crate::soloist::Receivers,
    soloist_key: &Option<String>,
    soloist_zones: &[VirtualZone],
) {
    let name = link.as_ref().map(|item| item.name.as_str());
    players.sync(sendspin_zones, name);
    soloist.set_iface(name.unwrap_or(""));
    soloist.sync(soloist_key.as_deref(), soloist_zones);
}

/// Одна роль-половина gst-домена: свой Runner, PlayGate и RestartPolicy —
/// падение/пересборка одной половины не трогает другую (спека §5).
pub(super) struct RoleHalf {
    pub(super) runner: Option<Runner>,
    pub(super) gate: PlayGate,
    pub(super) policy: RestartPolicy,
}

impl RoleHalf {
    pub(super) fn new() -> Self {
        Self {
            runner: None,
            gate: PlayGate::default(),
            policy: RestartPolicy::new(RESTART_MAX_FAST),
        }
    }
}

/// Start одной половины: want_playing → старт собранного пайплайна; если
/// пайплайна нет (первичная сборка упала / Failed во время Stop) — вооружаем
/// сборку по политике, want_playing уже true.
fn start_half(role: Role, h: &mut RoleHalf) {
    h.gate.on_start();
    match &h.runner {
        Some(r) if r.state() == PipelineState::Playing => {}
        Some(r) => {
            if let Err(e) = r.start() {
                tracing::warn!(?role, "start() не удался: {e:#}");
                drop_runner(&mut h.runner);
                h.gate.arm(&mut h.policy);
            }
        }
        None => {
            tracing::warn!(
                ?role,
                "Start без собранного пайплайна — собираем по политике"
            );
            h.gate.arm(&mut h.policy);
        }
    }
}

/// Stop одной половины: want_playing снят (рестарты отменены), пайплайн в Null.
pub(super) fn stop_half(h: &mut RoleHalf) {
    h.gate.on_stop();
    if let Some(r) = &h.runner {
        r.stop();
    }
}

/// Sup-событие одной половины: Failed → событие контроллеру + дроп Runner +
/// рестарт по гейту (вооружается только при want_playing); Underrun → событие.
pub(super) fn handle_sup_event(
    half: &mut RoleHalf,
    role: Role,
    ev: SupEvent,
    events: &mpsc::Sender<AgentMsg>,
) {
    match ev {
        SupEvent::Failed(detail) => {
            tracing::warn!(?role, "пайплайн упал: {detail}");
            emit(
                events,
                AgentMsg::Event {
                    kind: EventKind::PipelineError,
                    detail: format!("{role:?}: {detail}"),
                },
            );
            drop_runner(&mut half.runner);
            half.gate.on_failed(&mut half.policy);
        }
        SupEvent::Underrun => {
            tracing::warn!(?role, "underrun");
            emit(
                events,
                AgentMsg::Event {
                    kind: EventKind::Underrun,
                    detail: format!("{role:?}: underrun"),
                },
            );
        }
    }
}

/// gst-домен: poll-цикл (команды ← recv_timeout(TICK), sup-события try_recv,
/// телеметрия раз в TELEM_PERIOD). До двух половин: tx (alsasrc → сеть) и
/// rx (сеть → alsasink); у каждой свои Runner/PlayGate/RestartPolicy/sup-канал.
/// Все вызовы Runner — только отсюда.
pub(super) fn gst_domain(params: GstDomainParams) {
    let GstDomainParams {
        cfg,
        roles,
        telem_tx,
        ptp_offset,
        cmd_rx,
        events,
        hardware_inputs,
        mut uplink,
    } = params;
    if let Err(e) = gstreamer::init() {
        tracing::warn!("gstreamer::init: {e}");
    }
    // uptime_s в телеметрии — возраст gst-домена (= процесса агента);
    // по-ролевой uptime при двух пайплайнах не определён.
    let started = Instant::now();

    let mut tx_half = roles.contains(&Role::Tx).then(RoleHalf::new);
    let mut rx_half = roles.contains(&Role::Rx).then(RoleHalf::new);

    // Sup-каналы раздельные: Failed одной половины не перезапускает другую.
    let (sup_tx_tx, sup_rx_tx) = std_mpsc::channel::<SupEvent>();
    let (sup_tx_rx, sup_rx_rx) = std_mpsc::channel::<SupEvent>();

    // Транспортное состояние (unicast-эндпоинты + dscp) — только tx-половина.
    let transport = RefCell::new(Transport::default());
    let feeds_cell: RefCell<Vec<zproto::FeedSend>> = RefCell::new(Vec::new());
    // `applied` — последний успешный набор. `failed` — живой reconcile сорвался,
    // тот же SetFeeds не no-op, пока `make_tx` не соберёт хвосты.
    let feeds_applied: RefCell<Vec<zproto::FeedSend>> = RefCell::new(Vec::new());
    let feeds_failed: RefCell<bool> = RefCell::new(false);
    let capture_target: RefCell<Option<String>> = RefCell::new(None);
    let playback_target: RefCell<Vec<String>> = RefCell::new(Vec::new());
    let mut cables = crate::virtual_output::Cables::default();
    let mut soloist = crate::soloist::Receivers::default();
    let soloist_active = soloist.active_handle();
    let table: RefCell<crate::sendspin::ZoneTable> =
        RefCell::new(crate::sendspin::ZoneTable::new());
    // Рантайм забирает отправителя Note и получатель External. Вторая пара не нужна.
    let (external_tx, external_rx) = std_mpsc::sync_channel::<crate::sendspin::External>(32);
    let (notes_tx, notes_rx) = std_mpsc::channel::<crate::sendspin::Note>();
    let mut players = crate::sendspin::Players::new(notes_tx, external_rx);
    let mut sendspin_zones: Vec<VirtualZone> = Vec::new();
    let mut soloist_key: Option<String> = None;
    let mut soloist_zones: Vec<VirtualZone> = Vec::new();
    // Текущая публикация. Стартуем с того, что уже в канале: клон приёмника
    // помечает это значение просмотренным, has_changed ловит только следующее.
    let link_cell: RefCell<Option<crate::uplink::ActiveLink>> =
        RefCell::new(uplink.borrow_and_update().clone());
    follow_link(
        &link_cell.borrow(),
        &mut players,
        &sendspin_zones,
        &mut soloist,
        &soloist_key,
        &soloist_zones,
    );
    let mut next_links = Instant::now();
    // Применённая матрица зон (ChannelMap) — только rx-половина.
    // branches — карта на порт, когда у зоны несколько источников.
    let chan_map = RefCell::new(ChannelMap::default());
    let branch_maps: RefCell<Vec<BranchChannelMap>> = RefCell::new(Vec::new());
    // Порты источников, которые эта колонка складывает. Пусто — тишина.
    let mix_ports = RefCell::new(MixPorts::default());

    // Фабрики Runner'ов — через closure, чтобы рестарт-путь можно было
    // покрыть тестами без ALSA (подставляем fakesink-пайплайн).
    let make_tx = || -> Result<Runner> {
        let link = link_cell.borrow().clone();
        let r = {
            let t = transport.borrow();
            // Нет линка — пустой набор, как пустой SetEndpoints. Живые зоны в transport не стираем.
            let silent = link.is_none();
            match cfg.playback_backend {
                crate::config::Backend::Alsa => {
                    let key = capture_target.borrow().clone();
                    let TxOpen::Alsa(device) = tx_open(cfg.playback_backend, key.as_deref()) else {
                        anyhow::bail!("tx: цель захвата не задана");
                    };
                    let zones: &[ZoneEndpoints] = if silent { &[] } else { &t.zones };
                    let mut bind = pipeline_bind(&link);
                    let mut runner =
                        Runner::new_tx(&cfg.pipeline, &device, zones, t.dscp, bind.as_mut())?;
                    if !silent {
                        let wanted = feeds_cell.borrow().clone();
                        runner.reconcile_feeds(&wanted, t.dscp, bind.as_mut())?;
                        feeds_built(&feeds_applied, &feeds_failed, &wanted);
                    }
                    runner
                }
                // Тот же бэкенд, что у rx: PipeWire не отдаёт ALSA захвату от root.
                // Строка ALSA целью не открывается: голова остаётся тишиной.
                crate::config::Backend::PipeWire => {
                    crate::pw::socket_ready()?;
                    let key = capture_target.borrow().clone();
                    let target = match tx_open(cfg.playback_backend, key.as_deref()) {
                        TxOpen::PipeWire(node) => Some(node),
                        _ => None,
                    };
                    let mut bind = pipeline_bind(&link);
                    if silent {
                        Runner::new_tx_pw(
                            &cfg.pipeline,
                            &[],
                            t.dscp,
                            target.as_deref(),
                            bind.as_mut(),
                        )?
                    } else {
                        let mut runner = Runner::new_tx_pw(
                            &cfg.pipeline,
                            &t.zones,
                            t.dscp,
                            target.as_deref(),
                            bind.as_mut(),
                        )?;
                        let wanted = feeds_cell.borrow().clone();
                        runner.reconcile_feeds(&wanted, t.dscp, bind.as_mut())?;
                        feeds_built(&feeds_applied, &feeds_failed, &wanted);
                        runner
                    }
                }
            }
        };
        r.spawn_bus_watch(sup_tx_tx.clone());
        Ok(r)
    };
    let make_rx = || -> Result<Runner> {
        let link = link_cell.borrow().clone();
        let (stored, jb_ms) = {
            let mix = mix_ports.borrow();
            (mix.ports.clone(), mix.jb_ms)
        };
        // Запас зоны, не константа pipeline.jb_ms: пересборка после тишины
        // и после SetChannelMap собирает ветки с последним SetMix.
        let mut pipeline = cfg.pipeline.clone();
        pipeline.jb_ms = jb_ms;
        // Нет линка — без udpsrc. Порты в mix_ports остаются на следующий Some.
        let ports: &[u16] = if link.is_some() { &stored } else { &[] };
        let branches = branch_pairs(&branch_maps);
        let mut bind = pipeline_bind(&link);
        let r = match cfg.playback_backend {
            crate::config::Backend::Alsa => {
                // ALSA открывает одно устройство: первый ключ списка.
                let key = playback_target.borrow().first().cloned();
                let RxOpen::Alsa(device) = rx_open(cfg.playback_backend, key.as_deref()) else {
                    anyhow::bail!("rx: цель воспроизведения не задана");
                };
                Runner::new_rx(
                    &pipeline,
                    &device,
                    &chan_map.borrow(),
                    ports,
                    &branches,
                    bind.as_mut(),
                )?
            }
            crate::config::Backend::PipeWire => {
                crate::pw::socket_ready()?;
                let keys = playback_target.borrow().clone();
                let route = match crate::inputs::live_sink_nodes() {
                    Some(sinks) => {
                        let live: BTreeSet<String> =
                            sinks.into_iter().map(|sink| sink.node_name).collect();
                        crate::inputs::playback_route(&keys, Some(&live))
                    }
                    None => crate::inputs::playback_route(&keys, None),
                };
                Runner::new_rx_pw(
                    &pipeline,
                    &chan_map.borrow(),
                    route,
                    ports,
                    &branches,
                    bind.as_mut(),
                )?
            }
        };
        r.spawn_bus_watch(sup_tx_rx.clone());
        Ok(r)
    };

    // Первичная сборка каждой половины (без autostart — запуск по Start).
    // При ошибке — ретраи по политике этой половины, вторая живёт (спека §8).
    if let Some(h) = tx_half.as_mut() {
        if let Err(e) = build(&make_tx, &mut h.runner) {
            tracing::error!("tx: сборка пайплайна: {e:#}");
            h.gate.arm(&mut h.policy);
        }
    }
    if let Some(h) = rx_half.as_mut() {
        if let Err(e) = build(&make_rx, &mut h.runner) {
            tracing::error!("rx: сборка пайплайна: {e:#}");
            h.gate.arm(&mut h.policy);
        }
    }

    let mut next_telem = Instant::now();
    let (vol_tx, vol_rx) = std::sync::mpsc::channel::<crate::volume::VolumeSample>();
    let mut vol_pending = false;
    let mut vols = crate::volume::VolumeSample {
        capture: None,
        playback: None,
        devices: Vec::new(),
    };
    let mut next_vol = std::time::Instant::now();
    let mut amp = crate::amp::Amp::new();
    // None — контроллер ещё не сказал, есть ли музыка. Тогда выход
    // повторяет старое правило «приём играет», чтобы старый мастер
    // не оставлял колонку без усилителя.
    let mut amp_drive: Option<bool> = None;

    loop {
        // Sup-события дрейним ДО команд: Stop в командной фазе того же тика
        // обнуляет restart_at, иначе Failed, лежавший в sup_rx одновременно
        // со Stop, перевооружил бы рестарт уже после команды (гонка ≤ TICK).
        while let Ok(ev) = sup_rx_tx.try_recv() {
            if let Some(h) = tx_half.as_mut() {
                handle_sup_event(h, Role::Tx, ev, &events);
            }
        }
        while let Ok(ev) = sup_rx_rx.try_recv() {
            if let Some(h) = rx_half.as_mut() {
                handle_sup_event(h, Role::Rx, ev, &events);
            }
        }

        match cmd_rx.recv_timeout(TICK) {
            Ok(CtlMsg::Start) => {
                // v1: Start/Stop действуют на обе половины разом (спека §5).
                if let Some(h) = tx_half.as_mut() {
                    start_half(Role::Tx, h);
                }
                if let Some(h) = rx_half.as_mut() {
                    start_half(Role::Rx, h);
                }
            }
            Ok(CtlMsg::Stop) => {
                if let Some(h) = tx_half.as_mut() {
                    stop_half(h);
                }
                if let Some(h) = rx_half.as_mut() {
                    stop_half(h);
                }
            }
            Ok(CtlMsg::SetEndpoints { zones, dscp }) => match tx_half.as_mut() {
                None => tracing::debug!("SetEndpoints: у узла нет tx-половины — игнорируем"),
                Some(h) => {
                    let link = link_cell.borrow().clone();
                    match handle_set_endpoints(&transport, zones, dscp, h) {
                        SetEndpointsOutcome::Unchanged => tracing::debug!(
                            "SetEndpoints: транспорт не изменился — пересборка не нужна"
                        ),
                        SetEndpointsOutcome::Changed => {
                            tracing::info!(
                                "SetEndpoints: транспорт изменён — пересборка tx-пайплайна"
                            )
                        }
                        SetEndpointsOutcome::FeedDscp => {
                            let dscp = transport.borrow().dscp;
                            tracing::info!(dscp, "SetEndpoints: dscp хвостов видов");
                            if link.is_some() {
                                let mut bind = pipeline_bind(&link);
                                retarget_feed_dscp(
                                    &feeds_cell,
                                    &feeds_applied,
                                    &feeds_failed,
                                    h,
                                    dscp,
                                    Some(bind.as_mut()),
                                );
                            }
                        }
                    }
                }
            },
            Ok(CtlMsg::SetMix { ports, jb_ms }) => match rx_half.as_mut() {
                None => tracing::debug!("SetMix: у узла нет rx-половины — игнорируем"),
                Some(h) => {
                    let link = link_cell.borrow().clone();
                    match handle_set_mix(
                        &mix_ports,
                        &branch_maps,
                        ports,
                        h,
                        jb_ms,
                        link.as_ref(),
                    ) {
                        SetMixOutcome::Unchanged => {
                            tracing::debug!("SetMix: порты и запас не изменились")
                        }
                        SetMixOutcome::Reconciled => {
                            tracing::info!("SetMix: ветки перешиты, выход на месте")
                        }
                        SetMixOutcome::Rebuild => {
                            tracing::info!("SetMix: пересборка rx-пайплайна")
                        }
                    }
                }
            },
            Ok(CtlMsg::SetChannelMap { map, branches }) => match rx_half.as_mut() {
                None => tracing::debug!("SetChannelMap: у узла нет rx-половины — игнорируем"),
                Some(h) => {
                    match handle_set_channel_map(&chan_map, &branch_maps, map, branches, h) {
                        SetChannelMapOutcome::Unchanged => tracing::debug!(
                            "SetChannelMap: карта не изменилась — пересборка не нужна"
                        ),
                        SetChannelMapOutcome::Changed => {
                            tracing::info!(
                                "SetChannelMap: карта изменена — пересборка rx-пайплайна"
                            )
                        }
                    }
                }
            },
            Ok(CtlMsg::ControllerMoved { .. }) => {
                // Сюда не доходит: ws_client перехватывает команду у себя.
                // Арм — страховка на случай будущих изменений маршрутизации.
                tracing::warn!(
                    "ControllerMoved в gst-домене: должен перехватываться ws_client — игнорируем"
                )
            }
            Ok(CtlMsg::BecomeMaster { .. }) => {
                // Сюда не доходит: bridge async → gst перехватывает раньше.
                // Арм — страховка на случай будущих изменений маршрутизации.
                tracing::warn!(
                    "BecomeMaster в gst-домене: должен перехватываться bridge — игнорируем"
                )
            }
            Ok(CtlMsg::DisableController) => {
                // Сюда не доходит: bridge async → gst перехватывает раньше.
                tracing::warn!(
                    "DisableController в gst-домене: должен перехватываться bridge — игнорируем"
                )
            }
            Ok(CtlMsg::SetVirtualZones { zones }) => {
                if tx_half.is_none() {
                    tracing::debug!("SetVirtualZones: нет tx — игнорируем");
                } else {
                    let advertised = match cables.sync(&zones) {
                        Ok(channels) => {
                            let extra = if channels.is_empty() {
                                None
                            } else {
                                Some(channels)
                            };
                            crate::virtual_output::advertise(&hardware_inputs, extra.as_deref())
                        }
                        Err(e) => {
                            tracing::warn!("виртуальный выход: {e:#}");
                            crate::virtual_output::advertise(&hardware_inputs, None)
                        }
                    };
                    if events
                        .try_send(AgentMsg::Inputs { inputs: advertised })
                        .is_err()
                    {
                        tracing::warn!("Inputs не отправлены");
                    }
                }
            }
            Ok(CtlMsg::SetSoloist { api_key, zones }) => {
                if tx_half.is_none() {
                    tracing::debug!("SetSoloist: нет tx — игнорируем");
                } else {
                    soloist_key = api_key.as_ref().map(|key| key.0.clone());
                    soloist_zones = zones.clone();
                    let name = link_cell
                        .borrow()
                        .as_ref()
                        .map(|link| link.name.clone())
                        .unwrap_or_default();
                    soloist.set_iface(&name);
                    soloist.sync(soloist_key.as_deref(), &zones);
                }
            }
            Ok(CtlMsg::SetFeeds { feeds: next }) => {
                if tx_half.is_none() {
                    tracing::debug!("SetFeeds: нет tx — игнорируем");
                } else if let Some(h) = tx_half.as_mut() {
                    let link = link_cell.borrow().clone();
                    let dscp = transport.borrow().dscp;
                    if link.is_none() {
                        handle_set_feeds(
                            &feeds_cell,
                            &feeds_applied,
                            &feeds_failed,
                            next,
                            h,
                            dscp,
                            None,
                        );
                    } else {
                        let mut bind = pipeline_bind(&link);
                        handle_set_feeds(
                            &feeds_cell,
                            &feeds_applied,
                            &feeds_failed,
                            next,
                            h,
                            dscp,
                            Some(bind.as_mut()),
                        );
                    }
                }
            }
            Ok(CtlMsg::SetSendspin { zones }) => {
                if tx_half.is_none() {
                    tracing::debug!("SetSendspin: нет tx — игнорируем");
                } else {
                    table.borrow_mut().sync(&zones);
                    let iface = link_cell.borrow().as_ref().map(|link| link.name.clone());
                    players.sync(&zones, iface.as_deref());
                    sendspin_zones = zones;
                }
            }
            Ok(CtlMsg::SetCaptureTarget { device_key }) => match tx_half.as_mut() {
                None => tracing::debug!("SetCaptureTarget: нет tx — игнорируем"),
                Some(h) => {
                    if handle_set_capture_target(&capture_target, device_key, h)
                        == SetCaptureTargetOutcome::Changed
                    {
                        tracing::info!("tx: цель захвата изменилась, пересборка");
                    }
                }
            },
            Ok(CtlMsg::SetPlaybackTarget { device_keys }) => match rx_half.as_mut() {
                None => tracing::debug!("SetPlaybackTarget: нет rx — игнорируем"),
                Some(h) => {
                    if handle_set_playback_target(&playback_target, device_keys, h)
                        == SetCaptureTargetOutcome::Changed
                    {
                        tracing::info!("rx: цель воспроизведения изменилась, пересборка");
                    }
                }
            },
            Ok(CtlMsg::SetVolume { capture, playback, devices }) => {
                for item in devices {
                    if let Err(e) = crate::volume::set_cubic(&item.device, item.volume) {
                        tracing::warn!(device = %item.device, "громкость: {e:#}");
                    }
                }
                if let Some(cubic) = capture {
                    if let Some(name) = capture_target.borrow().clone() {
                        if let Err(e) = crate::volume::set_cubic(&name, cubic) {
                            tracing::warn!("громкость захвата: {e:#}");
                        }
                    }
                }
                if let Some(cubic) = playback {
                    let names = playback_target.borrow().clone();
                    let fallback;
                    let names: &[String] = if names.is_empty() {
                        fallback = crate::pipeline::desktop_playback_target()
                            .into_iter()
                            .collect::<Vec<_>>();
                        &fallback
                    } else {
                        &names
                    };
                    for name in names {
                        if let Err(e) = crate::volume::set_cubic(name, cubic) {
                            tracing::warn!(node = %name, "громкость воспроизведения: {e:#}");
                        }
                    }
                }
            }
            Ok(CtlMsg::ApplyUpdate { .. }) => {
                // Команду забирает ws-домен и запускает скрипт вне этого cgroup.
                tracing::warn!("ApplyUpdate в gst-домене — игнорируем")
            }
            Ok(CtlMsg::SetAmpGpio { line, invert }) => {
                if rx_half.is_none() {
                    tracing::debug!("SetAmpGpio: нет rx — игнорируем");
                } else {
                    match line {
                        Some(n) if crate::amp::line_ok(n) => {
                            amp.set_invert(invert);
                            amp.set_line(Some(n));
                        }
                        Some(n) => tracing::warn!("SetAmpGpio: линия {n} вне 2..=27"),
                        None => {
                            amp.set_invert(false);
                            amp.set_line(None);
                        }
                    }
                }
            }
            Ok(CtlMsg::SetAmpDrive { on }) => {
                if rx_half.is_none() {
                    tracing::debug!("SetAmpDrive: нет rx — игнорируем");
                } else {
                    amp_drive = Some(on);
                }
            }
            Err(std_mpsc::RecvTimeoutError::Timeout) => {}
            Err(std_mpsc::RecvTimeoutError::Disconnected) => break,
        }

        while let Ok(crate::sendspin::Note::Stream(zone_id, wire)) = notes_rx.try_recv() {
            let _effect = table.borrow_mut().on_wire(&zone_id, wire);
        }

        let poll_spotify = cfg.playback_backend == crate::config::Backend::PipeWire
            && Instant::now() >= next_links
            && (soloist.has_zones() || !table.borrow().zone_ids().is_empty());
        if poll_spotify {
            next_links = Instant::now() + Duration::from_secs(1);
            let active = soloist_active.lock().map(|g| g.clone()).unwrap_or_default();
            for effect in table.borrow_mut().set_spotify(&active) {
                if effect.enter_external {
                    let _ = external_tx
                        .try_send(crate::sendspin::External::Enter(effect.zone_id.clone()));
                }
                if effect.exit_external {
                    let _ = external_tx
                        .try_send(crate::sendspin::External::Exit(effect.zone_id.clone()));
                }
            }
        }

        // Смена публикации: запоминаем линк и пересобираем половины.
        // transport и mix_ports не трогаем — следующий Some соберёт их на новом сокете.
        // borrow/has_changed работают в std-потоке gst-домена, await здесь нет.
        if uplink.has_changed().unwrap_or(false) {
            let next = uplink.borrow_and_update().clone();
            match &next {
                Some(link) => tracing::info!("uplink: звук на {} ({})", link.name, link.ipv4),
                None => {
                    tracing::info!("uplink: активного интерфейса нет — tx молчит, rx без udpsrc")
                }
            }
            follow_link(
                &next,
                &mut players,
                &sendspin_zones,
                &mut soloist,
                &soloist_key,
                &soloist_zones,
            );
            *link_cell.borrow_mut() = next;
            if let Some(h) = tx_half.as_mut() {
                drop_runner(&mut h.runner);
                h.gate.arm(&mut h.policy);
            }
            if let Some(h) = rx_half.as_mut() {
                drop_runner(&mut h.runner);
                h.gate.arm(&mut h.policy);
            }
        }

        poll_half_restart(Role::Tx, &mut tx_half, &make_tx, &events);
        poll_half_restart(Role::Rx, &mut rx_half, &make_rx, &events);

        while let Ok(sample) = vol_rx.try_recv() {
            vols = sample;
            vol_pending = false;
        }
        if cfg.playback_backend == crate::config::Backend::PipeWire
            && !vol_pending
            && std::time::Instant::now() >= next_vol
        {
            next_vol = std::time::Instant::now() + std::time::Duration::from_secs(2);
            vol_pending = true;
            let capture = capture_target.borrow().clone();
            let selected = playback_target.borrow().clone();
            let previous = vols.clone();
            let tx = vol_tx.clone();
            std::thread::spawn(move || {
                let fallback = if selected.is_empty() {
                    crate::pipeline::desktop_playback_target()
                } else {
                    None
                };
                let playback = crate::volume::playback_sample_names(&selected, fallback);
                let sample = match crate::volume::read_dump() {
                    Some(dump) => {
                        let mut sample = crate::volume::from_dump(&dump, capture.as_deref(), &playback);
                        sample.devices = crate::volume::device_volumes(&dump);
                        sample
                    }
                    None => previous,
                };
                let _ = tx.send(sample);
            });
        }

        if Instant::now() >= next_telem {
            next_telem = Instant::now() + TELEM_PERIOD;
            let _ = telem_tx.send(Telemetry {
                tx: tx_half.as_ref().map(|h| tx_telemetry(&h.runner)),
                rx: rx_half.as_ref().map(|h| rx_telemetry(&h.runner)),
                ptp_offset_ns: *ptp_offset.borrow(),
                uptime_s: started.elapsed().as_secs(),
                capture_volume: vols.capture,
                playback_volume: vols.playback,
                device_volumes: vols.devices.clone(),
                feeds: tx_half
                    .as_ref()
                    .and_then(|h| h.runner.as_ref())
                    .map(|runner| runner.feed_levels(&feeds_cell.borrow()))
                    .unwrap_or_default(),
            });
        }
        let amp_on = amp_drive.unwrap_or_else(|| rx_playing(&rx_half));
        amp.apply(amp_on);
    }

    if let Some(h) = &tx_half {
        if let Some(r) = &h.runner {
            r.stop();
        }
    }
    if let Some(h) = &rx_half {
        if let Some(r) = &h.runner {
            r.stop();
        }
    }
    amp.clear();
    tracing::info!("gst-домен завершён");
}

/// Запасной признак, пока мастер не прислал `SetAmpDrive`.
/// «Старт» включает приём. Музыку источника считает контроллер.
pub(super) fn rx_playing(half: &Option<RoleHalf>) -> bool {
    let Some(h) = half else { return false };
    h.gate.want_playing
        || matches!(h.runner.as_ref().map(Runner::state), Some(PipelineState::Playing))
}

fn poll_half_restart(
    role: Role,
    half: &mut Option<RoleHalf>,
    make_runner: &dyn Fn() -> Result<Runner>,
    events: &mpsc::Sender<AgentMsg>,
) {
    let Some(h) = half.as_mut() else { return };
    if !h.gate.due() {
        return;
    }
    let tag = match role {
        Role::Tx => "tx",
        Role::Rx => "rx",
    };
    let kind = h.gate.take_kind();
    match run_restart(make_runner, &mut h.runner, kind) {
        Ok(()) => {
            h.policy = RestartPolicy::new(RESTART_MAX_FAST);
            if kind == RestartKind::BuildAndStart {
                tracing::info!("{tag}: пайплайн перезапущен");
                emit(
                    events,
                    AgentMsg::Event {
                        kind: EventKind::Restarted,
                        detail: format!("{tag} pipeline restarted"),
                    },
                );
            } else {
                tracing::info!("{tag}: пайплайн пересобран (без старта — ждём Start)");
            }
        }
        Err(e) => {
            tracing::warn!("{tag}: перезапуск пайплайна не удался: {e:#}");
            h.gate.arm(&mut h.policy);
        }
    }
}

/// Собирает Runner через фабрику и ставит в слот (без старта).
fn build(make_runner: &dyn Fn() -> Result<Runner>, slot: &mut Option<Runner>) -> Result<()> {
    *slot = Some(make_runner()?);
    Ok(())
}

/// Собирает Runner заново и запускает (рестарт после Failed при want_playing).
fn build_and_start(
    make_runner: &dyn Fn() -> Result<Runner>,
    slot: &mut Option<Runner>,
) -> Result<()> {
    let r = make_runner()?;
    if let Err(e) = r.start() {
        r.stop();
        return Err(e);
    }
    *slot = Some(r);
    Ok(())
}

/// Рестарт по решению PlayGate: BuildAndStart — собрать и играть (после
/// явного Start), BuildOnly — только собрать (пайплайн ждёт Start).
pub(super) fn run_restart(
    make_runner: &dyn Fn() -> Result<Runner>,
    slot: &mut Option<Runner>,
    kind: RestartKind,
) -> Result<()> {
    match kind {
        RestartKind::BuildOnly => build(make_runner, slot),
        RestartKind::BuildAndStart => build_and_start(make_runner, slot),
    }
}

pub(super) fn drop_runner(slot: &mut Option<Runner>) {
    if let Some(r) = slot.take() {
        r.stop();
    }
}

/// Отправка события контроллеру. gst-домен не блокируется: при переполнении
/// канала событие дропается с warn (контроллер не критичен для воспроизведения).
fn emit(events: &mpsc::Sender<AgentMsg>, msg: AgentMsg) {
    use mpsc::error::TrySendError::*;
    if let Err(e) = events.try_send(msg) {
        match e {
            Full(_) => tracing::warn!("событие не отправлено: канал событий переполнен"),
            Closed(_) => tracing::warn!("событие не отправлено: канал событий закрыт"),
        }
    }
}

