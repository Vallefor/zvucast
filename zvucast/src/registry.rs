use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::{mpsc, watch};
use zproto::{
    CaptureChan, CtlMsg, Endpoint, EventKind, FeedKind, PipelineState, Role, SetupIssue,
    SoloistState, Telemetry,
};

/// Узел реестра, как его видит контроллер (в API/дашборде).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct NodeView {
    pub node_id: String,
    pub name: String,
    pub display_name: Option<String>,
    pub roles: Vec<Role>,
    pub version: String,
    pub target: String,
    pub update_note: Option<String>,
    pub ip: String,
    pub online: bool,
    /// Канал сессии. None — агент его не сообщил.
    pub link: Option<zproto::LinkKind>,
    /// Два агента с одним node_id одновременно online с разных ip.
    pub dup: bool,
    pub telemetry: Option<Telemetry>,
}

/// Данные регистрации узла из Hello-кадра.
pub struct HelloInfo {
    pub node_id: String,
    pub name: String,
    pub roles: Vec<Role>,
    pub version: String,
    pub target: String,
    pub ip: String,
    pub tx: mpsc::Sender<CtlMsg>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistryError {
    UnknownNode,
    Offline,
    /// Канал команд узла закрыт — узел отвалился. Вызывающий должен
    /// `mark_offline(node_id)`.
    Closed,
    /// Канал команд переполнен — узел не читает команды.
    Full,
}

impl std::fmt::Display for RegistryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RegistryError::UnknownNode => write!(f, "узел неизвестен"),
            RegistryError::Offline => write!(f, "узел offline"),
            RegistryError::Closed => write!(f, "канал команд узла закрыт"),
            RegistryError::Full => write!(f, "канал команд узла переполнен"),
        }
    }
}

impl std::error::Error for RegistryError {}

struct NodeRec {
    name: String,
    roles: Vec<Role>,
    ip: String,
    link: Option<zproto::LinkKind>,
    version: String,
    target: String,
    update_note: Option<String>,
    /// Агент прислал сырой отчёт о системе. Повторный hello не сбрасывает —
    /// перезаписывает только `set_setup`.
    reported: bool,
    issues: Vec<SetupIssue>,
    soloist: SoloistState,
    command: String,
    dup: bool,
    last_telem: Option<(Instant, Telemetry)>,
    last_event: Option<(EventKind, String)>,
    tx: Option<mpsc::Sender<CtlMsg>>,
    online: bool,
    inputs: Vec<CaptureChan>,
    outputs: Vec<CaptureChan>,
    supports_virtual_output: bool,
    /// Счётчик hello: инкремент на каждом hello (первое подключение = 1).
    /// Пушер сравнивает снапшоты и видит факт re-hello даже внутри окна
    /// дебаунса — переподключившийся tx получает SetEndpoints повторно.
    hello_seq: u64,
}

/// Мета узла (display_name), заданная пользователем.
/// Хранится отдельно от NodeRec: переживает re-hello (агент её не шлёт и
/// затирать не должен) и ложится на узел, пока тот offline.
#[derive(Debug, Clone, Default, PartialEq)]
struct NodeMeta {
    display_name: Option<String>,
}

/// Реестр узлов контроллера: чистая логика, без сети. Online/offline по
/// таймауту телеметрии (sweep), команды — через try_send (не async).
///
/// `version_tx` — счётчик изменений состава/состояния узлов (hello,
/// mark_offline). Подписчик (pusher в controller) ждёт изменений через
/// `subscribe()` и пересчитывает то, что зависит от реестра.
pub struct Registry {
    /// Ключ — node_id агента (стабильный uuid), не имя: имена не уникальны,
    /// node_id — да (спека §1).
    nodes: HashMap<String, NodeRec>,
    /// Мета (display_name, channel_map) по node_id, независимо от NodeRec.
    meta: HashMap<String, NodeMeta>,
    version_tx: watch::Sender<u64>,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry {
    pub fn new() -> Self {
        let (version_tx, _rx) = watch::channel(0u64);
        Self {
            nodes: HashMap::new(),
            meta: HashMap::new(),
            version_tx,
        }
    }

    /// Инкремент версии реестра — триггер пересчёта для подписчиков (pusher).
    /// Вызывается из hello/mark_offline; POST /api/dscp бампит вручную, чтобы
    /// tx-узлы получили свежий dscp с ближайшим пушем. `send_modify` в отличие
    /// от `send` не зависит от наличия подписчиков — не падает, когда pusher
    /// ещё не подписался или уже завершился.
    pub fn bump_version(&self) {
        self.version_tx.send_modify(|v| *v += 1);
    }

    /// Подписка на версию реестра (для pusher'а и т.п.).
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.version_tx.subscribe()
    }

    /// Регистрация узла (Hello по WS), ключ — `node_id`. Повторный hello от
    /// того же node_id заменяет канал команд, имя, набор ролей, версию, target
    /// и устройства, переводит узел online; телеметрия сбрасывается; счётчик
    /// hello_seq инкрементится (факт re-hello для пушера — см. `hello_seqs`).
    /// Мета (display_name, channel_map) не трогается — она живёт отдельно
    /// (`set_meta`). `update_note` тоже не сбрасывается: итог отката приходит
    /// отдельно (`set_update_note`) и не должен затираться следующим hello.
    /// Сырой отчёт (`reported`, issues, soloist, command) переживает повторный
    /// hello: его пишет только `set_setup`.
    /// `ip` — адрес peer'а WS-соединения (подставляет controller).
    /// `dup` выставляется, если узел с этим node_id уже online с другого ip
    /// (два агента с одним id одновременно); совпадение ip — обычный re-hello.
    pub fn hello(&mut self, info: HelloInfo) {
        let dup = matches!(self.nodes.get(&info.node_id), Some(rec) if rec.online && rec.ip != info.ip);
        match self.nodes.get_mut(&info.node_id) {
            Some(rec) => {
                rec.name = info.name;
                rec.roles = info.roles;
                rec.version = info.version;
                rec.target = info.target;
                rec.ip = info.ip;
                rec.dup = dup;
                rec.last_telem = None;
                rec.tx = Some(info.tx);
                rec.online = true;
                rec.hello_seq += 1;
            }
            None => {
                self.nodes.insert(
                    info.node_id,
                    NodeRec {
                        name: info.name,
                        roles: info.roles,
                        ip: info.ip,
                        link: None,
                        version: info.version,
                        target: info.target,
                        update_note: None,
                        reported: false,
                        issues: Vec::new(),
                        soloist: SoloistState::Unknown,
                        command: String::new(),
                        dup,
                        last_telem: None,
                        last_event: None,
                        tx: Some(info.tx),
                        online: true,
                        inputs: Vec::new(),
                        outputs: Vec::new(),
                        supports_virtual_output: false,
                        hello_seq: 1,
                    },
                );
            }
        }
        self.bump_version();
    }

    /// Итог обновления узла. `None` стирает заметку. Неизвестный узел — no-op.
    pub fn set_update_note(&mut self, node_id: &str, note: Option<String>) {
        if let Some(rec) = self.nodes.get_mut(node_id) {
            rec.update_note = note;
        }
    }

    /// Сырой отчёт о системе узла. Неизвестный узел — no-op.
    pub fn set_setup(
        &mut self,
        node_id: &str,
        reported: bool,
        issues: Vec<SetupIssue>,
        soloist: SoloistState,
        command: String,
    ) {
        if let Some(rec) = self.nodes.get_mut(node_id) {
            rec.reported = reported;
            rec.issues = issues;
            rec.soloist = soloist;
            rec.command = command;
        }
    }

    /// Сырой отчёт узла. Неизвестный узел: не сообщён, пустые issues, Unknown, пустая команда.
    pub fn setup_of(&self, node_id: &str) -> (bool, Vec<SetupIssue>, SoloistState, String) {
        match self.nodes.get(node_id) {
            Some(rec) => (rec.reported, rec.issues.clone(), rec.soloist, rec.command.clone()),
            None => (false, vec![], SoloistState::Unknown, String::new()),
        }
    }

    /// Задать отображаемое имя узла. None стирает поле.
    pub fn set_meta(&mut self, node_id: &str, display_name: Option<String>) {
        self.meta.insert(node_id.to_string(), NodeMeta { display_name });
    }

    /// Каналы захвата с последнего hello. Пусто, пока агент их не прислал.
    pub fn set_capture_inputs(&mut self, node_id: &str, inputs: Vec<CaptureChan>) {
        if let Some(rec) = self.nodes.get_mut(node_id) {
            rec.inputs = inputs;
        }
    }

    pub fn capture_inputs(&self, node_id: &str) -> Vec<CaptureChan> {
        self.nodes.get(node_id).map(|r| r.inputs.clone()).unwrap_or_default()
    }

    pub fn set_playback_outputs(&mut self, node_id: &str, outputs: Vec<CaptureChan>) {
        if let Some(rec) = self.nodes.get_mut(node_id) {
            rec.outputs = outputs;
        }
    }

    pub fn playback_outputs(&self, node_id: &str) -> Vec<CaptureChan> {
        self.nodes.get(node_id).map(|r| r.outputs.clone()).unwrap_or_default()
    }

    /// Канал, с которого узел держит сессию. None — агент поле не прислал.
    pub fn set_link(&mut self, node_id: &str, link: Option<zproto::LinkKind>) {
        if let Some(rec) = self.nodes.get_mut(node_id) {
            rec.link = link;
        }
    }

    pub fn set_supports_virtual_output(&mut self, node_id: &str, supported: bool) {
        if let Some(rec) = self.nodes.get_mut(node_id) {
            rec.supports_virtual_output = supported;
        }
    }

    pub fn supports_virtual_output(&self, node_id: &str) -> bool {
        self.nodes.get(node_id).is_some_and(|r| r.supports_virtual_output)
    }

    /// Свежая телеметрия от узла (по node_id). Неизвестный узел — warn, не паника.
    pub fn telemetry(&mut self, node_id: &str, t: Telemetry) {
        match self.nodes.get_mut(node_id) {
            Some(rec) => rec.last_telem = Some((Instant::now(), t)),
            None => tracing::warn!(node = node_id, "телеметрия от неизвестного узла"),
        }
    }

    /// Последняя tx-телеметрия: момент прихода, возраст от `now`, играет ли пайплайн, rms_l, rms_r.
    /// Нет узла, кадра или tx-половины → None.
    pub fn tx_sample_at(
        &self,
        node_id: &str,
        now: Instant,
    ) -> Option<(Instant, Duration, bool, f64, f64)> {
        let (at, telem) = self.nodes.get(node_id)?.last_telem.as_ref()?;
        let tx = telem.tx.as_ref()?;
        Some((
            *at,
            now.saturating_duration_since(*at),
            tx.state == PipelineState::Playing,
            tx.rms_l,
            tx.rms_r,
        ))
    }

    /// Последняя tx-телеметрия: возраст от `now`, играет ли пайплайн, rms_l, rms_r.
    /// Нет узла, кадра или tx-половины → None.
    pub fn tx_sample(&self, node_id: &str, now: Instant) -> Option<(Duration, bool, f64, f64)> {
        let (_, age, playing, l, r) = self.tx_sample_at(node_id, now)?;
        Some((age, playing, l, r))
    }

    /// Уровень вида в зоне: момент прихода, возраст от `now`, играет ли хвост, rms_l, rms_r.
    /// Нет узла, кадра или этой пары зона+вид → None. С tx-парой не смешивается.
    pub fn feed_sample_at(
        &self,
        node_id: &str,
        zone_id: &str,
        kind: FeedKind,
        now: Instant,
    ) -> Option<(Instant, Duration, bool, f64, f64)> {
        let (at, telem) = self.nodes.get(node_id)?.last_telem.as_ref()?;
        let feed = telem
            .feeds
            .iter()
            .find(|level| level.zone_id == zone_id && level.kind == kind)?;
        Some((
            *at,
            now.saturating_duration_since(*at),
            feed.state == PipelineState::Playing,
            feed.rms_l,
            feed.rms_r,
        ))
    }

    /// Уровень вида в зоне: возраст от `now`, играет ли хвост, rms_l, rms_r.
    /// Нет узла, кадра или этой пары зона+вид → None. С tx-парой не смешивается.
    pub fn feed_sample(
        &self,
        node_id: &str,
        zone_id: &str,
        kind: FeedKind,
        now: Instant,
    ) -> Option<(Duration, bool, f64, f64)> {
        let (_, age, playing, l, r) = self.feed_sample_at(node_id, zone_id, kind, now)?;
        Some((age, playing, l, r))
    }

    /// Событие от узла (AgentMsg::Event, по node_id). Неизвестный узел — warn,
    /// не паника.
    pub fn event(&mut self, node_id: &str, kind: EventKind, detail: String) {
        match self.nodes.get_mut(node_id) {
            Some(rec) => rec.last_event = Some((kind, detail)),
            None => tracing::warn!(node = node_id, "событие от неизвестного узла"),
        }
    }

    /// Последнее событие узла (None — узел неизвестен или событий не было).
    pub fn last_event(&self, node_id: &str) -> Option<&(EventKind, String)> {
        self.nodes.get(node_id)?.last_event.as_ref()
    }

    /// Принудительный offline (например, при разрыве WS, по node_id). Бампит
    /// версию — состав online-узлов мог измениться.
    pub fn mark_offline(&mut self, node_id: &str) {
        match self.nodes.get_mut(node_id) {
            Some(rec) => {
                rec.online = false;
                self.bump_version();
            }
            None => tracing::warn!(node = node_id, "mark_offline неизвестного узла"),
        }
    }

    /// Этот ли канал сейчас зарегистрирован за узлом (по node_id). WS-хендлер
    /// проверяет это перед mark_offline: после re-hello канал заменён, и
    /// завершившийся старый хендлер не должен гасить уже живое соединение.
    pub fn is_current_tx(&self, node_id: &str, tx: &mpsc::Sender<CtlMsg>) -> bool {
        self.nodes
            .get(node_id)
            .and_then(|rec| rec.tx.as_ref())
            .is_some_and(|cur| cur.same_channel(tx))
    }

    /// Online-узлы с телеметрии старше timeout переводятся в offline.
    pub fn sweep(&mut self, now: Instant, timeout: Duration) {
        for rec in self.nodes.values_mut() {
            if let Some((t, _)) = rec.last_telem {
                if rec.online && now.saturating_duration_since(t) > timeout {
                    rec.online = false;
                }
            }
        }
    }

    /// Снимок реестра, отсортированный по имени (при равных именах — по
    /// node_id, порядок детерминирован). Мета (display_name, channel_map)
    /// мёржится из отдельной мапы — узел может быть offline.
    pub fn list(&self) -> Vec<NodeView> {
        let mut out: Vec<NodeView> = self
            .nodes
            .iter()
            .map(|(node_id, rec)| {
                let meta = self.meta.get(node_id);
                NodeView {
                    node_id: node_id.clone(),
                    name: rec.name.clone(),
                    display_name: meta.and_then(|m| m.display_name.clone()),
                    roles: rec.roles.clone(),
                    version: rec.version.clone(),
                    target: rec.target.clone(),
                    update_note: rec.update_note.clone(),
                    ip: rec.ip.clone(),
                    online: rec.online,
                    link: rec.link,
                    dup: rec.dup,
                    telemetry: rec.last_telem.as_ref().map(|(_, t)| t.clone()),
                }
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.node_id.cmp(&b.node_id)));
        out
    }

    /// Отправить команду узлу (по node_id). Не async: try_send в канал агента.
    pub fn send_cmd(&self, node_id: &str, cmd: CtlMsg) -> Result<(), RegistryError> {
        let rec = self.nodes.get(node_id).ok_or(RegistryError::UnknownNode)?;
        if !rec.online {
            return Err(RegistryError::Offline);
        }
        let tx = rec.tx.as_ref().ok_or(RegistryError::Closed)?;
        tx.try_send(cmd).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => RegistryError::Full,
            mpsc::error::TrySendError::Closed(_) => RegistryError::Closed,
        })
    }

    /// node_id узлов, отсортированные (ключи реестра; `broadcast` шлёт по ним).
    pub fn names(&self) -> Vec<String> {
        let mut out: Vec<String> = self.nodes.keys().cloned().collect();
        out.sort();
        out
    }

    /// Резолв идентификатора из пути: сначала как node_id, затем как имя
    /// (алиас для обратной совместимости — старые пути /api/nodes/{name}/...).
    pub fn resolve(&self, id_or_name: &str) -> Option<String> {
        if self.nodes.contains_key(id_or_name) {
            return Some(id_or_name.to_string());
        }
        self.nodes
            .iter()
            .find(|(_, rec)| rec.name == id_or_name)
            .map(|(id, _)| id.clone())
    }

    /// Роли узла из последнего hello (None — узел неизвестен реестру).
    /// Валидация зон смотрит роли, а не online: offline-узел остаётся
    /// валидным членом зоны — роли помнятся с последнего подключения.
    pub fn roles_of(&self, node_id: &str) -> Option<Vec<Role>> {
        self.nodes.get(node_id).map(|rec| rec.roles.clone())
    }

    /// Online-узлы с ролью Tx (node_id, отсортированы) — получатели пуша
    /// SetEndpoints из zone-pusher'а.
    pub fn online_tx(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .nodes
            .iter()
            .filter(|(_, rec)| rec.online && rec.roles.contains(&Role::Tx))
            .map(|(id, _)| id.clone())
            .collect();
        out.sort();
        out
    }

    /// Имя, с которым агент представился. Порт микса считается от него.
    pub fn name_of(&self, node_id: &str) -> Option<String> {
        self.nodes.get(node_id).map(|r| r.name.clone())
    }

    pub fn online_rx(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .nodes
            .iter()
            .filter(|(_, rec)| rec.online && rec.roles.contains(&Role::Rx))
            .map(|(id, _)| id.clone())
            .collect();
        out.sort();
        out
    }

    /// Эндпоинт приёма (ip:5004) узла — если он online и имеет роль Rx.
    /// Узлы без роли Rx и offline-узлы в набор эндпоинтов не попадают.
    pub fn rx_endpoint(&self, node_id: &str) -> Option<Endpoint> {
        let rec = self.nodes.get(node_id)?;
        (rec.online && rec.roles.contains(&Role::Rx))
            .then(|| Endpoint { ip: rec.ip.clone(), port: 5004 })
    }

    /// Снапшот счётчиков hello (node_id → сколько hello узел сделал с момента
    /// старта реестра). Пушер сравнивает с прошлым снапшотом: изменение
    /// счётчика = узел переподключился и получает SetEndpoints принудительно.
    pub fn hello_seqs(&self) -> HashMap<String, u64> {
        self.nodes
            .iter()
            .map(|(id, rec)| (id.clone(), rec.hello_seq))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zproto::{FeedKind, FeedLevel, PipelineState, RoleRx, RoleTx, SetupIssue, SoloistState};

    fn telem() -> Telemetry {
        Telemetry {
            tx: None,
            rx: Some(RoleRx { state: PipelineState::Playing, dropped: 0, rendered: 42, queue_ms: 5 }),
            ptp_offset_ns: 100,
            uptime_s: 7,
            capture_volume: None,
            playback_volume: None,
            device_volumes: Vec::new(),
            feeds: Vec::new(),
        }
    }

    fn now_plus(secs: u64) -> Instant {
        Instant::now() + Duration::from_secs(secs)
    }

    fn make_hello(
        node_id: &str,
        name: &str,
        roles: Vec<Role>,
        version: &str,
        target: &str,
        ip: &str,
        tx: mpsc::Sender<CtlMsg>,
    ) -> HelloInfo {
        HelloInfo {
            node_id: node_id.into(),
            name: name.into(),
            roles,
            version: version.into(),
            target: target.into(),
            ip: ip.into(),
            tx,
        }
    }

    fn hello(r: &mut Registry, name: &str) {
        let (tx, _rx) = mpsc::channel(1);
        r.hello(make_hello(&format!("id-{name}"), name, vec![Role::Rx], "0.1", "", "192.0.2.1", tx));
    }

    #[test]
    fn list_shows_version_target_and_note() {
        let mut r = Registry::new();
        let (tx, _rx) = mpsc::channel(1);
        r.hello(make_hello("n1", "pi", vec![Role::Rx], "0.1.0+dev", "aarch64", "192.0.2.10", tx));
        r.set_update_note("n1", Some("rolled_back".into()));
        let v = r.list().into_iter().find(|n| n.node_id == "n1").unwrap();
        assert_eq!(v.version, "0.1.0+dev");
        assert_eq!(v.target, "aarch64");
        assert_eq!(v.update_note.as_deref(), Some("rolled_back"));
    }

    #[test]
    fn list_carries_the_session_link() {
        let mut r = Registry::new();
        hello(&mut r, "opi");
        assert_eq!(r.list()[0].link, None);
        r.set_link("id-opi", Some(zproto::LinkKind::Wifi));
        assert_eq!(r.list()[0].link, Some(zproto::LinkKind::Wifi));
        r.set_link("id-opi", Some(zproto::LinkKind::Wired));
        assert_eq!(r.list()[0].link, Some(zproto::LinkKind::Wired));
    }

    #[test]
    fn lifecycle() {
        let (tx, _rx) = mpsc::channel(1);
        let mut r = Registry::new();
        r.hello(make_hello("id-opi", "opi", vec![Role::Rx], "0.1", "", "192.0.2.36", tx));
        assert_eq!(r.list()[0].name, "opi");
        assert!(r.list()[0].online);
        r.telemetry("id-opi", telem());
        assert!(r.list()[0].telemetry.is_some());
        r.sweep(now_plus(6), Duration::from_secs(5));
        assert!(!r.list()[0].online, "должен стать offline");
        assert!(matches!(r.send_cmd("id-opi", CtlMsg::Start), Err(RegistryError::Offline)));
        assert!(matches!(r.send_cmd("ghost", CtlMsg::Stop), Err(RegistryError::UnknownNode)));
    }

    #[test]
    fn rehello_replaces_channel() {
        let (tx1, _rx1) = mpsc::channel(1);
        let (tx2, mut rx2) = mpsc::channel(1);
        let mut r = Registry::new();
        r.hello(make_hello("id-opi", "opi", vec![Role::Rx], "0.1", "", "192.0.2.36", tx1));
        r.hello(make_hello("id-opi", "opi", vec![Role::Rx], "0.2", "", "192.0.2.36", tx2));
        assert!(r.list()[0].online);
        r.send_cmd("id-opi", CtlMsg::Start).unwrap();
        assert!(matches!(rx2.try_recv(), Ok(CtlMsg::Start)));
    }

    #[test]
    fn offline_then_hello_online() {
        let mut r = Registry::new();
        hello(&mut r, "opi");
        r.telemetry("id-opi", telem());
        r.mark_offline("id-opi");
        assert!(!r.list()[0].online);
        hello(&mut r, "opi");
        let v = &r.list()[0];
        assert!(v.online);
        assert!(v.telemetry.is_none(), "телеметрия сбрасывается при hello");
    }

    #[test]
    fn sweep_keeps_fresh_online() {
        let (tx, _rx) = mpsc::channel(1);
        let mut r = Registry::new();
        r.hello(make_hello("id-opi", "opi", vec![Role::Rx], "0.1", "", "192.0.2.36", tx));
        r.telemetry("id-opi", telem());
        r.sweep(now_plus(3), Duration::from_secs(5));
        assert!(r.list()[0].online, "свежая телеметрия — online");
        r.send_cmd("id-opi", CtlMsg::Stop).unwrap();
    }

    #[test]
    fn send_to_closed_channel_is_closed_error() {
        let (tx, rx) = mpsc::channel(1);
        let mut r = Registry::new();
        r.hello(make_hello("id-opi", "opi", vec![Role::Rx], "0.1", "", "192.0.2.36", tx));
        drop(rx);
        assert!(matches!(r.send_cmd("id-opi", CtlMsg::Stop), Err(RegistryError::Closed)));
    }

    #[test]
    fn is_current_tx_detects_replacement() {
        let (tx1, _rx1) = mpsc::channel(1);
        let (tx2, _rx2) = mpsc::channel(1);
        let mut r = Registry::new();
        r.hello(make_hello("id-opi", "opi", vec![Role::Rx], "0.1", "", "192.0.2.36", tx1.clone()));
        assert!(r.is_current_tx("id-opi", &tx1));
        assert!(!r.is_current_tx("id-opi", &tx2));
        r.hello(make_hello("id-opi", "opi", vec![Role::Rx], "0.2", "", "192.0.2.36", tx2.clone()));
        assert!(!r.is_current_tx("id-opi", &tx1), "после re-hello старый канал не текущий");
        assert!(r.is_current_tx("id-opi", &tx2));
        assert!(!r.is_current_tx("ghost", &tx1));
    }

    #[test]
    fn event_unknown_node_warns_but_no_panic() {
        let mut r = Registry::new();
        r.event("ghost", EventKind::Underrun, "x".into());
        hello(&mut r, "opi");
        r.event("id-opi", EventKind::Underrun, "u1".into());
        assert_eq!(r.last_event("id-opi").unwrap().0, EventKind::Underrun);
    }

    #[test]
    fn list_and_names_sorted() {
        let mut r = Registry::new();
        hello(&mut r, "c-node");
        hello(&mut r, "a-node");
        hello(&mut r, "b-node");
        let names: Vec<String> = r.list().into_iter().map(|v| v.name).collect();
        assert_eq!(names, vec!["a-node", "b-node", "c-node"]);
        assert_eq!(r.names(), vec!["id-a-node", "id-b-node", "id-c-node"]);
    }

    #[test]
    fn node_view_carries_ip() {
        let mut r = Registry::new();
        hello(&mut r, "opi");
        assert_eq!(r.list()[0].ip, "192.0.2.1");
    }

    #[test]
    fn rehello_updates_roles() {
        let mut r = Registry::new();
        let (tx1, _r1) = mpsc::channel(1);
        r.hello(make_hello("id-pc", "pc", vec![Role::Rx], "0.1", "", "10.0.0.7", tx1));
        assert!(r.online_tx().is_empty());
        let (tx2, _rx2) = mpsc::channel(8);
        r.hello(make_hello("id-pc", "pc", vec![Role::Tx, Role::Rx], "0.2", "", "10.0.0.7", tx2));
        assert_eq!(r.list()[0].roles, vec![Role::Tx, Role::Rx]);
        assert_eq!(r.online_tx(), vec!["id-pc".to_string()]);
    }

    #[tokio::test]
    async fn version_bumps_on_hello_and_mark_offline_only() {
        let mut r = Registry::new();
        let mut sub = r.subscribe();
        assert_eq!(*sub.borrow_and_update(), 0);

        hello(&mut r, "opi");
        assert!(sub.has_changed().unwrap(), "hello бампит версию");
        sub.borrow_and_update();

        r.telemetry("id-opi", telem());
        assert!(
            !sub.has_changed().unwrap(),
            "телеметрия состав узлов не меняет — версию не бампит"
        );

        r.mark_offline("id-opi");
        assert!(sub.has_changed().unwrap(), "mark_offline бампит версию");
        sub.borrow_and_update();

        r.mark_offline("ghost");
        assert!(
            !sub.has_changed().unwrap(),
            "mark_offline неизвестного узла ничего не меняет"
        );
    }

    #[test]
    fn rehello_same_node_id_keeps_single_entry() {
        let mut r = Registry::new();
        let (tx1, _rx1) = mpsc::channel(1);
        r.hello(make_hello("id-1", "old-name", vec![Role::Rx], "v1", "", "1.1.1.1", tx1));
        let (tx2, _rx2) = mpsc::channel(1);
        r.hello(make_hello("id-1", "new-name", vec![Role::Rx], "v1", "", "2.2.2.2", tx2));
        assert_eq!(r.list().len(), 1);
        assert_eq!(r.list()[0].name, "new-name");
        assert_eq!(r.list()[0].ip, "2.2.2.2");
    }

    #[test]
    fn meta_is_exposed_in_view() {
        let mut r = Registry::new();
        let (tx, _rx) = mpsc::channel(1);
        r.hello(make_hello("id-1", "opi", vec![Role::Rx], "v1", "", "1.1.1.1", tx));
        r.set_meta("id-1", Some("Кухня".into()));
        let v = &r.list()[0];
        assert_eq!(v.display_name.as_deref(), Some("Кухня"));
    }

    #[test]
    fn duplicate_node_id_is_flagged() {
        let mut r = Registry::new();
        let (tx1, _rx1) = mpsc::channel(1);
        r.hello(make_hello("id-1", "a", vec![Role::Rx], "v", "", "1.1.1.1", tx1));
        let (tx2, _rx2) = mpsc::channel(1);
        r.hello(make_hello("id-1", "b", vec![Role::Rx], "v", "", "2.2.2.2", tx2));
        assert!(r.list()[0].dup, "второй online-узел с тем же id и другим ip — дубликат");
    }

    #[test]
    fn meta_for_offline_node_merged_on_hello() {
        let mut r = Registry::new();
        r.set_meta("id-1", Some("Кухня".into()));
        let (tx, _rx) = mpsc::channel(1);
        r.hello(make_hello("id-1", "opi", vec![Role::Rx], "v1", "", "1.1.1.1", tx));
        let v = &r.list()[0];
        assert_eq!(v.display_name.as_deref(), Some("Кухня"));
    }

    #[test]
    fn rehello_preserves_meta() {
        let mut r = Registry::new();
        let (tx1, _rx1) = mpsc::channel(1);
        r.hello(make_hello("id-1", "opi", vec![Role::Rx], "v1", "", "1.1.1.1", tx1));
        r.set_meta("id-1", Some("Кухня".into()));
        let (tx2, _rx2) = mpsc::channel(1);
        r.hello(make_hello("id-1", "opi", vec![Role::Rx], "v1", "", "1.1.1.1", tx2));
        assert_eq!(r.list()[0].display_name.as_deref(), Some("Кухня"));
    }

    #[test]
    fn same_ip_rehello_clears_dup() {
        let mut r = Registry::new();
        let (tx1, _rx1) = mpsc::channel(1);
        r.hello(make_hello("id-1", "a", vec![Role::Rx], "v", "", "1.1.1.1", tx1));
        let (tx2, _rx2) = mpsc::channel(1);
        r.hello(make_hello("id-1", "b", vec![Role::Rx], "v", "", "2.2.2.2", tx2));
        assert!(r.list()[0].dup);
        let (tx3, _rx3) = mpsc::channel(1);
        r.hello(make_hello("id-1", "b", vec![Role::Rx], "v", "", "2.2.2.2", tx3));
        assert!(!r.list()[0].dup, "re-hello с совпадающим ip — обычное переподключение");
    }

    #[test]
    fn resolve_by_node_id_then_name() {
        let mut r = Registry::new();
        let (tx, _rx) = mpsc::channel(1);
        r.hello(make_hello("id-x", "pretty", vec![Role::Rx], "v", "", "1.1.1.1", tx));
        assert_eq!(r.resolve("id-x").as_deref(), Some("id-x"), "node_id резолвится сразу");
        assert_eq!(r.resolve("pretty").as_deref(), Some("id-x"), "имя — алиас к node_id");
        assert!(r.resolve("ghost").is_none());
    }

    #[test]
    fn roles_of_known_including_offline() {
        let mut r = Registry::new();
        let (tx, _rx) = mpsc::channel(1);
        r.hello(make_hello("id-t", "t", vec![Role::Tx], "v", "", "1.1.1.1", tx));
        assert_eq!(r.roles_of("id-t"), Some(vec![Role::Tx]));
        r.mark_offline("id-t");
        assert_eq!(r.roles_of("id-t"), Some(vec![Role::Tx]), "offline не стирает роли");
        assert_eq!(r.roles_of("ghost"), None);
    }

    #[test]
    fn online_tx_and_rx_endpoint() {
        let mut r = Registry::new();
        let mk = |r: &mut Registry, id: &str, roles: Vec<Role>, ip: &str| {
            let (tx, _rx) = mpsc::channel(1);
            r.hello(make_hello(id, id, roles, "v", "", ip, tx));
        };
        mk(&mut r, "id-tx-on", vec![Role::Tx], "10.0.0.1");
        mk(&mut r, "id-tx-off", vec![Role::Tx], "10.0.0.2");
        mk(&mut r, "id-rx", vec![Role::Rx], "10.0.0.3");
        mk(&mut r, "id-mix", vec![Role::Tx, Role::Rx], "10.0.0.4");
        r.mark_offline("id-tx-off");
        assert_eq!(
            r.online_tx(),
            vec!["id-mix".to_string(), "id-tx-on".to_string()],
            "online Tx: комбайн — да, чистый Rx — нет, offline — нет"
        );
        assert_eq!(
            r.rx_endpoint("id-mix"),
            Some(Endpoint { ip: "10.0.0.4".into(), port: 5004 })
        );
        assert_eq!(
            r.rx_endpoint("id-rx"),
            Some(Endpoint { ip: "10.0.0.3".into(), port: 5004 })
        );
        assert!(r.rx_endpoint("id-tx-on").is_none(), "чистый Tx не эндпоинт");
        assert!(r.rx_endpoint("id-tx-off").is_none(), "offline не эндпоинт");
        assert!(r.rx_endpoint("ghost").is_none());
    }

    #[test]
    fn hello_seq_increments_per_hello() {
        let mut r = Registry::new();
        let (t1, _r1) = mpsc::channel(1);
        r.hello(make_hello("id-1", "a", vec![Role::Tx], "v", "", "1.1.1.1", t1));
        assert_eq!(r.hello_seqs()["id-1"], 1);
        let (t2, _r2) = mpsc::channel(1);
        r.hello(make_hello("id-1", "a", vec![Role::Tx], "v", "", "1.1.1.1", t2));
        assert_eq!(r.hello_seqs()["id-1"], 2, "re-hello инкрементит счётчик");
        assert_eq!(r.hello_seqs().len(), 1);
    }

    #[test]
    fn setup_survives_offline_and_unknown_node_is_empty() {
        let mut r = Registry::new();
        let (tx, _rx) = mpsc::channel(1);
        r.hello(make_hello("id", "pc", vec![], "0.1.0", "", "192.0.2.10", tx));
        r.set_setup(
            "id",
            true,
            vec![SetupIssue { id: "linger".into(), command: "sudo true".into(), detail: String::new() }],
            SoloistState::Missing,
            "curl soloist".into(),
        );
        r.mark_offline("id");
        let (reported, issues, soloist, command) = r.setup_of("id");
        assert!(reported);
        assert_eq!(issues.len(), 1);
        assert_eq!(soloist, SoloistState::Missing);
        assert_eq!(command, "curl soloist");
        assert!(!r.list()[0].online);
        assert_eq!(r.setup_of("missing"), (false, vec![], SoloistState::Unknown, String::new()));
    }

    #[test]
    fn feed_sample_reads_its_zone_and_misses_another() {
        let mut r = Registry::new();
        let (tx, _rx) = mpsc::channel(1);
        r.hello(make_hello("pc", "pc", vec![Role::Tx], "0.1", "", "192.0.2.10", tx));
        r.telemetry(
            "pc",
            Telemetry {
                tx: Some(RoleTx { state: PipelineState::Playing, rms_l: -10.0, rms_r: -10.0 }),
                rx: None,
                ptp_offset_ns: 0,
                uptime_s: 1,
                capture_volume: None,
                playback_volume: None,
                device_volumes: Vec::new(),
                feeds: vec![FeedLevel {
                    zone_id: "z1".into(),
                    kind: FeedKind::Spotify,
                    state: PipelineState::Playing,
                    rms_l: -90.0,
                    rms_r: -90.0,
                }],
            },
        );
        let now = Instant::now();
        let (age, playing, rms_l, rms_r) = r.tx_sample("pc", now).unwrap();
        assert!(age < Duration::from_secs(2));
        assert!(playing);
        assert_eq!((rms_l, rms_r), (-10.0, -10.0));
        let (age, playing, rms_l, rms_r) = r.feed_sample("pc", "z1", FeedKind::Spotify, now).unwrap();
        assert!(age < Duration::from_secs(2));
        assert!(playing);
        assert_eq!((rms_l, rms_r), (-90.0, -90.0));
        assert!(r.feed_sample("pc", "other", FeedKind::Spotify, now).is_none());
        assert!(r.feed_sample("missing", "z1", FeedKind::Spotify, now).is_none());
    }
}
