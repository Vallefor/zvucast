use std::collections::{HashMap, HashSet};

use axum::extract::rejection::JsonRejection;
use axum::extract::{Json, Path, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value};
use zproto::{
    BranchChannelMap, ChannelMap, CtlMsg, Endpoint, FeedKind, FeedSend, Role, SecretString,
    VirtualZone,
};

use crate::registry::Registry;
use crate::state::{
    default_jb_ms, drop_missing_feed_keys, keep_single_source_map, normalize_sources, owner_ids,
    NodeMeta, State as MasterState, Zone, ZoneSource,
};

use super::{AppState, CmdResult};

// --- Зоны: REST CRUD + пуск/стоп. Источник правды — state.json; любая
// мутация идёт через `update_state` (persist + bump триггера pusher'а). ---

/// Зона как её видит фронт: поля зоны + `stolen` — node_id членов активной
/// зоны, чей владелец в раскладке assignment — другая зона (больший seq).
/// `silenced` — зона сейчас в холде тишины.
#[derive(Debug, Clone, serde::Serialize)]
pub(super) struct ZoneView {
    id: String,
    name: String,
    tx: String,
    /// Микрофоны и виды, как в state: объект `{kind, node_id}`.
    sources: Vec<ZoneSource>,
    members: Vec<String>,
    active: bool,
    seq: u64,
    silence_timeout_s: u64,
    silence_threshold_db: f64,
    jb_ms: u32,
    silenced: bool,
    stolen: Vec<String>,
    /// Карты каналов членов зоны (node_id → карта). Пустая запись — стерео на UI.
    maps: HashMap<String, ChannelMap>,
    /// Карта колонки по источнику. Пусто — у всех источников общая `maps`.
    source_maps: HashMap<String, HashMap<String, ChannelMap>>,
}

/// ZoneView всех зон state (отсортированы по имени, tiebreak — id).
/// `held` — id зон в холде; замок холдов берётся отдельно от store.
fn zone_views(state: &MasterState, held: &HashSet<String>) -> Vec<ZoneView> {
    let owners = owner_ids(state);
    let mut out: Vec<ZoneView> = state
        .zones
        .iter()
        .map(|z| {
            let stolen = if z.active {
                z.members
                    .iter()
                    .filter(|m| owners.get(m.as_str()).is_some_and(|o| o != &z.id))
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            ZoneView {
                id: z.id.clone(),
                name: z.name.clone(),
                tx: z.tx.clone(),
                sources: z.zone_sources(),
                members: z.members.clone(),
                active: z.active,
                seq: z.seq,
                silence_timeout_s: z.silence_timeout_s,
                silence_threshold_db: z.silence_threshold_db,
                jb_ms: z.jb_ms,
                silenced: held.contains(&z.id),
                stolen,
                maps: z.maps.clone(),
                source_maps: z.source_maps.clone(),
            }
        })
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
    out
}

fn zone_view_by_id(state: &MasterState, id: &str, held: &HashSet<String>) -> Option<ZoneView> {
    zone_views(state, held).into_iter().find(|v| v.id == id)
}

/// Ответ зоны свежим view. Между мутацией и этим чтением зону могла удалить
/// concurrent DELETE — честный 404 вместо unwrap.
async fn zone_view_response(
    st: &AppState,
    id: &str,
) -> Result<Json<ZoneView>, (StatusCode, String)> {
    let held = st.silence_holds.lock().await.clone();
    let store = st.store.lock().await;
    zone_view_by_id(store.state(), id, &held)
        .map(Json)
        .ok_or((StatusCode::NOT_FOUND, format!("зона {id} не найдена")))
}

#[derive(Deserialize)]
pub(super) struct CreateZone {
    name: String,
    #[serde(default)]
    tx: Option<String>,
    /// Строка — микрофон. Объект `{kind, node_id}` — тот же `ZoneSource`, что у PATCH.
    #[serde(default)]
    sources: Option<Vec<ZoneSource>>,
    members: Vec<String>,
    /// Нет поля — запас 2 мс.
    #[serde(default)]
    jb_ms: Option<u32>,
}

#[derive(Deserialize, Default)]
pub(super) struct PatchZone {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    tx: Option<String>,
    /// Тот же JSON, что у `Zone.sources`: строка или объект `{kind, node_id}`.
    #[serde(default)]
    sources: Option<Vec<ZoneSource>>,
    #[serde(default)]
    members: Option<Vec<String>>,
    #[serde(default)]
    silence_timeout_s: Option<u64>,
    #[serde(default)]
    silence_threshold_db: Option<f64>,
    /// Нет поля — запас зоны не меняется. Вне 1..=500 — 422.
    #[serde(default)]
    jb_ms: Option<u32>,
    /// Переданные ключи заменяют карты зоны; остальные остаются.
    /// Ключ, которого нет в members, молча пропускается.
    #[serde(default)]
    maps: Option<HashMap<String, ChannelMap>>,
    /// member → source → карта. Ключи вне members и источников зоны пропускаются.
    #[serde(default)]
    source_maps: Option<HashMap<String, HashMap<String, ChannelMap>>>,
}

/// Список источников. `sources` важнее одного `tx`. Пустой список — ошибка.
/// Строка и `{kind:line}` — микрофон. Повтор ключа схлопывается, первый остаётся.
fn resolve_sources(
    sources: Option<Vec<ZoneSource>>,
    tx: Option<String>,
) -> Result<Vec<ZoneSource>, (StatusCode, String)> {
    let raw = match sources {
        Some(list) => list,
        None => match tx {
            Some(id) => vec![ZoneSource::Line(id)],
            None => {
                return Err((
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "нужен источник".into(),
                ))
            }
        },
    };
    let mut out: Vec<ZoneSource> = Vec::new();
    for src in raw {
        let Some(src) = crate::state::trimmed_source(src) else {
            continue;
        };
        if out.iter().any(|got| got.key() == src.key()) {
            continue;
        }
        out.push(src);
    }
    if out.is_empty() {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "у зоны должен быть источник".into(),
        ));
    }
    Ok(out)
}

/// Узел известен реестру (online не требуется — роли помнятся с последнего
/// hello) и имеет роль Tx.
fn validate_zone_tx(reg: &Registry, tx: &str) -> Result<(), (StatusCode, String)> {
    let roles = reg.roles_of(tx).ok_or((
        StatusCode::UNPROCESSABLE_ENTITY,
        format!("tx: неизвестный узел {tx}"),
    ))?;
    if !roles.contains(&Role::Tx) {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("узел {tx} не является tx"),
        ));
    }
    Ok(())
}

/// Валидация членов зоны: каждый известен реестру и имеет роль Rx.
fn validate_zone_members(reg: &Registry, members: &[String]) -> Result<(), (StatusCode, String)> {
    for m in members {
        let roles = reg.roles_of(m).ok_or((
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("member: неизвестный узел {m}"),
        ))?;
        if !roles.contains(&Role::Rx) {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("узел {m} не является rx"),
            ));
        }
    }
    Ok(())
}

pub(super) async fn list_zones(State(st): State<AppState>) -> Json<Value> {
    let held = st.silence_holds.lock().await.clone();
    let store = st.store.lock().await;
    Json(json!({ "zones": zone_views(store.state(), &held) }))
}

pub(super) async fn create_zone(
    State(st): State<AppState>,
    body: Result<Json<CreateZone>, JsonRejection>,
) -> Result<Json<ZoneView>, (StatusCode, String)> {
    let Json(b) = body.map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut members = b.members;
    members.sort();
    members.dedup();
    let sources = resolve_sources(b.sources, b.tx)?;
    {
        let reg = st.reg.lock().await;
        for src in &sources {
            validate_zone_tx(&reg, src.node_id())?;
        }
        validate_zone_members(&reg, &members)?;
    }
    if let Some(jb) = b.jb_ms {
        if !(1..=500).contains(&jb) {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("jb_ms {jb} вне диапазона 1..=500"),
            ));
        }
    }
    let mut zone = Zone {
        id: uuid::Uuid::new_v4().to_string(),
        name: b.name,
        tx: String::new(),
        sources: Vec::new(),
        members,
        active: false,
        seq: 0,
        maps: std::collections::HashMap::new(),
        source_maps: std::collections::HashMap::new(),
        silence_timeout_s: 300,
        silence_threshold_db: -60.0,
        jb_ms: b.jb_ms.unwrap_or_else(default_jb_ms),
    };
    zone.set_sources(sources);
    st.update_state(|s| s.zones.push(zone.clone())).await?;
    for tx in zone.source_ids() {
        push_virtual_zones(&st, &tx).await;
    }
    Ok(Json(zone_view_from(&zone)))
}

/// ZoneView из зоны без раскладки (create-ответ: зона неактивна, stolen пуст).
fn zone_view_from(z: &Zone) -> ZoneView {
    ZoneView {
        id: z.id.clone(),
        name: z.name.clone(),
        tx: z.tx.clone(),
        sources: z.zone_sources(),
        members: z.members.clone(),
        active: z.active,
        seq: z.seq,
        silence_timeout_s: z.silence_timeout_s,
        silence_threshold_db: z.silence_threshold_db,
        jb_ms: z.jb_ms,
        silenced: false,
        stolen: Vec::new(),
        maps: z.maps.clone(),
        source_maps: z.source_maps.clone(),
    }
}

pub(super) async fn patch_zone(
    Path(id): Path<String>,
    State(st): State<AppState>,
    body: Result<Json<PatchZone>, JsonRejection>,
) -> Result<Json<ZoneView>, (StatusCode, String)> {
    let Json(b) = body.map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let (current, nodes) = {
        let store = st.store.lock().await;
        let state = store.state();
        let current = state
            .zones
            .iter()
            .find(|z| z.id == id)
            .cloned()
            .ok_or((StatusCode::NOT_FOUND, format!("зона {id} не найдена")))?;
        (current, state.nodes.clone())
    };
    let sources_touched = b.sources.is_some() || b.tx.is_some();
    let members_touched = b.members.is_some();
    let new_sources = if sources_touched {
        let raw = match &b.sources {
            Some(list) => list.clone(),
            None => vec![ZoneSource::Line(b.tx.clone().unwrap_or_default())],
        };
        let flags = |node_id: &str, kind: FeedKind| {
            nodes.get(node_id).is_some_and(|meta| match kind {
                FeedKind::Spotify => meta.spotify,
                FeedKind::Sendspin => meta.sendspin,
                FeedKind::Virtual => meta.virtual_output,
            })
        };
        Some(
            normalize_sources(raw, &flags)
                .map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()))?,
        )
    } else {
        None
    };
    let new_members = match b.members {
        Some(mut m) => {
            m.sort();
            m.dedup();
            m
        }
        None => current.members.clone(),
    };
    {
        let reg = st.reg.lock().await;
        // Валидируем только меняемые поля: роли узла могли смениться с
        // момента создания зоны, и PATCH имени не должен от них зависеть.
        if let Some(sources) = &new_sources {
            for src in sources {
                let ZoneSource::Line(tx) = src else { continue };
                match reg.roles_of(tx) {
                    None => return Err((StatusCode::BAD_REQUEST, "Узел не найден".into())),
                    Some(roles) if !roles.contains(&Role::Tx) => {
                        return Err((
                            StatusCode::UNPROCESSABLE_ENTITY,
                            format!("узел {tx} не является tx"),
                        ));
                    }
                    Some(_) => {}
                }
            }
        }
        if members_touched {
            validate_zone_members(&reg, &new_members)?;
        }
    }
    if let Some(jb) = b.jb_ms {
        if !(1..=500).contains(&jb) {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("jb_ms {jb} вне диапазона 1..=500"),
            ));
        }
    }
    let pushed: Vec<String> = match &new_sources {
        Some(next) => {
            let mut ids = zone_push_ids(&current);
            for src in next {
                let id = src.node_id().to_string();
                if !id.is_empty() && !ids.contains(&id) {
                    ids.push(id);
                }
            }
            ids
        }
        None => zone_push_ids(&current),
    };
    st.update_state(|s| {
        if let Some(z) = s.zones.iter_mut().find(|z| z.id == id) {
            let mut previous_sources = None;
            if let Some(name) = b.name {
                z.name = name;
            }
            if let Some(sources) = new_sources {
                previous_sources = Some(z.zone_sources());
                z.set_sources(sources);
                drop_missing_feed_keys(z);
            }
            z.members = new_members;
            if let Some(secs) = b.silence_timeout_s {
                z.silence_timeout_s = secs;
            }
            if let Some(db) = b.silence_threshold_db {
                z.silence_threshold_db = db;
            }
            if let Some(jb) = b.jb_ms {
                z.jb_ms = jb;
            }
            if let Some(incoming) = b.maps.clone() {
                for (member, map) in incoming {
                    if z.members.iter().any(|m| m == &member) {
                        z.maps.insert(member, map);
                    }
                }
            }
            if let Some(previous) = previous_sources {
                keep_single_source_map(z, &previous);
            }
            if let Some(incoming) = b.source_maps.clone() {
                for (member, by_source) in incoming {
                    if !z.members.iter().any(|m| m == &member) {
                        continue;
                    }
                    let known: Vec<String> = z.zone_sources().iter().map(ZoneSource::key).collect();
                    let slot = z.source_maps.entry(member).or_default();
                    for (source, map) in by_source {
                        if known.iter().any(|id| id == &source) {
                            slot.insert(source, map);
                        }
                    }
                }
            }
        }
    })
    .await?;
    for tx in pushed {
        push_virtual_zones(&st, &tx).await;
    }
    zone_view_response(&st, &id).await
}

pub(super) async fn delete_zone(Path(id): Path<String>, State(st): State<AppState>) -> CmdResult {
    let tx = {
        let store = st.store.lock().await;
        let Some(zone) = store.state().zones.iter().find(|z| z.id == id) else {
            return Err((StatusCode::NOT_FOUND, format!("зона {id} не найдена")));
        };
        zone_push_ids(zone)
    };
    st.update_state(|s| s.zones.retain(|z| z.id != id)).await?;
    for source in tx {
        push_virtual_zones(&st, &source).await;
    }
    Ok(Json(json!({ "deleted": id })))
}

pub(super) async fn zone_start(Path(id): Path<String>, State(st): State<AppState>) -> Result<Json<ZoneView>, (StatusCode, String)> {
    zone_set_active(&st, &id, true).await
}

pub(super) async fn zone_stop(Path(id): Path<String>, State(st): State<AppState>) -> Result<Json<ZoneView>, (StatusCode, String)> {
    zone_set_active(&st, &id, false).await
}

/// Пуск/стоп зоны. Пуск: active=true и seq = next_seq (затем next_seq += 1 —
/// уникальность seq на API-слое, инвариант кражи в assignment). Идемпотентно:
/// повторный пуск активной зоны ничего не меняет. Стоп: active=false.
///
/// Проверка идемпотентности — и в предварительном чтении (быстрый путь без
/// лишней записи), и ВНУТРИ замыкания update_state: иначе два конкурентных
/// start (оба видят active=false) переназначили бы seq дважды (TOCTOU).
async fn zone_set_active(
    st: &AppState,
    id: &str,
    active: bool,
) -> Result<Json<ZoneView>, (StatusCode, String)> {
    let idempotent = {
        let store = st.store.lock().await;
        let zone = store
            .state()
            .zones
            .iter()
            .find(|z| z.id == id)
            .ok_or((StatusCode::NOT_FOUND, format!("зона {id} не найдена")))?;
        zone.active == active
    };
    if !idempotent {
        st.update_state(|s| {
            if let Some(z) = s.zones.iter_mut().find(|z| z.id == id) {
                if z.active == active {
                    return; // конкурентный вызов уже переключил — seq не трогаем
                }
                z.active = active;
                if active {
                    z.seq = s.next_seq;
                    s.next_seq += 1;
                }
            }
        })
        .await?;
    }
    zone_view_response(st, id).await
}


/// SetChannelMap колонки. Один источник — карта после микшера.
/// Несколько — карта на порт каждого источника, выход микшера сквозной.
/// Вид `source_channel_maps` не отдаёт: ключ карты — `ZoneSource::key()`,
/// порт — имя `feed_port_name` в карте портов. Нет ключа у вида — прямое стерео.
pub(super) fn zone_channel_cmd(
    zone: &Zone,
    member: &str,
    port_of: &HashMap<String, u16>,
    views: &[crate::inputs::InputView],
) -> CtlMsg {
    let sources = zone.zone_sources();
    if sources.len() < 2 {
        let map = zone.maps.get(member).copied().unwrap_or_default();
        return CtlMsg::SetChannelMap {
            map: crate::inputs::mask_disabled_outputs(map, views),
            branches: vec![],
        };
    }
    let fallback = zone.maps.get(member).copied().unwrap_or_default();
    let mut branches = Vec::new();
    for src in sources {
        let stored = zone
            .source_maps
            .get(member)
            .and_then(|by| by.get(&src.key()))
            .copied();
        let map = match &src {
            ZoneSource::Line(_) => stored.unwrap_or(fallback),
            ZoneSource::Feed { .. } => stored.unwrap_or_default(),
        };
        let port_key = match &src {
            ZoneSource::Line(id) => id.clone(),
            ZoneSource::Feed { kind, node_id } => crate::mix::feed_port_name(*kind, node_id, &zone.id),
        };
        let Some(&port) = port_of.get(&port_key) else { continue };
        branches.push(BranchChannelMap {
            port,
            map: crate::inputs::mask_disabled_outputs(map, views),
        });
    }
    branches.sort_by_key(|b| b.port);
    CtlMsg::SetChannelMap {
        map: crate::inputs::mask_disabled_outputs(ChannelMap::default(), views),
        branches,
    }
}

/// Запас колонки — `jb_ms` зоны, которая её сейчас держит. Нет владельца — 2.
pub(super) fn speaker_jb_ms(owners: &HashMap<String, String>, zones: &[Zone], id: &str) -> u32 {
    owners
        .get(id)
        .and_then(|zid| zones.iter().find(|z| z.id == *zid))
        .map(|z| z.jb_ms)
        .unwrap_or_else(default_jb_ms)
}

pub(super) fn mix_ports_for(reg: &Registry, online_tx: &[String], feed_names: &[String]) -> HashMap<String, u16> {
    let mut names: Vec<String> = online_tx.iter().filter_map(|id| reg.name_of(id)).collect();
    names.extend(feed_names.iter().cloned());
    let assigned = crate::mix::assign_mix_ports(&names);
    let mut out = HashMap::new();
    let mut mic_got = 0usize;
    for id in online_tx {
        let Some(name) = reg.name_of(id) else { continue };
        if let Some((_, port)) = assigned.iter().find(|(n, _)| n == &name) {
            out.insert(id.clone(), *port);
            mic_got += 1;
        }
    }
    let mut feed_got = 0usize;
    for name in feed_names {
        if let Some((_, port)) = assigned.iter().find(|(n, _)| n == name) {
            out.insert(name.clone(), *port);
            feed_got += 1;
        }
    }
    if mic_got != online_tx.len() || feed_got != feed_names.len() {
        tracing::warn!(
            have = mic_got + feed_got,
            want = online_tx.len() + feed_names.len(),
            "слоты микса кончились — часть источников не получит порт"
        );
    }
    out
}


/// Узлы, которым слать SetVirtualZones / SetSoloist / SetSendspin / SetFeeds:
/// микрофоны и хозяева видов. Пустой `sources` при старом `tx` — как `source_ids`.
fn zone_push_ids(zone: &Zone) -> Vec<String> {
    let mut ids: Vec<String> = zone.zone_sources().iter().map(|src| src.node_id().to_string()).collect();
    if ids.is_empty() {
        ids = zone.source_ids();
    }
    ids.sort();
    ids.dedup();
    ids
}

fn feed_enabled(meta: &NodeMeta, kind: FeedKind) -> bool {
    match kind {
        FeedKind::Spotify => meta.spotify,
        FeedKind::Sendspin => meta.sendspin,
        FeedKind::Virtual => meta.virtual_output,
    }
}

/// Зоны, где узел — хозяин этого вида и галочка включена. Микрофон сюда не входит.
fn hosted_zones(state: &MasterState, node_id: &str, kind: FeedKind) -> Vec<VirtualZone> {
    let Some(meta) = state.nodes.get(node_id) else {
        return Vec::new();
    };
    if !feed_enabled(meta, kind) {
        return Vec::new();
    }
    let mut zones = Vec::new();
    for zone in &state.zones {
        let hosts = zone.zone_sources().iter().any(|src| {
            matches!(src, ZoneSource::Feed { kind: got, node_id: id } if *got == kind && id == node_id)
        });
        if hosts {
            zones.push(VirtualZone {
                zone_id: zone.id.clone(),
                name: zone.name.clone(),
            });
        }
    }
    zones.sort_by(|a, b| a.zone_id.cmp(&b.zone_id));
    zones
}

pub(super) fn node_soloist_key_raw(raw: Option<&str>) -> Option<String> {
    let key = raw?.trim();
    if key.is_empty() { None } else { Some(key.to_string()) }
}

pub(super) fn soloist_cmd(state: &MasterState, node_id: &str) -> CtlMsg {
    let meta = state.nodes.get(node_id);
    let key = meta
        .filter(|n| n.spotify)
        .and_then(|n| node_soloist_key_raw(n.soloist_key.as_deref()));
    CtlMsg::SetSoloist {
        api_key: key.map(SecretString),
        zones: hosted_zones(state, node_id, FeedKind::Spotify),
    }
}

pub(super) fn sendspin_cmd(state: &MasterState, node_id: &str) -> CtlMsg {
    CtlMsg::SetSendspin {
        zones: hosted_zones(state, node_id, FeedKind::Sendspin),
    }
}

pub(super) fn virtual_zones_cmd(state: &MasterState, node_id: &str) -> CtlMsg {
    CtlMsg::SetVirtualZones {
        zones: hosted_zones(state, node_id, FeedKind::Virtual),
    }
}

pub(super) async fn push_virtual_zones(st: &AppState, node_id: &str) {
    let (zones, soloist, sendspin, snap) = {
        let store = st.store.lock().await;
        let state = store.state();
        (
            virtual_zones_cmd(state, node_id),
            soloist_cmd(state, node_id),
            sendspin_cmd(state, node_id),
            FeedSnap::from_state(state),
        )
    };
    let held = st.silence_holds.lock().await.clone();
    let reg = st.reg.lock().await;
    if reg.supports_virtual_output(node_id) {
        let _ = reg.send_cmd(node_id, zones);
        let _ = reg.send_cmd(node_id, soloist);
        let _ = reg.send_cmd(node_id, sendspin);
        let ports = stream_ports(&reg, &snap);
        let _ = reg.send_cmd(node_id, feeds_cmd(&snap, &reg, &ports, node_id, &held));
    }
}

#[derive(Clone, Copy)]
pub(super) struct FeedFlags {
    spotify: bool,
    sendspin: bool,
    virtual_output: bool,
}

pub(super) struct FeedSnap {
    pub(super) zones: Vec<Zone>,
    pub(super) flags: HashMap<String, FeedFlags>,
    pub(super) owners: HashMap<String, String>,
}

impl FeedSnap {
    pub(super) fn from_state(state: &MasterState) -> Self {
        Self {
            zones: state.zones.clone(),
            flags: feed_flags_of(state),
            owners: owner_ids(state),
        }
    }
}

pub(super) fn feed_flags_of(state: &MasterState) -> HashMap<String, FeedFlags> {
    state
        .nodes
        .iter()
        .map(|(id, meta)| {
            (
                id.clone(),
                FeedFlags {
                    spotify: meta.spotify,
                    sendspin: meta.sendspin,
                    virtual_output: meta.virtual_output,
                },
            )
        })
        .collect()
}

pub(super) fn feed_flag(flags: &HashMap<String, FeedFlags>, node_id: &str, kind: FeedKind) -> bool {
    let Some(flag) = flags.get(node_id) else {
        return false;
    };
    match kind {
        FeedKind::Spotify => flag.spotify,
        FeedKind::Sendspin => flag.sendspin,
        FeedKind::Virtual => flag.virtual_output,
    }
}

pub(super) fn node_online(online_tx: &[String], online_rx: &[String], id: &str) -> bool {
    online_tx.iter().any(|node| node == id) || online_rx.iter().any(|node| node == id)
}

pub(super) fn active_feed_names(
    zones: &[Zone],
    flags: &HashMap<String, FeedFlags>,
    online_tx: &[String],
    online_rx: &[String],
) -> Vec<String> {
    let mut names = Vec::new();
    for zone in zones {
        if !zone.active {
            continue;
        }
        for src in zone.zone_sources() {
            let ZoneSource::Feed { kind, node_id } = src else { continue };
            if !feed_flag(flags, &node_id, kind) || !node_online(online_tx, online_rx, &node_id) {
                continue;
            }
            names.push(crate::mix::feed_port_name(kind, &node_id, &zone.id));
        }
    }
    names.sort();
    names.dedup();
    names
}

pub(super) fn stream_ports(reg: &Registry, snap: &FeedSnap) -> HashMap<String, u16> {
    let online_tx = reg.online_tx();
    let online_rx = reg.online_rx();
    let names = active_feed_names(&snap.zones, &snap.flags, &online_tx, &online_rx);
    mix_ports_for(reg, &online_tx, &names)
}

fn feed_monitor(kind: FeedKind, zone_id: &str) -> String {
    match kind {
        FeedKind::Spotify => crate::soloist::monitor_name(zone_id),
        FeedKind::Sendspin => crate::sendspin::monitor_name(zone_id),
        FeedKind::Virtual => crate::virtual_output::monitor_name(zone_id),
    }
}

fn listener_endpoints(
    zone: &Zone,
    owners: &HashMap<String, String>,
    reg: &Registry,
    port: u16,
) -> Vec<Endpoint> {
    let mut endpoints = Vec::new();
    if !zone.active {
        return endpoints;
    }
    for member in &zone.members {
        if owners.get(member.as_str()) != Some(&zone.id) {
            continue;
        }
        if let Some(mut ep) = reg.rx_endpoint(member) {
            ep.port = port;
            endpoints.push(ep);
        }
    }
    endpoints.sort_by(|a, b| a.ip.cmp(&b.ip).then_with(|| a.port.cmp(&b.port)));
    endpoints.dedup_by(|a, b| a.ip == b.ip && a.port == b.port);
    endpoints
}

pub(super) fn feeds_cmd(
    snap: &FeedSnap,
    reg: &Registry,
    ports: &HashMap<String, u16>,
    node_id: &str,
    held: &HashSet<String>,
) -> CtlMsg {
    let mut feeds = Vec::new();
    for zone in &snap.zones {
        for src in zone.zone_sources() {
            let ZoneSource::Feed { kind, node_id: host } = src else { continue };
            if host != node_id || !feed_flag(&snap.flags, node_id, kind) {
                continue;
            }
            let name = crate::mix::feed_port_name(kind, node_id, &zone.id);
            // Холд гасит слушателей, хвост вида не снимает — как пустые mic endpoints.
            let endpoints = match ports.get(&name) {
                Some(&port) if zone.active && !held.contains(&zone.id) => {
                    listener_endpoints(zone, &snap.owners, reg, port)
                }
                _ => Vec::new(),
            };
            feeds.push(FeedSend {
                zone_id: zone.id.clone(),
                kind,
                monitor: feed_monitor(kind, &zone.id),
                endpoints,
            });
        }
    }
    feeds.sort_by(|a, b| a.zone_id.cmp(&b.zone_id).then(a.kind.as_str().cmp(b.kind.as_str())));
    CtlMsg::SetFeeds { feeds }
}

