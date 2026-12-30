use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use zproto::{BranchChannelMap, ChanSel, ChannelMap, CtlMsg, Endpoint, FeedSend, ZoneEndpoints};

use crate::inputs::InputPref;
use crate::registry::{Registry, RegistryError};
use crate::silence::{
    amp_release_for, classify, fold_samples, source_has_music_channels, AmpFollow, Sample,
    SilenceBook, ZoneTick, AMP_RELEASE,
};
use crate::state::{
    assignment, owner_ids, owner_maps, zone_groups, State as MasterState, Zone, ZoneSource,
};

use super::zones::{
    active_feed_names, feed_flag, feed_flags_of, feeds_cmd, mix_ports_for, node_online,
    speaker_jb_ms, zone_channel_cmd, FeedFlags, FeedSnap,
};
use super::{AppState, PUSH_DEBOUNCE};

/// Фоновая задача: пушит SetEndpoints online tx-узлам по зонной модели и
/// держит «играющее множество» узлов — Start/Stop уходит по diff с прошлым
/// проходом. want_playing у агента ставится только явным Start (agent.rs,
/// PlayGate): без этого дифа пуск зоны давал бы тишину — SetEndpoints сам
/// пайплайн не запускает.
/// Триггеры — версия реестра (hello/offline/dscp) и `state_version`
/// (каждая мутация state: зоны/мета). Дебаунс PUSH_DEBOUNCE схлопывает
/// серию изменений в один проход.
///
/// Играющее множество: tx с НЕпустым assign (до холда тишины) и online-rx
/// из этого assign. Холд оставляет группу зоны с пустыми endpoints и не
/// шлёт Stop: захват жив. Тот же холд обнуляет endpoints вида в SetFeeds.
/// Порядок прохода: сначала SetEndpoints всем затронутым tx (дедуп по last_sent —
/// без изменений), затем Start вошедшим в множество и Stop выбывшим. Start
/// уходит и узлам со свежим hello из playing: reconnect внутри окна дебаунса
/// (offline+online схлопнулись в один проход) не даёт diff'а, а новый процесс
/// агента теряет want_playing — без Start молчал бы до смены раскладки.
/// После рестарта контроллера множество пусто → всем текущим играющим
/// уходит Start с первым пересчётом (спека §2: active переживает рестарт).
///
/// Для каждого online tx: SetEndpoints — группы `zone_groups`. В endpoints
/// зоны попадают её онлайн-колонки вне холда, на порту этого tx, дедуп по ip.
/// Колонке уходит SetMix: порты tx, в чьих группах она сейчас есть (включая
/// холд тишины — пакеты и так не идут, порт не дёргаем), и запас зоны-владельца
/// из `owners`. Нет владельца — 2. Колонка, которую держит более поздняя зона,
/// получает запас держателя, не каждой зоны, где она числится.
/// Пуш только если группы или dscp изменились. Пустой `zones` тоже шлётся:
/// это тишина, не multicast.
/// Свежий hello tx (регистрация или re-hello, виден по `hello_seqs` реестра)
/// даёт форс-пуш вне зависимости от изменения набора: новый процесс агента
/// после переподключения сам ничего о зонах не знает — в том числе при
/// reconnect внутри окна дебаунса.
///
/// Ошибки доставки Start/Stop (Offline/Closed/Full) — warn, узел считается
/// обработанным: бесконечного ретрая нет, Closed дополнительно ведёт в
/// mark_offline (как у send_node_cmd). Full — агент не читает канал: промах
/// доезжает с ближайшим изменением раскладки или re-hello узла. Рассинхрон
/// лечится следующим пересчётом: offline выпал из множества, re-hello вернёт
/// его — с Start.
///
/// Ручной Stop/Start по legacy-путях (/api/nodes/{name}/stop|start,
/// /api/stop-all) временен: пушер вернёт узлу играющее состояние при
/// ближайшем изменении раскладки (diff) или re-hello (fresh-hello Start).
pub fn spawn_silence_ticker(state: AppState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut book = SilenceBook::default();
        let mut amp_follow: HashMap<String, AmpFollow> = HashMap::new();
        let mut amp_sent: HashMap<String, bool> = HashMap::new();
        let mut amp_hello: HashMap<String, u64> = HashMap::new();
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tick.tick().await;
            let now = Instant::now();
            let (zones, targets, output_prefs, feed_flags) = {
                let store = state.store.lock().await;
                let st = store.state();
                let output_prefs: HashMap<String, Vec<InputPref>> = st
                    .nodes
                    .iter()
                    .map(|(id, n)| (id.clone(), n.outputs.clone()))
                    .collect();
                (st.zones.clone(), amp_targets(st), output_prefs, feed_flags_of(st))
            };
            let zone_by_id: HashMap<&str, &Zone> =
                zones.iter().map(|z| (z.id.as_str(), z)).collect();
            let mut ticks = Vec::new();
            let mut next_amp_drive: HashMap<String, bool> = HashMap::new();
            {
                let mut reg = state.reg.lock().await;
                let hello = reg.hello_seqs();
                for z in &zones {
                    let samples: Vec<Sample> = z
                        .zone_sources()
                        .iter()
                        .map(|src| {
                            let got = match src {
                                ZoneSource::Line(id) => reg.tx_sample(id, now),
                                ZoneSource::Feed { node_id, kind } => {
                                    reg.feed_sample(node_id, &z.id, *kind, now)
                                }
                            };
                            match got {
                                Some((age, playing, l, r)) => {
                                    classify(age, playing, l, r, z.silence_threshold_db)
                                }
                                None => Sample::NoData,
                            }
                        })
                        .collect();
                    let sample = fold_samples(&samples);
                    ticks.push(ZoneTick {
                        id: z.id.clone(),
                        active: z.active,
                        timeout: Duration::from_secs(z.silence_timeout_s),
                        sample,
                    });
                }
                let mut live: HashSet<String> = HashSet::new();
                for (id, zone_id) in &targets {
                    live.insert(id.clone());
                    let owner = zone_id
                        .as_deref()
                        .and_then(|zid| zone_by_id.get(zid).copied());
                    let prefs = output_prefs.get(id).map(Vec::as_slice).unwrap_or(&[]);
                    let music_at = owner.and_then(|z| {
                        speaker_music_at(&reg, z, id, prefs, &feed_flags, now)
                    });
                    let release = owner
                        .map(|z| amp_release_for(z.silence_timeout_s))
                        .unwrap_or(AMP_RELEASE);
                    let on = amp_follow
                        .entry(id.clone())
                        .or_default()
                        .step(now, music_at, release);
                    next_amp_drive.insert(id.clone(), on);
                    let fresh = amp_hello.get(id) != hello.get(id);
                    if amp_sent.get(id) == Some(&on) && !fresh {
                        continue;
                    }
                    match reg.send_cmd(id, CtlMsg::SetAmpDrive { on }) {
                        Ok(()) => {
                            amp_sent.insert(id.clone(), on);
                            tracing::info!(node = id, on, "усилитель по музыке источника");
                        }
                        Err(RegistryError::Closed) => {
                            amp_sent.remove(id);
                            reg.mark_offline(id);
                        }
                        Err(e) => tracing::warn!(node = id, "усилитель не доставлен: {e}"),
                    }
                }
                let gone: Vec<String> = amp_sent
                    .keys()
                    .filter(|id| !live.contains(*id))
                    .cloned()
                    .collect();
                for id in gone {
                    amp_follow.remove(&id);
                    if amp_sent.remove(&id) == Some(true) {
                        let _ = reg.send_cmd(&id, CtlMsg::SetAmpDrive { on: false });
                    }
                }
                amp_hello = hello;
            }
            *state.amp_drive.lock().await = next_amp_drive;
            let held = book.recompute(now, &ticks);
            let mut slot = state.silence_holds.lock().await;
            if *slot != held {
                *slot = held;
                drop(slot);
                state.state_version.send_modify(|v| *v += 1);
            }
        }
    })
}

/// Свежайшая метка телеметрии среди реально заведённых на колонку источников
/// зоны, где есть музыка (не тише порога) в слушаемых колонкой каналах.
/// Выключенный вид, заглушённый источник (`source_maps`/`maps`) и выключенные
/// выходы колонки исключаются. Состояние «Старт» в замер не входит.
fn speaker_music_at(
    reg: &Registry,
    zone: &Zone,
    member: &str,
    output_prefs: &[InputPref],
    feed_flags: &HashMap<String, FeedFlags>,
    now: Instant,
) -> Option<Instant> {
    if !zone.active {
        return None;
    }
    let sources: Vec<ZoneSource> = {
        let list = zone.zone_sources();
        if list.is_empty() {
            zone.source_ids().into_iter().map(ZoneSource::Line).collect()
        } else {
            list
        }
    };
    let found = reg.playback_outputs(member);
    let found = if found.is_empty() {
        crate::inputs::fallback_outputs()
    } else {
        found
    };
    let views = crate::inputs::merge_outputs(&found, output_prefs);
    let fallback = zone.maps.get(member).copied().unwrap_or_default();

    let mut freshest: Option<Instant> = None;
    for src in &sources {
        if let ZoneSource::Feed { node_id, kind } = src {
            if !feed_flag(feed_flags, node_id, *kind) {
                continue;
            }
        }
        let stored = zone
            .source_maps
            .get(member)
            .and_then(|by| by.get(&src.key()))
            .copied();
        let raw_map = match src {
            ZoneSource::Line(_) => stored.unwrap_or(fallback),
            ZoneSource::Feed { .. } => stored.unwrap_or_default(),
        };
        let map = crate::inputs::mask_disabled_outputs(raw_map, &views);
        let listen_l = map.out_l == Some(ChanSel::L) || map.out_r == Some(ChanSel::L);
        let listen_r = map.out_l == Some(ChanSel::R) || map.out_r == Some(ChanSel::R);
        if !listen_l && !listen_r {
            continue;
        }
        let got = match src {
            ZoneSource::Line(id) => reg.tx_sample_at(id, now),
            ZoneSource::Feed { node_id, kind } => reg.feed_sample_at(node_id, &zone.id, *kind, now),
        };
        if let Some((at, age, _started, rms_l, rms_r)) = got {
            if source_has_music_channels(
                age,
                rms_l,
                rms_r,
                zone.silence_threshold_db,
                listen_l,
                listen_r,
            ) {
                freshest = Some(match freshest {
                    Some(prev) => prev.max(at),
                    None => at,
                });
            }
        }
    }
    freshest
}

/// Колонки с линией усилителя и зона-владелец, если она активна.
fn amp_targets(state: &MasterState) -> Vec<(String, Option<String>)> {
    let owners = owner_ids(state);
    let mut out: Vec<(String, Option<String>)> = state
        .nodes
        .iter()
        .filter_map(|(id, node)| {
            node.amp_gpio.filter(|line| crate::amp::line_ok(*line))?;
            Some((id.clone(), owners.get(id).cloned()))
        })
        .collect();
    out.sort();
    out
}

pub fn spawn_endpoint_pusher(state: AppState) -> tokio::task::JoinHandle<()> {
    let _ticker = spawn_silence_ticker(state.clone());
    tokio::spawn(async move {
        let mut reg_rx = state.reg.lock().await.subscribe();
        let mut st_rx = state.state_version.subscribe();
        // Последний отправленный каждому tx набор: node_id → (dscp, endpoints).
        let mut last_sent: HashMap<String, (u8, Vec<ZoneEndpoints>)> = HashMap::new();
        // Последний непустой SetFeeds хозяину. Пустой уходит один раз, когда связи
        // кончились, и сразу забывается. Offline тоже стирает запись: re-hello шлёт заново.
        let mut last_feeds: HashMap<String, Vec<FeedSend>> = HashMap::new();
        // Последняя отправленная rx карта зоны-владельца. Выпавший из
        // owner_maps отсюда удаляется — следующий захват снова пушит.
        let mut last_maps: HashMap<String, (ChannelMap, Vec<BranchChannelMap>)> = HashMap::new();
        // Последний SetMix колонке: порты и запас владельца. Пустой набор
        // не шлётся, пока колонка ни разу не слушала: агент и так стартует с тишины.
        let mut last_mix: HashMap<String, (Vec<u16>, u32)> = HashMap::new();
        // Снапшот счётчиков hello прошлого прохода (node_id → hello_seq) —
        // база детекции re-hello: форс-пуш SetEndpoints tx и Start играющим.
        let mut prev_hello: HashMap<String, u64> = HashMap::new();
        // Играющее множество прошлого прохода (node_id) — база diff'а Start/Stop.
        let mut prev_playing: HashSet<String> = HashSet::new();
        loop {
            // Ждём первое изменение после прошлого прохода (любого триггера).
            tokio::select! {
                changed = reg_rx.changed() => if changed.is_err() { return; },
                changed = st_rx.changed() => if changed.is_err() { return; },
            }
            // Дебаунс: пока триггеры продолжают стрелять — продлеваем ожидание.
            loop {
                tokio::select! {
                    changed = reg_rx.changed() => if changed.is_err() { return; },
                    changed = st_rx.changed() => if changed.is_err() { return; },
                    _ = tokio::time::sleep(PUSH_DEBOUNCE) => break,
                }
            }
            // Снапшот state → раскладка и владельцы. Замки по одному:
            // store, затем холды, затем reg — никогда вместе.
            let (assign, groups_of, maps, owners, zones, dscp_of, output_prefs, feed_flags) = {
                let store = state.store.lock().await;
                let st = store.state();
                let dscp_of: HashMap<String, u8> = st
                    .nodes
                    .iter()
                    .filter_map(|(id, n)| n.dscp.map(|d| (id.clone(), d)))
                    .collect();
                let output_prefs: HashMap<String, Vec<crate::inputs::InputPref>> = st
                    .nodes
                    .iter()
                    .map(|(id, n)| (id.clone(), n.outputs.clone()))
                    .collect();
                (
                    assignment(st),
                    zone_groups(st),
                    owner_maps(st),
                    owner_ids(st),
                    st.zones.clone(),
                    dscp_of,
                    output_prefs,
                    feed_flags_of(st),
                )
            };
            let held = state.silence_holds.lock().await.clone();
            let dscp_global = state.dscp.load(Ordering::Relaxed);
            let mut reg = state.reg.lock().await;
            let online_tx = reg.online_tx();
            let online_rx = reg.online_rx();
            let hello_now = reg.hello_seqs();
            let feed_names = active_feed_names(&zones, &feed_flags, &online_tx, &online_rx);
            let tx_port = mix_ports_for(&reg, &online_tx, &feed_names);
            // Ушедшие в offline забываем: re-hello должен получить форс-пуш.
            last_sent.retain(|id, _| online_tx.iter().any(|t| t == id));
            last_feeds.retain(|id, _| node_online(&online_tx, &online_rx, id));
            // Играющее множество — по assign до холда: пустой endpoints_of
            // при живых слушателях это тишина, Stop не шлём.
            let mut playing: HashSet<String> = HashSet::new();
            for tx_id in &online_tx {
                let mut listeners: Vec<String> = Vec::new();
                for m in assign.get(tx_id).into_iter().flatten() {
                    if reg.rx_endpoint(m).is_some() {
                        listeners.push(m.clone());
                    }
                }
                if !listeners.is_empty() {
                    playing.insert(tx_id.clone());
                    playing.extend(listeners);
                }
                let mut zones: Vec<ZoneEndpoints> = Vec::new();
                for group in groups_of.get(tx_id).into_iter().flatten() {
                    let mut endpoints: Vec<Endpoint> = Vec::new();
                    if !held.contains(&group.zone_id) {
                        if let Some(&src_port) = tx_port.get(tx_id) {
                            for member in &group.members {
                                if let Some(mut ep) = reg.rx_endpoint(member) {
                                    ep.port = src_port;
                                    endpoints.push(ep);
                                }
                            }
                        }
                        endpoints.sort_by(|a, b| a.ip.cmp(&b.ip).then_with(|| a.port.cmp(&b.port)));
                        endpoints.dedup_by(|a, b| a.ip == b.ip && a.port == b.port);
                    }
                    zones.push(ZoneEndpoints {
                        zone_id: group.zone_id.clone(),
                        endpoints,
                    });
                }
                let dscp = dscp_of.get(tx_id).copied().unwrap_or(dscp_global);
                let changed = last_sent.get(tx_id) != Some(&(dscp, zones.clone()));
                // Форс-пуш по факту свежего hello (re-hello внутри окна дебаунса:
                // was_online ещё true, а новый процесс агента набора не знает).
                let fresh_hello = prev_hello.get(tx_id) != hello_now.get(tx_id);
                if !changed && !fresh_hello {
                    continue;
                }
                last_sent.insert(tx_id.clone(), (dscp, zones.clone()));
                match reg.send_cmd(tx_id, CtlMsg::SetEndpoints { zones, dscp }) {
                    Ok(()) => tracing::info!(tx = tx_id, dscp, "SetEndpoints отправлен tx-узлу"),
                    Err(RegistryError::Closed) => {
                        reg.mark_offline(tx_id);
                    }
                    Err(e) => {
                        tracing::warn!(tx = tx_id, "SetEndpoints не доставлен: {e}");
                    }
                }
            }
            // Зона только из вида не имеет микрофонного assign, и без этого
            // хозяин не получит Start, пока его не разбудит другая роль.
            for zone in &zones {
                if !zone.active {
                    continue;
                }
                let mut listeners = Vec::new();
                for member in &zone.members {
                    if owners.get(member) == Some(&zone.id) && reg.rx_endpoint(member).is_some() {
                        listeners.push(member.clone());
                    }
                }
                if listeners.is_empty() {
                    continue;
                }
                for src in zone.zone_sources() {
                    let ZoneSource::Feed { kind, node_id } = src else { continue };
                    if !feed_flag(&feed_flags, &node_id, kind) {
                        continue;
                    }
                    if !node_online(&online_tx, &online_rx, &node_id) {
                        continue;
                    }
                    playing.insert(node_id);
                    for listener in &listeners {
                        playing.insert(listener.clone());
                    }
                }
            }
            let snap = FeedSnap {
                zones: zones.clone(),
                flags: feed_flags.clone(),
                owners: owners.clone(),
            };
            let mut feed_hosts: Vec<String> = last_feeds.keys().cloned().collect();
            for zone in &zones {
                for src in zone.zone_sources() {
                    let ZoneSource::Feed { kind, node_id } = src else { continue };
                    if !feed_flag(&feed_flags, &node_id, kind) {
                        continue;
                    }
                    if !node_online(&online_tx, &online_rx, &node_id) {
                        continue;
                    }
                    if !feed_hosts.iter().any(|id| id == &node_id) {
                        feed_hosts.push(node_id);
                    }
                }
            }
            feed_hosts.sort();
            for id in &feed_hosts {
                if !reg.supports_virtual_output(id) && !last_feeds.contains_key(id) {
                    continue;
                }
                let CtlMsg::SetFeeds { feeds } = feeds_cmd(&snap, &reg, &tx_port, id, &held) else {
                    continue;
                };
                let fresh_hello = prev_hello.get(id) != hello_now.get(id);
                let known = last_feeds.get(id);
                if feeds.is_empty() && known.is_none() {
                    continue;
                }
                if known == Some(&feeds) && !fresh_hello {
                    continue;
                }
                if feeds.is_empty() {
                    last_feeds.remove(id);
                } else {
                    last_feeds.insert(id.clone(), feeds.clone());
                }
                match reg.send_cmd(id, CtlMsg::SetFeeds { feeds }) {
                    Ok(()) => tracing::info!(node = id, "SetFeeds отправлен хозяину"),
                    Err(RegistryError::Closed) => {
                        reg.mark_offline(id);
                    }
                    Err(e) => tracing::warn!(node = id, "SetFeeds не доставлен: {e}"),
                }
            }
            // Start/Stop по diff играющего множества — строго после SetEndpoints:
            // агент сначала получает актуальный набор, потом Start.
            // Start также уходит играющим со свежим hello: reconnect внутри
            // окна дебаунса (offline+online в одном проходе) не даёт diff'а,
            // а новый процесс агента потерял want_playing — без Start молчал
            // бы до изменения раскладки. Union с diff'ом, дедуп — HashSet.
            let mut to_start: HashSet<String> =
                playing.difference(&prev_playing).cloned().collect();
            for id in &playing {
                if prev_hello.get(id) != hello_now.get(id) {
                    to_start.insert(id.clone());
                }
            }
            let mut to_start: Vec<String> = to_start.into_iter().collect();
            to_start.sort();
            for id in &to_start {
                match reg.send_cmd(id, CtlMsg::Start) {
                    Ok(()) => tracing::info!(node = id, "Start отправлен (играющее множество)"),
                    Err(RegistryError::Closed) => {
                        reg.mark_offline(id);
                    }
                    Err(e) => tracing::warn!(node = id, "Start не доставлен: {e}"),
                }
            }
            let mut to_stop: Vec<String> = prev_playing.difference(&playing).cloned().collect();
            to_stop.sort();
            for id in &to_stop {
                match reg.send_cmd(id, CtlMsg::Stop) {
                    Ok(()) => tracing::info!(node = id, "Stop отправлен (играющее множество)"),
                    Err(RegistryError::Closed) => {
                        reg.mark_offline(id);
                    }
                    Err(e) => tracing::warn!(node = id, "Stop не доставлен: {e}"),
                }
            }
            // Карты — после блока Start/Stop, пока держим reg. Холд тишины
            // карту не меняет и этот проход не форсит: пуш, только если карта
            // отличается от last_maps или hello rx свежий. На пуске зоны rx
            // получает Start, затем SetChannelMap.
            last_maps.retain(|id, _| maps.contains_key(id));
            let mut map_ids: Vec<String> = maps.keys().cloned().collect();
            map_ids.sort();
            for id in &map_ids {
                if reg.rx_endpoint(id).is_none() {
                    continue;
                }
                let found = reg.playback_outputs(id);
                let found = if found.is_empty() {
                    crate::inputs::fallback_outputs()
                } else {
                    found
                };
                let views = crate::inputs::merge_outputs(
                    &found,
                    output_prefs.get(id).map(|p| p.as_slice()).unwrap_or(&[]),
                );
                let Some(zone) = owners.get(id).and_then(|zid| zones.iter().find(|z| &z.id == zid))
                else {
                    continue;
                };
                let CtlMsg::SetChannelMap { map, branches } =
                    zone_channel_cmd(zone, id, &tx_port, &views)
                else {
                    continue;
                };
                let fresh_hello = prev_hello.get(id) != hello_now.get(id);
                let sent = (map, branches.clone());
                if last_maps.get(id) == Some(&sent) && !fresh_hello {
                    continue;
                }
                last_maps.insert(id.clone(), sent);
                match reg.send_cmd(id, CtlMsg::SetChannelMap { map, branches }) {
                    Ok(()) => tracing::info!(node = id, "SetChannelMap отправлен владельцу"),
                    Err(RegistryError::Closed) => {
                        reg.mark_offline(id);
                    }
                    Err(e) => tracing::warn!(node = id, "SetChannelMap не доставлен: {e}"),
                }
            }
            // SetMix после Start и карты: тесты и агент сначала видят пуск.
            // Холд тишины членов не выкидывает — порт колонки тот же, пакетов нет.
            let mut heard: HashMap<String, Vec<u16>> = HashMap::new();
            for tx_id in &online_tx {
                let Some(&port) = tx_port.get(tx_id) else { continue };
                for group in groups_of.get(tx_id).into_iter().flatten() {
                    for member in &group.members {
                        if reg.rx_endpoint(member).is_none() {
                            continue;
                        }
                        let slots = heard.entry(member.clone()).or_default();
                        if !slots.contains(&port) {
                            slots.push(port);
                        }
                    }
                }
            }
            for zone in &zones {
                if !zone.active {
                    continue;
                }
                for src in zone.zone_sources() {
                    let ZoneSource::Feed { kind, node_id } = &src else { continue };
                    if !feed_flag(&feed_flags, node_id, *kind) {
                        continue;
                    }
                    let name = crate::mix::feed_port_name(*kind, node_id, &zone.id);
                    let Some(&port) = tx_port.get(&name) else { continue };
                    for member in &zone.members {
                        if owners.get(member) != Some(&zone.id) || reg.rx_endpoint(member).is_none() {
                            continue;
                        }
                        let slots = heard.entry(member.clone()).or_default();
                        if !slots.contains(&port) {
                            slots.push(port);
                        }
                    }
                }
            }
            for slots in heard.values_mut() {
                slots.sort();
            }
            last_mix.retain(|id, _| reg.rx_endpoint(id).is_some());
            for id in reg.online_rx() {
                let ports = heard.get(&id).cloned().unwrap_or_default();
                let jb_ms = speaker_jb_ms(&owners, &zones, &id);
                let fresh_hello = prev_hello.get(&id) != hello_now.get(&id);
                let changed = match last_mix.get(&id) {
                    Some((old_ports, old_jb)) => old_ports != &ports || *old_jb != jb_ms,
                    None => !ports.is_empty(),
                };
                if !changed && !(fresh_hello && !ports.is_empty()) {
                    continue;
                }
                last_mix.insert(id.clone(), (ports.clone(), jb_ms));
                match reg.send_cmd(&id, CtlMsg::SetMix { ports, jb_ms }) {
                    Ok(()) => tracing::info!(node = id, "SetMix отправлен"),
                    Err(RegistryError::Closed) => {
                        reg.mark_offline(&id);
                    }
                    Err(e) => tracing::warn!(node = id, "SetMix не доставлен: {e}"),
                }
            }
            prev_playing = playing;
            prev_hello = hello_now;
        }
    })
}

