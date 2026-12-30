//! Spotify Soloist: один процесс на зону передатчика с PipeWire.
//!
//! Имя в Spotify — «Zvucast: {зона}». Аудио идёт в свой скрытый кабель, не в
//! виртуальный выход апплета. Пока это устройство выбрано в Spotify
//! (`is_active`), зона читает только его монитор: line-in и трансляция с ПК
//! в эту зону не попадают. Пауза устройство не отпускает. Соседние зоны
//! того же передатчика остаются на своём источнике. Один ключ несёт один
//! играющий поток — это ограничение Spotify, второй процесс просто не активен.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use zproto::VirtualZone;

use crate::pw;
use crate::virtual_output::{self, cable_ready};

const DATA_ROOT: &str = "/var/lib/zvucast/soloist";
const CACHE_ROOT: &str = "/var/cache/zvucast/soloist";
const DEFAULT_VOLUME: u8 = 80;
/// Окно перед `playback_changed: playing`, в котором скачок громкости считается
/// отчётом PipeWire при открытии потока, а не действием пользователя.
const PLAY_START_JUMP_WINDOW: Duration = Duration::from_millis(750);
/// Окно защиты после отправки `set_volume` на старте воспроизведения, пока
/// Soloist и PipeWire подтверждают нужную громкость.
const SYNC_GUARD_WINDOW: Duration = Duration::from_millis(1500);

pub fn sink_name(zone_id: &str) -> String {
    format!("zvucast-spotify-{zone_id}")
}

pub fn monitor_name(zone_id: &str) -> String {
    format!("zvucast-spotify-{zone_id}-monitor")
}

/// Переопределение свойств `pw_stream` через `PIPEWIRE_PROPS` на процессе Soloist.
/// Убирает `media.role=Music` и даёт зоне собственный `application.name`,
/// чтобы громкость Spotify не пересекалась с десктопным Spotify, другими зонами
/// и ролью Music, и жёстко держит поток на скрытом синке этой зоны.
pub(crate) fn pipewire_props(zone_id: &str) -> String {
    let sink = sink_name(zone_id).replace(['"', '\\', '\n', '\r'], "");
    format!(
        "{{ application.name = \"{sink}\" node.name = \"{sink}-stream\" media.name = \"{sink}\" media.role = null state.restore-target = false node.dont-fallback = true node.dont-move = true }}"
    )
}

pub fn set_volume_frame(volume: u8) -> String {
    format!(
        r#"{{"type":"command","command":"set_volume","volume":{}}}"#,
        volume.min(100)
    )
}

fn volume_path(data_dir: &str) -> PathBuf {
    Path::new(data_dir).join("volume")
}

pub fn load_volume(path: &Path) -> u8 {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|text| text.trim().parse::<u8>().ok())
        .map(|v| v.min(100))
        .unwrap_or(DEFAULT_VOLUME)
}

pub fn save_volume(path: &Path, volume: u8) {
    let volume = volume.min(100);
    if let Some(parent) = path.parent() {
        if let Err(e) = std::fs::create_dir_all(parent) {
            tracing::warn!(%e, ?path, "soloist: не удалось создать каталог громкости");
            return;
        }
    }
    let tmp = path.with_extension("tmp");
    if let Err(e) = std::fs::write(&tmp, format!("{volume}\n")) {
        tracing::warn!(%e, ?tmp, "soloist: не удалось записать временный файл громкости");
        return;
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        tracing::warn!(%e, ?path, "soloist: не удалось сохранить файл громкости");
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct VolumeAction {
    pub save: Option<u8>,
    pub send_volume: Option<u8>,
}

/// Отслеживает громкость Soloist по событиям WebSocket, сохраняет её между
/// запусками и гасит сброс в 100%, который Soloist ловит из `SPA_PROP_channelVolumes`
/// при первом открытии `pw_stream` или после смены громкости на паузе.
pub struct VolumeTracker {
    volume: u8,
    playing: bool,
    last_played_volume: Option<u8>,
    need_sync_on_play: bool,
    last_idle_change: Option<(Instant, u8)>,
    guard_until: Option<Instant>,
    guard_resent: bool,
}

impl VolumeTracker {
    pub fn new(initial: u8) -> Self {
        Self {
            volume: initial.min(100),
            playing: false,
            last_played_volume: None,
            need_sync_on_play: true,
            last_idle_change: None,
            guard_until: None,
            guard_resent: false,
        }
    }

    pub fn volume(&self) -> u8 {
        self.volume
    }

    pub fn apply_event(&mut self, text: &str, now: Instant) -> VolumeAction {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
            return VolumeAction::default();
        };
        let mut action = VolumeAction::default();
        match value.get("type").and_then(|t| t.as_str()) {
            Some("volume_changed") => {
                if let Some(raw) = parse_json_volume(&value) {
                    self.on_volume_changed(raw, now, &mut action);
                }
            }
            Some("playback_changed") => {
                if let Some(status) = value.get("status").and_then(|v| v.as_str()) {
                    self.on_playing_flag(status == "playing", now, &mut action);
                }
            }
            Some("playback_state") => {
                let is_playing = value
                    .get("is_playing")
                    .and_then(|v| v.as_bool())
                    .or_else(|| {
                        value
                            .get("status")
                            .and_then(|v| v.as_str())
                            .map(|s| s == "playing")
                    });
                if let Some(playing) = is_playing {
                    self.on_playing_flag(playing, now, &mut action);
                }
                if let Some(raw) = parse_json_volume(&value) {
                    self.on_volume_changed(raw, now, &mut action);
                }
            }
            Some("device_changed") => {
                if value.get("is_active").and_then(|v| v.as_bool()) == Some(false) {
                    self.playing = false;
                    self.guard_until = None;
                    self.guard_resent = false;
                }
            }
            _ => {}
        }
        action
    }

    fn on_volume_changed(&mut self, raw: u8, now: Instant, action: &mut VolumeAction) {
        let vol = raw.min(100);
        if self.guard_until.is_some_and(|until| now < until) {
            if vol == self.volume {
                self.guard_until = None;
                self.guard_resent = false;
                self.need_sync_on_play = false;
                if self.playing {
                    self.last_played_volume = Some(vol);
                }
            } else if !self.guard_resent {
                self.guard_resent = true;
                action.send_volume = Some(self.volume);
            }
            return;
        }
        self.guard_until = None;
        self.guard_resent = false;
        if vol == self.volume {
            if self.playing {
                self.need_sync_on_play = false;
                self.last_played_volume = Some(vol);
            }
            return;
        }
        let prev = self.volume;
        self.volume = vol;
        if !self.playing {
            self.last_idle_change = Some((now, prev));
            self.need_sync_on_play = true;
        } else {
            self.last_idle_change = None;
            self.need_sync_on_play = false;
            self.last_played_volume = Some(vol);
        }
        action.save = Some(vol);
    }

    fn on_playing_flag(&mut self, now_playing: bool, now: Instant, action: &mut VolumeAction) {
        let started = now_playing && !self.playing;
        self.playing = now_playing;
        if !now_playing {
            self.guard_until = None;
            self.guard_resent = false;
            return;
        }
        if !started {
            return;
        }
        if let Some((at, prev)) = self.last_idle_change.take() {
            let pipewire_jump =
                self.volume == 100 || self.last_played_volume == Some(self.volume);
            if pipewire_jump && now.saturating_duration_since(at) <= PLAY_START_JUMP_WINDOW {
                self.volume = prev;
                self.need_sync_on_play = true;
                action.save = Some(prev);
            }
        }
        if self.need_sync_on_play {
            self.guard_until = Some(now + SYNC_GUARD_WINDOW);
            self.guard_resent = false;
            action.send_volume = Some(self.volume);
        } else {
            self.last_played_volume = Some(self.volume);
        }
    }
}

fn parse_json_volume(value: &serde_json::Value) -> Option<u8> {
    let field = value.get("volume")?;
    if let Some(n) = field.as_u64() {
        return Some(n.min(100) as u8);
    }
    let f = field.as_f64()?;
    if f.is_finite() && f >= 0.0 {
        Some(f.round().clamp(0.0, 100.0) as u8)
    } else {
        None
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PlayState {
    pub is_active: bool,
}

impl PlayState {
    /// `true`, если после этого события зона принадлежит Spotify.
    pub fn apply_event(&mut self, text: &str) -> bool {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
            return self.is_active;
        };
        match value.get("type").and_then(|t| t.as_str()) {
            Some("device_changed" | "auth_state" | "playback_state") => {
                if let Some(flag) = value.get("is_active").and_then(|v| v.as_bool()) {
                    self.is_active = flag;
                }
            }
            _ => {}
        }
        self.is_active
    }
}

struct Slot {
    zone_id: String,
    name: String,
    /// Интерфейс, с которым слот объявлен. Смена имени гасит слот.
    iface: String,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

/// Слот остаётся, пока интерфейс тот же и в списке есть зона с тем же id и именем.
/// `None` — активного интерфейса нет, объявление гасится.
pub(crate) fn keep_announcement(
    slot_zone: &str,
    slot_name: &str,
    slot_iface: &str,
    zones: &[VirtualZone],
    iface: Option<&str>,
) -> bool {
    let Some(iface) = iface else {
        return false;
    };
    iface == slot_iface
        && zones
            .iter()
            .any(|zone| zone.zone_id == slot_zone && zone.name == slot_name)
}

pub struct Receivers {
    slots: Vec<Slot>,
    active: Arc<Mutex<std::collections::BTreeSet<String>>>,
    key: Option<String>,
    /// Интерфейс, чей адрес Soloist объявляет в mDNS. Пусто — активного нет, слоты гасятся.
    iface: String,
}

impl Default for Receivers {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            active: Arc::new(Mutex::new(std::collections::BTreeSet::new())),
            key: None,
            iface: String::new(),
        }
    }
}

impl Drop for Receivers {
    fn drop(&mut self) {
        self.stop_all();
    }
}

impl Receivers {
    pub fn active_handle(&self) -> Arc<Mutex<std::collections::BTreeSet<String>>> {
        self.active.clone()
    }

    pub fn has_zones(&self) -> bool {
        !self.slots.is_empty()
    }

    pub fn set_iface(&mut self, iface: &str) {
        self.iface = iface.to_string();
    }

    pub fn sync(&mut self, api_key: Option<&str>, zones: &[VirtualZone]) {
        let Some(api_key) = api_key.filter(|k| !k.is_empty()) else {
            self.stop_all();
            return;
        };
        if self.key.as_deref() != Some(api_key) {
            self.stop_all();
            self.key = Some(api_key.to_string());
        }
        let key = self.key.clone().unwrap_or_default();
        // Пустая строка — активного интерфейса нет. Предикат гасит слоты, новые не поднимаются.
        let iface = (!self.iface.is_empty()).then_some(self.iface.as_str());
        let keep: Vec<bool> = self
            .slots
            .iter()
            .map(|slot| keep_announcement(&slot.zone_id, &slot.name, &slot.iface, zones, iface))
            .collect();
        let mut kept = Vec::new();
        for (slot, ok) in self.slots.drain(..).zip(keep) {
            if ok {
                kept.push(slot);
            } else {
                stop_slot(slot, &self.active);
            }
        }
        self.slots = kept;
        if iface.is_none() {
            return;
        }
        for zone in zones {
            if self.slots.iter().any(|slot| slot.zone_id == zone.zone_id) {
                continue;
            }
            self.slots.push(start_slot(
                zone,
                key.clone(),
                self.iface.clone(),
                self.active.clone(),
            ));
        }
    }

    fn stop_all(&mut self) {
        for slot in self.slots.drain(..) {
            stop_slot(slot, &self.active);
        }
        self.key = None;
        if let Ok(mut active) = self.active.lock() {
            active.clear();
        }
    }
}

fn start_slot(
    zone: &VirtualZone,
    key: String,
    iface: String,
    active: Arc<Mutex<std::collections::BTreeSet<String>>>,
) -> Slot {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_thread = stop.clone();
    let zone_id = zone.zone_id.clone();
    let name = zone.name.clone();
    let iface_slot = iface.clone();
    let thread = thread::Builder::new()
        .name(format!("soloist-{zone_id}"))
        .spawn(move || run_zone(zone_id, name, key, iface, active, stop_thread))
        .ok();
    Slot {
        zone_id: zone.zone_id.clone(),
        name: zone.name.clone(),
        iface: iface_slot,
        stop,
        thread,
    }
}

fn stop_slot(slot: Slot, active: &Mutex<std::collections::BTreeSet<String>>) {
    slot.stop.store(true, Ordering::Relaxed);
    if let Ok(mut set) = active.lock() {
        set.remove(&slot.zone_id);
    }
    if let Some(thread) = slot.thread {
        let _ = thread.join();
    }
    let _ = Command::new("pkill")
        .args(["-f", &format!("--data-dir {DATA_ROOT}/{}", slot.zone_id)])
        .status();
}

fn run_zone(
    zone_id: String,
    name: String,
    key: String,
    iface: String,
    active: Arc<Mutex<std::collections::BTreeSet<String>>>,
    stop: Arc<AtomicBool>,
) {
    let mut backoff = Duration::from_secs(1);
    let cable = loop {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        match ensure_cable(&zone_id) {
            Ok(child) => break child,
            Err(e) => {
                tracing::warn!("soloist кабель {zone_id}: {e:#}");
                sleep_stop(&stop, backoff);
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    };
    while !stop.load(Ordering::Relaxed) {
        let mut child = match spawn_soloist(&zone_id, &name, &key, &iface) {
            Ok(child) => child,
            Err(e) => {
                tracing::warn!("soloist {zone_id}: {e:#}");
                sleep_stop(&stop, backoff);
                backoff = (backoff * 2).min(Duration::from_secs(30));
                continue;
            }
        };
        let watch_stop = Arc::new(AtomicBool::new(false));
        let watch_flag = watch_stop.clone();
        let watch_id = zone_id.clone();
        let watch_active = active.clone();
        let watcher = thread::Builder::new()
            .name(format!("soloist-ws-{zone_id}"))
            .spawn(move || watch(&watch_id, &watch_active, &watch_flag))
            .ok();
        let status = loop {
            if stop.load(Ordering::Relaxed) {
                break None;
            }
            match child.try_wait() {
                Ok(Some(status)) => break Some(status),
                Ok(None) => thread::sleep(Duration::from_millis(200)),
                Err(_) => break None,
            }
        };
        watch_stop.store(true, Ordering::Relaxed);
        let _ = child.kill();
        let _ = child.wait();
        if let Some(watcher) = watcher {
            let _ = watcher.join();
        }
        if let Ok(mut set) = active.lock() {
            set.remove(&zone_id);
        }
        if stop.load(Ordering::Relaxed) {
            break;
        }
        if status.as_ref().is_some_and(|st| st.code() == Some(10)) {
            tracing::warn!("soloist: сборка протухла (код 10), нужен новый бинарь");
            break;
        }
        sleep_stop(&stop, backoff);
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
    drop(cable);
}

fn sleep_stop(stop: &AtomicBool, total: Duration) {
    let step = Duration::from_millis(200);
    let mut left = total;
    while left > Duration::ZERO && !stop.load(Ordering::Relaxed) {
        let slice = left.min(step);
        thread::sleep(slice);
        left = left.saturating_sub(slice);
    }
}

fn sink_props(zone_id: &str) -> String {
    virtual_output::null_sink_props(&sink_name(zone_id), "ZvucastSpotify", false)
}

fn ensure_cable(zone_id: &str) -> Result<Option<virtual_output::HeldSink>> {
    let sink = sink_name(zone_id);
    if pw::dump_text().ok().is_some_and(|dump| cable_ready(&dump, &sink)) {
        return Ok(None);
    }
    let mut child = virtual_output::spawn_null_sink(&sink_props(zone_id))
        .context("синк для soloist не запустился")?;
    for _ in 0..40 {
        if child.try_wait().ok().flatten().is_some() {
            anyhow::bail!("синк soloist завершился");
        }
        if pw::dump_text().ok().is_some_and(|dump| cable_ready(&dump, &sink)) {
            return Ok(Some(child));
        }
        thread::sleep(Duration::from_millis(50));
    }
    drop(child);
    anyhow::bail!("синк не создал {sink}")
}

const IFACE_SO: &str = "/usr/local/lib/zvucast-soloist-iface.so";

fn spawn_soloist(zone_id: &str, name: &str, key: &str, iface: &str) -> Result<Child> {
    let bin = std::path::Path::new("/usr/local/bin/soloist");
    if !bin.exists() {
        anyhow::bail!("нет /usr/local/bin/soloist");
    }
    let data = format!("{DATA_ROOT}/{zone_id}");
    let cache = format!("{CACHE_ROOT}/{zone_id}");
    std::fs::create_dir_all(&data)?;
    std::fs::create_dir_all(&cache)?;
    let label = format!("Zvucast: {}", name.replace(['"', '\n', '\r'], ""));
    let initial_volume = load_volume(&volume_path(&data));
    let mut cmd = Command::new(bin);
    cmd.arg("--device-name")
        .arg(label)
        .arg("--api-key")
        .arg(key)
        .arg("--pipewire-device")
        .arg(sink_name(zone_id))
        .arg("--data-dir")
        .arg(&data)
        .arg("--cache-dir")
        .arg(&cache)
        .arg("--ws")
        .arg("127.0.0.1:0")
        .arg("--initial-volume")
        .arg(initial_volume.to_string())
        .env("PIPEWIRE_PROPS", pipewire_props(zone_id))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let so = std::path::Path::new(IFACE_SO);
    if !iface.is_empty() && so.is_file() {
        cmd.env("ZV_IFACE", iface);
        cmd.env("LD_PRELOAD", IFACE_SO);
    }
    cmd.spawn().context("soloist не запустился")
}

fn watch(
    zone_id: &str,
    active: &Mutex<std::collections::BTreeSet<String>>,
    stop: &AtomicBool,
) {
    let data = format!("{DATA_ROOT}/{zone_id}");
    let vol_file = volume_path(&data);
    while !stop.load(Ordering::Relaxed) {
        let Some(port) = wait_port(&data, stop) else { return };
        let url = format!("ws://127.0.0.1:{port}");
        let mut socket = match tungstenite::connect(&url) {
            Ok((socket, _)) => socket,
            Err(_) => {
                thread::sleep(Duration::from_millis(300));
                continue;
            }
        };
        if let tungstenite::stream::MaybeTlsStream::Plain(tcp) = socket.get_mut() {
            let _ = tcp.set_read_timeout(Some(Duration::from_millis(400)));
        }
        let mut play = PlayState::default();
        let mut vol = VolumeTracker::new(load_volume(&vol_file));
        while !stop.load(Ordering::Relaxed) {
            match socket.read() {
                Ok(tungstenite::Message::Text(text)) => {
                    let owns = play.apply_event(&text);
                    set_active(active, zone_id, owns);
                    let action = vol.apply_event(&text, Instant::now());
                    if let Some(saved) = action.save {
                        save_volume(&vol_file, saved);
                    }
                    if let Some(target) = action.send_volume {
                        if socket
                            .send(tungstenite::Message::Text(set_volume_frame(target).into()))
                            .is_err()
                        {
                            break;
                        }
                    }
                }
                Ok(tungstenite::Message::Ping(payload)) => {
                    let _ = socket.send(tungstenite::Message::Pong(payload));
                }
                Ok(tungstenite::Message::Close(_)) => break,
                Err(tungstenite::Error::Io(err))
                    if err.kind() == ErrorKind::TimedOut || err.kind() == ErrorKind::WouldBlock =>
                {
                    continue;
                }
                Err(_) => break,
                _ => {}
            }
        }
        set_active(active, zone_id, false);
    }
}

fn wait_port(data: &str, stop: &AtomicBool) -> Option<u16> {
    let path = std::path::Path::new(data).join("ws.port");
    for _ in 0..50 {
        if stop.load(Ordering::Relaxed) {
            return None;
        }
        if let Ok(text) = std::fs::read_to_string(&path) {
            if let Ok(port) = text.trim().parse() {
                return Some(port);
            }
        }
        thread::sleep(Duration::from_millis(100));
    }
    None
}

fn set_active(active: &Mutex<std::collections::BTreeSet<String>>, zone_id: &str, owns: bool) {
    let Ok(mut set) = active.lock() else { return };
    if owns {
        set.insert(zone_id.to_string());
    } else {
        set.remove(zone_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod keep_announcement_tests {
        use super::*;

        #[test]
        fn announcement_restarts_when_the_iface_changes() {
            let zones = [zproto::VirtualZone {
                zone_id: "hall".into(),
                name: "Зал".into(),
            }];
            assert!(keep_announcement("hall", "Зал", "eth0", &zones, Some("eth0")));
            assert!(!keep_announcement(
                "hall",
                "Зал",
                "eth0",
                &zones,
                Some("wlan0")
            ));
            assert!(!keep_announcement("hall", "Зал", "eth0", &zones, None));
        }
    }

    #[test]
    fn spotify_owns_the_zone_while_the_device_is_selected() {
        let mut play = PlayState::default();
        assert!(!play.apply_event(r#"{"type":"auth_state","logged_in":true,"is_active":false}"#));
        assert!(play.apply_event(r#"{"type":"device_changed","is_active":true,"device_name":"Zvucast: Зал"}"#));
        assert!(play.apply_event(r#"{"type":"playback_changed","status":"paused"}"#));
        assert!(play.is_active, "пауза не отдаёт зону line-in");
        assert!(!play.apply_event(r#"{"type":"device_changed","is_active":false}"#));
    }

    #[test]
    fn spotify_sink_owns_its_quantum() {
        let props = sink_props("hall");
        assert!(props.contains("\"node.name\":\"zvucast-spotify-hall\""), "{props}");
        assert!(props.contains("\"node.force-quantum\":128"), "{props}");
        assert!(props.contains("\"node.virtual\":true"), "{props}");
        assert!(props.contains("\"state.restore-props\":false"), "{props}");
        assert!(!props.contains("lock-quantum"), "{props}");
        assert!(!props.contains("node.latency"), "{props}");
        assert!(!props.contains("priority.driver"), "{props}");
    }

    #[test]
    fn pipewire_props_isolate_soloist_per_zone_and_drop_music_role() {
        let props = pipewire_props("hall");
        assert!(props.contains("application.name = \"zvucast-spotify-hall\""), "{props}");
        assert!(props.contains("node.name = \"zvucast-spotify-hall-stream\""), "{props}");
        assert!(props.contains("media.name = \"zvucast-spotify-hall\""), "{props}");
        assert!(props.contains("media.role = null"), "{props}");
        assert!(props.contains("state.restore-target = false"), "{props}");
        assert!(props.contains("node.dont-fallback = true"), "{props}");
        assert!(props.contains("node.dont-move = true"), "{props}");
        assert!(!props.contains("state.restore-props = false"), "{props}");
    }

    #[test]
    fn saved_volume_roundtrips_and_clamps() {
        let dir = std::env::temp_dir().join(format!("zv-soloist-vol-{}", uuid::Uuid::new_v4()));
        let path = dir.join("volume");
        assert_eq!(load_volume(&path), DEFAULT_VOLUME);

        save_volume(&path, 35);
        assert_eq!(load_volume(&path), 35);

        save_volume(&path, 200);
        assert_eq!(load_volume(&path), 100);

        std::fs::write(&path, "bad").unwrap();
        assert_eq!(load_volume(&path), DEFAULT_VOLUME);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn volume_tracker_restores_saved_volume_after_stream_open_jump_to_100() {
        let t0 = Instant::now();
        let mut tracker = VolumeTracker::new(42);

        // PipeWire открыл поток с дефолтом 100% за 20 мс до playback_changed=playing.
        let jump = tracker.apply_event(r#"{"type":"volume_changed","volume":100}"#, t0);
        assert_eq!(jump.send_volume, None);
        let play = tracker.apply_event(
            r#"{"type":"playback_changed","status":"playing"}"#,
            t0 + Duration::from_millis(20),
        );
        assert_eq!(play, VolumeAction { save: Some(42), send_volume: Some(42) });
        assert_eq!(tracker.volume(), 42);

        // Подтверждение от Soloist снимает защитное окно.
        let ack = tracker.apply_event(
            r#"{"type":"volume_changed","volume":42}"#,
            t0 + Duration::from_millis(50),
        );
        assert_eq!(ack, VolumeAction::default());

        // Осознанное движение ползунка во время игры (включая 100%) сохраняется.
        let user = tracker.apply_event(
            r#"{"type":"volume_changed","volume":100}"#,
            t0 + Duration::from_millis(200),
        );
        assert_eq!(user, VolumeAction { save: Some(100), send_volume: None });
        assert_eq!(tracker.volume(), 100);
    }

    #[test]
    fn volume_tracker_applies_volume_changed_while_paused_when_playback_starts() {
        let t0 = Instant::now();
        let mut tracker = VolumeTracker::new(50);

        // Пользователь убавил громкость до 25 на паузе, затем через 2 секунды нажал Play.
        let idle = tracker.apply_event(r#"{"type":"volume_changed","volume":25}"#, t0);
        assert_eq!(idle, VolumeAction { save: Some(25), send_volume: None });

        // При старте воспроизведения playback_changed пришёл первым, а затем PipeWire
        // прислал старую громкость 50 — защитное окно возвращает 25 и не затирает файл.
        let play = tracker.apply_event(
            r#"{"type":"playback_changed","status":"playing"}"#,
            t0 + Duration::from_secs(2),
        );
        assert_eq!(play, VolumeAction { save: None, send_volume: Some(25) });

        let bounce = tracker.apply_event(
            r#"{"type":"volume_changed","volume":50}"#,
            t0 + Duration::from_secs(2) + Duration::from_millis(40),
        );
        assert_eq!(bounce, VolumeAction { save: None, send_volume: Some(25) });
        assert_eq!(tracker.volume(), 25);

        assert_eq!(
            set_volume_frame(25),
            r#"{"type":"command","command":"set_volume","volume":25}"#
        );
    }

    #[test]
    fn volume_tracker_keeps_rapid_user_change_right_before_play() {
        let t0 = Instant::now();
        let mut tracker = VolumeTracker::new(50);

        // Играли на 50, поставили на паузу.
        tracker.apply_event(r#"{"type":"playback_changed","status":"playing"}"#, t0);
        tracker.apply_event(
            r#"{"type":"volume_changed","volume":50}"#,
            t0 + Duration::from_millis(30),
        );
        tracker.apply_event(
            r#"{"type":"playback_changed","status":"paused"}"#,
            t0 + Duration::from_secs(1),
        );

        // Пользователь быстро убавил 50 -> 30 -> 25 и через 200 мс нажал Play.
        tracker.apply_event(
            r#"{"type":"volume_changed","volume":30}"#,
            t0 + Duration::from_secs(2),
        );
        tracker.apply_event(
            r#"{"type":"volume_changed","volume":25}"#,
            t0 + Duration::from_secs(2) + Duration::from_millis(100),
        );
        let play = tracker.apply_event(
            r#"{"type":"playback_changed","status":"playing"}"#,
            t0 + Duration::from_secs(2) + Duration::from_millis(300),
        );
        assert_eq!(play, VolumeAction { save: None, send_volume: Some(25) });
        assert_eq!(tracker.volume(), 25);
    }
}
