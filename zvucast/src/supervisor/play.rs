use std::io::Write;
use std::os::fd::{AsFd, AsRawFd};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
#[cfg(test)]
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

use anyhow::{Context, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;

/// Воспроизведение отдельными pw-play: запасной sink или по процессу на узел.
/// pipewiresink в агенте этого не делает: в PAUSED он гасит поток, а ссылки
/// на выход остаются active, и часы колонок встают, пока жив процесс.
pub(super) struct DesktopPlay {
    stop: Arc<AtomicBool>,
    players: Vec<Arc<Mutex<Option<Child>>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl DesktopPlay {
    pub(super) fn start(appsink: gst::Element, route: crate::inputs::PlaybackRoute) -> Result<Self> {
        let appsink = appsink
            .dynamic_cast::<gst_app::AppSink>()
            .map_err(|_| anyhow::anyhow!("asink не appsink"))?;
        let stop = Arc::new(AtomicBool::new(false));
        let players = playback_slots(&route);
        let stop_thread = stop.clone();
        let players_thread = players.clone();
        let thread = std::thread::Builder::new()
            .name("zvucast-play".into())
            .spawn(move || play_desktop(appsink, players_thread, stop_thread, route))
            .context("поток воспроизведения")?;
        Ok(Self {
            stop,
            players,
            thread: Mutex::new(Some(thread)),
        })
    }

    pub(super) fn shutdown(&self) {
        self.stop.store(true, Ordering::Relaxed);
        for slot in &self.players {
            close_player(slot);
        }
        if let Ok(mut slot) = self.thread.lock() {
            if let Some(thread) = slot.take() {
                let _ = thread.join();
            }
        }
    }
}

impl Drop for DesktopPlay {
    fn drop(&mut self) {
        self.shutdown();
    }
}

pub(super) fn playback_slots(route: &crate::inputs::PlaybackRoute) -> Vec<Arc<Mutex<Option<Child>>>> {
    let count = match route {
        crate::inputs::PlaybackRoute::Fallback => 1,
        crate::inputs::PlaybackRoute::Nodes(names) => names.len(),
    };
    (0..count).map(|_| Arc::new(Mutex::new(None))).collect()
}

pub(super) fn play_desktop(
    appsink: gst_app::AppSink,
    players: Vec<Arc<Mutex<Option<Child>>>>,
    stop: Arc<AtomicBool>,
    route: crate::inputs::PlaybackRoute,
) {
    if let crate::inputs::PlaybackRoute::Nodes(names) = &route {
        if names.is_empty() {
            tracing::warn!("pw-play: выбранные выходы не совпали с живыми sink");
        }
    }
    let mut held: Option<Vec<u8>> = None;
    let mut held_done: Vec<bool> = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        if held.is_none() {
            let Some(sample) = appsink.try_pull_sample(gst::ClockTime::from_mseconds(200)) else {
                // Нет RTP — процесс не должен висеть suspended со ссылками.
                // В Null try_pull возвращается сразу, без паузы это был бы пустой цикл.
                for slot in &players {
                    close_player(slot);
                }
                std::thread::sleep(Duration::from_millis(50));
                continue;
            };
            let Some(buffer) = sample.buffer() else { continue };
            let Ok(map) = buffer.map_readable() else { continue };
            if map.is_empty() {
                continue;
            }
            held = Some(map.as_slice().to_vec());
            held_done = vec![false; players.len()];
        }
        let bytes = held.as_deref().unwrap_or(&[]);
        let mut waiting = false;
        match &route {
            crate::inputs::PlaybackRoute::Fallback => {
                if let Some(slot) = players.first() {
                    if !held_done.first().copied().unwrap_or(true) {
                        let fate = write_player(slot, bytes, None);
                        waiting = matches!(fate, PushFate::Early);
                        if !fate.alive() {
                            close_player(slot);
                        }
                        if !waiting {
                            held_done[0] = true;
                        }
                    }
                }
            }
            crate::inputs::PlaybackRoute::Nodes(names) => {
                for (index, (slot, name)) in players.iter().zip(names.iter()).enumerate() {
                    if held_done.get(index).copied().unwrap_or(true) {
                        continue;
                    }
                    let fate = write_player(slot, bytes, Some(name.as_str()));
                    let early = matches!(fate, PushFate::Early);
                    if !fate.alive() {
                        close_player(slot);
                    }
                    if early {
                        waiting = true;
                    } else {
                        held_done[index] = true;
                    }
                }
            }
        }
        if waiting && !stop.load(Ordering::Relaxed) {
            std::thread::sleep(PLAY_PIPE_WAIT);
            continue;
        }
        held = None;
    }
    for slot in &players {
        close_player(slot);
    }
}

/// Пишет буфер в stdin pw-play.
///
/// Мьютекс слота держится только на spawn и на дублирование дескриптора.
/// Запись идёт в клон, уже без guard: процесс, который перестал читать,
/// не блокирует остальные слоты и не мешает `DesktopPlay::shutdown` убить
/// его. `false` — процесс умер, слот надо закрыть. Полный пайп — не смерть:
/// лишний буфер сбрасывается, `pw-play` остаётся.
pub(super) fn write_player(slot: &Mutex<Option<Child>>, bytes: &[u8], sink_node: Option<&str>) -> PushFate {
    let owned = {
        let Ok(mut guard) = slot.lock() else {
            return PushFate::Dead;
        };
        if guard.is_none() {
            match spawn_player(sink_node) {
                Ok(child) => *guard = Some(child),
                Err(e) => {
                    tracing::warn!("pw-play: {e:#}");
                    return PushFate::Dead;
                }
            }
        }
        let Some(child) = guard.as_mut() else {
            return PushFate::Dead;
        };
        let Some(stdin) = child.stdin.as_ref() else {
            return PushFate::Dead;
        };
        match stdin.as_fd().try_clone_to_owned() {
            Ok(owned) => owned,
            Err(e) => {
                tracing::warn!("pw-play: stdin: {e}");
                return PushFate::Dead;
            }
        }
    };
    if let Err(e) = set_fd_nonblocking(&owned, true) {
        tracing::warn!("pw-play: stdin: {e}");
        return PushFate::Dead;
    }
    let pipe = std::fs::File::from(owned);
    probe_stdin_unlocked(slot);
    push_playback(pipe, bytes)
}

/// Можно ли положить весь кусок, не раздувая пайп сверх запаса.
///
/// `queued` уже не меньше запаса — кусок ждёт, даже если ядро примет его.
/// Выброс здесь и был щелчком. Свободного места меньше куска — тоже нельзя:
/// хвост разрежет каналы.
pub(super) fn playback_chunk_fits(queued: usize, free: usize, len: usize) -> bool {
    len > 0 && queued < play_pipe_bytes() && free >= len
}

/// Слот жив во всех ветках, кроме смерти процесса. Буфер мог не лечь,
/// только если пайп ядра не вмещает его целиком.
pub(super) fn push_playback(mut pipe: std::fs::File, bytes: &[u8]) -> PushFate {
    if bytes.is_empty() {
        return PushFate::Written;
    }
    if let Some((queued, free)) = pipe_room(&pipe) {
        if queued >= play_pipe_bytes() {
            return PushFate::Early;
        }
        if !playback_chunk_fits(queued, free, bytes.len()) {
            return PushFate::Dropped;
        }
    }
    match pipe.write_all(bytes) {
        Ok(()) => PushFate::Written,
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => PushFate::Blocked,
        Err(_) => PushFate::Dead,
    }
}

pub(super) enum PushFate {
    Written,
    Dropped,
    /// Запас пайпа уже набран. Байты не записаны, вызывающий повторит их.
    Early,
    Blocked,
    Dead,
}

impl PushFate {
    pub(super) fn alive(&self) -> bool {
        !matches!(self, PushFate::Dead)
    }
}

pub(super) fn pipe_room(fd: &impl AsFd) -> Option<(usize, usize)> {
    let mut queued = 0;
    let raw = fd.as_fd().as_raw_fd();
    let read = unsafe { libc::ioctl(raw, libc::FIONREAD, &mut queued) };
    if read == -1 || queued < 0 {
        return None;
    }
    let size = unsafe { libc::fcntl(raw, libc::F_GETPIPE_SZ) };
    if size <= 0 {
        return None;
    }
    Some((queued as usize, (size as usize).saturating_sub(queued as usize)))
}

pub(super) fn set_fd_nonblocking(fd: &impl std::os::fd::AsFd, nonblocking: bool) -> std::io::Result<()> {
    socket2::SockRef::from(fd).set_nonblocking(nonblocking)
}

/// В тестах проверяет, что слот уже отпущен, и может поставить запись на паузу.
fn probe_stdin_unlocked(_slot: &Mutex<Option<Child>>) {
    #[cfg(test)]
    {
        if STDIN_PROBE.with(|probe| probe.get()) {
            let _guard = _slot
                .try_lock()
                .expect("мьютекс слота занят на время записи в stdin");
            drop(_guard);
        }
        if let Some(pause) = STDIN_PAUSE.with(|pause| pause.take()) {
            let _ = pause.entered.send(());
            let _ = pause.release.recv();
        }
    }
}

#[cfg(test)]
pub(super) struct StdinPause {
    pub(super) entered: mpsc::Sender<()>,
    pub(super) release: mpsc::Receiver<()>,
}

#[cfg(test)]
thread_local! {
    pub(super) static STDIN_PROBE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub(super) static STDIN_PAUSE: std::cell::Cell<Option<StdinPause>> = const { std::cell::Cell::new(None) };
}

fn spawn_player(sink_node: Option<&str>) -> Result<Child> {
    let target = match sink_node {
        Some(name) => {
            if crate::inputs::is_virtual_sink_name(name) {
                anyhow::bail!("виртуальный sink не цель pw-play");
            }
            name.to_string()
        }
        None => crate::pipeline::desktop_playback_target().context("нет sink кроме zvucast")?,
    };
    let ms = configured_play_ms();
    let stock = play_stock_frames(ms);
    apply_device_stock(&target, stock);
    tracing::info!(
        ms,
        stock,
        quantum = PLAY_QUANTUM,
        target = %target,
        "pw-play: запас колонки"
    );
    let args = player_args(&target);
    Command::new("pw-play")
        .args(args.iter().map(String::as_str))
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .context("pw-play не запустился")
}

pub(super) fn close_player(slot: &Mutex<Option<Child>>) {
    let Ok(mut guard) = slot.lock() else { return };
    let Some(mut child) = guard.take() else { return };
    drop(child.stdin.take());
    let _ = child.kill();
    let _ = child.wait();
}


/// Запас проигрывателя по умолчанию, миллисекунды.
/// `ZVUCAST_PLAY_MS`: 40, 20 или 5, затем перезапуск агента.
/// Глубина кольца карты и потолок пайпа перед `pw-play`. Граф не заперт.
pub(super) const PLAY_MS_DEFAULT: u32 = 40;
/// Пауза, пока пайп перед `pw-play` уже держит запас. Кусок не выбрасываем.
const PLAY_PIPE_WAIT: Duration = Duration::from_millis(5);
const PLAY_MS_MAX: u32 = 200;
/// Период HiFiBerry. Кольцо карты считается этими квантами.
/// `pw-play` просит тот же размер у группы карты и не ставит замок.
const PLAY_QUANTUM: u32 = 128;
pub(super) const PLAY_LATENCY: &str = "128";

pub(super) fn play_ms(raw: Option<&str>) -> u32 {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return PLAY_MS_DEFAULT;
    };
    match raw.parse::<u32>() {
        Ok(ms) if ms >= 1 => ms.min(PLAY_MS_MAX),
        _ => PLAY_MS_DEFAULT,
    }
}

/// Миллисекунды в кадры при 48 кГц. 1 мс = 48 кадров.
pub(super) fn play_latency_frames(ms: u32) -> u32 {
    ms.saturating_mul(48)
}

/// Кадры в кольце карты: целое число квантов по 128.
/// 40 мс → 1920, это 15 квантов. Середина кванта округляется вверх.
pub(super) fn play_stock_frames(ms: u32) -> u32 {
    let frames = play_latency_frames(ms);
    let quanta = frames.saturating_add(PLAY_QUANTUM / 2) / PLAY_QUANTUM;
    quanta.max(1) * PLAY_QUANTUM
}

pub(super) fn player_args(target: &str) -> Vec<String> {
    [
        "--raw",
        "--rate",
        "48000",
        "--channels",
        "2",
        "--format",
        "s16",
        "--latency",
        PLAY_LATENCY,
        "--target",
        target,
        "-",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

/// `pw-cli ls Node`: строка `id N, type ...`, ниже `node.name = "..."`.
pub(super) fn node_id_from_list(text: &str, name: &str) -> Option<String> {
    let mut id = None;
    for line in text.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("id ") {
            id = rest.split_once(',').map(|(num, _)| num.trim().to_string());
            continue;
        }
        if let Some(rest) = line.strip_prefix("node.name = ") {
            if rest.trim().trim_matches('"') == name {
                return id;
            }
        }
    }
    None
}

/// Ставит запас в кольцо уже открытой карты. Файл WirePlumber задаёт то же
/// значение по умолчанию; ручка может его сменить без перезапуска PipeWire.
/// Ошибка не роняет плеер: без команды остаётся запас из файла.
fn apply_device_stock(node_name: &str, frames: u32) {
    let Ok(text) = crate::pw::pw_cli(&["ls", "Node"]) else {
        tracing::warn!(node = node_name, "запас колонки: pw-cli не ответил");
        return;
    };
    let Some(id) = node_id_from_list(&text, node_name) else {
        tracing::warn!(node = node_name, "запас колонки: узел не найден");
        return;
    };
    let param = format!("{{ params = [ \"api.alsa.headroom\" {frames} ] }}");
    match crate::pw::pw_cli(&["set-param", &id, "Props", &param]) {
        Ok(_) => tracing::info!(node = node_name, id, frames, "запас колонки: кольцо"),
        Err(e) => tracing::warn!(node = node_name, frames, "{e:#}"),
    }
}

fn configured_play_ms() -> u32 {
    play_ms(std::env::var("ZVUCAST_PLAY_MS").ok().as_deref())
}

/// Сколько звука держим в пайпе перед `pw-play`, стерео s16, 48 кГц.
/// Полный пайп ядра — десятки килобайт и сотни миллисекунд.
pub(super) fn play_pipe_bytes() -> usize {
    48_000 * 4 * configured_play_ms() as usize / 1_000
}

