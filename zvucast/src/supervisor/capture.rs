use std::io::Read;
#[cfg(any(test, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;

pub(super) struct FeedCapture {
    pub(super) capture: MonitorCapture,
}

enum CaptureSpec {
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    Native {
        target: String,
        capture_sink: bool,
        quantum: u32,
    },
    #[cfg(any(test, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
    Subprocess {
        program: String,
        args: Vec<String>,
    },
}

enum CaptureHandle {
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    Native(super::pw_stream::PwCapture),
    #[cfg(any(test, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
    Subprocess(Child),
}

impl CaptureHandle {
    fn shutdown(self) {
        match self {
            #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
            Self::Native(pw) => pw.shutdown(),
            #[cfg(any(test, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
            Self::Subprocess(mut child) => {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

/// Читает PipeWire-узел напрямую через `pw_stream` (на x86_64/aarch64) или
/// через `pw-record` (на armv7, где в sysroot нет заголовков libpipewire).
pub(super) struct MonitorCapture {
    stop: Arc<AtomicBool>,
    handle: Mutex<Option<CaptureHandle>>,
    thread: Mutex<Option<JoinHandle<()>>>,
    appsrc: gst::Element,
    spec: CaptureSpec,
}

impl MonitorCapture {
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    pub(super) fn start(appsrc: gst::Element, node: &str) -> Result<Self> {
        Self::from_spec(
            appsrc,
            CaptureSpec::Native {
                target: node.to_string(),
                capture_sink: false,
                quantum: FRAME_FRAMES as u32,
            },
        )
    }

    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    pub(super) fn start(appsrc: gst::Element, node: &str) -> Result<Self> {
        Self::spawn(appsrc, "pw-record", source_capture_args(node))
    }

    /// Монитор своего синка. Цель — сам синк, `stream.capture.sink`.
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    pub(super) fn start_feed(appsrc: gst::Element, monitor: &str) -> Result<Self> {
        Self::from_spec(
            appsrc,
            CaptureSpec::Native {
                target: crate::virtual_output::feed_capture_target(monitor).to_string(),
                capture_sink: true,
                quantum: FRAME_FRAMES as u32,
            },
        )
    }

    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    pub(super) fn start_feed(appsrc: gst::Element, monitor: &str) -> Result<Self> {
        Self::spawn(
            appsrc,
            "pw-record",
            crate::virtual_output::feed_capture_args(monitor),
        )
    }

    #[cfg(any(test, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
    pub(super) fn spawn(appsrc: gst::Element, program: &str, args: Vec<String>) -> Result<Self> {
        Self::from_spec(
            appsrc,
            CaptureSpec::Subprocess {
                program: program.to_string(),
                args,
            },
        )
    }

    fn from_spec(appsrc: gst::Element, spec: CaptureSpec) -> Result<Self> {
        let cap = Self {
            stop: Arc::new(AtomicBool::new(false)),
            handle: Mutex::new(None),
            thread: Mutex::new(None),
            appsrc,
            spec,
        };
        cap.launch()?;
        Ok(cap)
    }

    /// Stop гасит захват. Start вызывает это, когда пайплайн уже Playing:
    /// тот же appsrc и те же параметры.
    pub(super) fn resume(&self) -> Result<()> {
        if self.is_running() {
            return Ok(());
        }
        self.shutdown();
        self.launch()
    }

    pub(super) fn is_running(&self) -> bool {
        self.thread
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().map(|thread| !thread.is_finished()))
            .unwrap_or(false)
    }

    fn launch(&self) -> Result<()> {
        self.stop.store(false, Ordering::SeqCst);
        let appsrc = self
            .appsrc
            .clone()
            .dynamic_cast::<gst_app::AppSrc>()
            .map_err(|_| anyhow::anyhow!("cap не appsrc"))?;
        let stop_thread = self.stop.clone();

        let (handle, thread) = match &self.spec {
            #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
            CaptureSpec::Native {
                target,
                capture_sink,
                quantum,
            } => {
                let (pw_cap, reader) =
                    super::pw_stream::PwCapture::start(target, *capture_sink, *quantum)?;
                tracing::info!(
                    target = %target,
                    capture_sink,
                    quantum,
                    "pw-capture: нативный поток запущен"
                );
                let thread = match std::thread::Builder::new()
                    .name("zvucast-capture".into())
                    .spawn(move || feed_capture(reader, appsrc, stop_thread))
                {
                    Ok(thread) => thread,
                    Err(e) => {
                        pw_cap.shutdown();
                        return Err(e).context("поток захвата");
                    }
                };
                (CaptureHandle::Native(pw_cap), thread)
            }
            #[cfg(any(test, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
            CaptureSpec::Subprocess { program, args } => {
                let mut child = Command::new(program)
                    .args(args)
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .spawn()
                    .with_context(|| format!("{program} не запустился"))?;
                let stdout = match child.stdout.take() {
                    Some(stdout) => stdout,
                    None => {
                        let _ = child.kill();
                        let _ = child.wait();
                        anyhow::bail!("захват без stdout");
                    }
                };
                let thread = match std::thread::Builder::new()
                    .name("zvucast-capture".into())
                    .spawn(move || feed_capture(stdout, appsrc, stop_thread))
                {
                    Ok(thread) => thread,
                    Err(e) => {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(e).context("поток захвата");
                    }
                };
                (CaptureHandle::Subprocess(child), thread)
            }
        };

        if let Ok(mut slot) = self.handle.lock() {
            *slot = Some(handle);
        }
        if let Ok(mut slot) = self.thread.lock() {
            *slot = Some(thread);
        }
        Ok(())
    }

    pub(super) fn shutdown(&self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Ok(mut slot) = self.handle.lock() {
            if let Some(handle) = slot.take() {
                handle.shutdown();
            }
        }
        if let Ok(mut slot) = self.thread.lock() {
            if let Some(thread) = slot.take() {
                let _ = thread.join();
            }
        }
    }
}

impl Drop for MonitorCapture {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Просьба line-in (fallback `pw-record`), кадры.
#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
const CAPTURE_LATENCY: &str = "128";
/// Один read захвата: 128 кадров стерео S16LE = 512 байт (ровно 1 кадр провода).
pub(super) const CAPTURE_BYTES: usize = FRAME_BYTES;

#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
pub(super) fn source_capture_args(node: &str) -> Vec<String> {
    [
        "--target",
        node,
        "--rate",
        "48000",
        "--channels",
        "2",
        "--format",
        "s16",
        "--latency",
        CAPTURE_LATENCY,
        "--raw",
        "-",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

/// Кадр на проводе: 128 отсчётов на канал (2.67 мс @ 48 кГц, 512 байт).
/// Ровно один период HiFiBerry DAC и квант виртуального синка; с RTP-заголовком
/// (524 байта) с запасом ниже MTU 1400.
pub(super) const FRAME_FRAMES: usize = 128;
pub(super) const FRAME_BYTES: usize = FRAME_FRAMES * 2 * 2;
pub(super) const FRAME_NS: u64 = 2_666_666;
/// Дольше этого один слот не ждём. Труба захвата конечная.
const PACE_MAX_SLEEP: Duration = Duration::from_millis(6);
/// Долг старше этого не отдаём пачкой. Срок слота начинается заново.
const PACE_REANCHOR: Duration = Duration::from_millis(100);

/// Что слот отдаёт на провод. Тишину в микшер не кладём: нули там и есть хрип.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PaceSlot {
    Wait,
    Frame,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PaceRelease {
    pub(super) slot: PaceSlot,
    /// Срок был старше [`PACE_REANCHOR`] и начался заново.
    pub(super) reanchored: bool,
}

/// Слоты по часам стены. Один кадр за слот. Второй кадр в том же слоте — только
/// если срок уже был и после этого кадра осталось больше последнего куска
/// захвата плюс ещё один кадр. Третьего нет. Первый кадр сессии бонус не берёт:
/// срок ещё не стоял, сразу ставится «сейчас плюс интервал».
pub(super) struct FeedPacer {
    due: Option<Instant>,
    interval: Duration,
    frame_len: usize,
    /// Последний увиденный кусок захвата, байт. Порог бонуса — он плюс кадр.
    max_chunk: usize,
    bonus_taken: bool,
}

impl FeedPacer {
    pub(super) fn new(frame_len: usize, interval: Duration) -> FeedPacer {
        FeedPacer {
            due: None,
            interval,
            frame_len,
            max_chunk: 0,
            bonus_taken: false,
        }
    }

    pub(super) fn on_chunk(&mut self, len: usize) {
        self.max_chunk = self.max_chunk.max(len);
    }

    pub(super) fn wake(&mut self) {
        self.bonus_taken = false;
    }

    pub(super) fn due(&self) -> Option<Instant> {
        self.due
    }

    pub(super) fn release(&mut self, now: Instant, queued: usize) -> PaceRelease {
        let mut reanchored = false;
        match self.due {
            Some(due) if due > now => {
                return PaceRelease {
                    slot: PaceSlot::Wait,
                    reanchored: false,
                };
            }
            Some(due) if now.duration_since(due) > PACE_REANCHOR => {
                reanchored = true;
                self.due = None;
            }
            Some(_) | None => {}
        }
        if queued < self.frame_len {
            return PaceRelease {
                slot: PaceSlot::Wait,
                reanchored,
            };
        }
        let left = queued - self.frame_len;
        // Бонус держит срок на месте. Пока срока не было, даже толстый хвост
        // уходит одним кадром: второй вызов в то же мгновение уже ждёт.
        let bonus = self.due.is_some()
            && !self.bonus_taken
            && left >= self.max_chunk.saturating_add(self.frame_len);
        self.due = match self.due {
            Some(due) if bonus => Some(due),
            other => Some(other.unwrap_or(now) + self.interval),
        };
        self.bonus_taken = bonus;
        PaceRelease {
            slot: PaceSlot::Frame,
            reanchored,
        }
    }
}

/// Метка кадра — якорь плюс число отсчётов. Якорь двигается только вперёд,
/// иначе уже отданный кадр получил бы ту же метку ещё раз.
pub(super) struct PtsClock {
    pub(super) base_ns: u64,
    pub(super) samples: usize,
}

impl PtsClock {
    pub(super) fn pts_ns(&self) -> u64 {
        const PER_SEC: usize = 48_000 * 2;
        self.base_ns + (self.samples as u64) * 1_000_000_000 / PER_SEC as u64
    }

    pub(super) fn advance(&mut self, interleaved: usize) {
        const PER_SEC: usize = 48_000 * 2;
        self.samples += interleaved;
        if self.samples >= PER_SEC {
            let secs = self.samples / PER_SEC;
            self.base_ns += secs as u64 * 1_000_000_000;
            self.samples -= secs * PER_SEC;
        }
    }

    pub(super) fn reanchor(&mut self, anchor_ns: u64) {
        if anchor_ns > self.pts_ns() {
            self.base_ns = anchor_ns;
            self.samples = 0;
        }
    }

    fn reset(&mut self) {
        self.base_ns = 0;
        self.samples = 0;
    }
}

/// Запас метки впереди часов пайплайна, нс (5 мс — ~2 кванта по 128 кадров).
pub(super) const CAPTURE_MAX_LEAD_NS: u64 = 5_000_000;

pub(super) enum CapturePush {
    In,
    /// Пайплайн в Null или ещё не дошёл до Playing. Захват должен пережить это.
    Flushing,
    Closed,
}

pub(super) fn push_capture_chunk(
    appsrc: &gst_app::AppSrc,
    raw: &[u8],
    pts: u64,
    dur_ns: u64,
) -> CapturePush {
    let mut gstbuf = match gst::Buffer::with_size(raw.len()) {
        Ok(buf) => buf,
        Err(_) => return CapturePush::Closed,
    };
    {
        let Some(gstbuf) = gstbuf.get_mut() else {
            return CapturePush::Closed;
        };
        {
            let Ok(mut map) = gstbuf.map_writable() else {
                return CapturePush::Closed;
            };
            map.as_mut().copy_from_slice(raw);
        }
        gstbuf.set_pts(gst::ClockTime::from_nseconds(pts));
        gstbuf.set_duration(gst::ClockTime::from_nseconds(dur_ns));
    }
    match appsrc.push_buffer(gstbuf) {
        Ok(_) => CapturePush::In,
        Err(gst::FlowError::Flushing) => CapturePush::Flushing,
        Err(_) => CapturePush::Closed,
    }
}

pub(super) fn feed_capture(
    mut stdout: impl Read,
    appsrc: gst_app::AppSrc,
    stop: Arc<AtomicBool>,
) {
    // Читаем куски по мере прихода (`read`, без блокирующего `read_exact` на
    // некратный размер) и режем на кадры по FRAME_BYTES (128 кадров, 2.67 мс).
    // Пока пайплайн не в Playing (`current_running_time() == None`), часы не
    // разгоняем — иначе на старте копится искусственное опережение PTS.
    appsrc.set_property("do-timestamp", false);
    appsrc.set_property("max-buffers", 16u64);
    let mut raw = [0u8; CAPTURE_BYTES];
    let mut acc = Vec::<u8>::with_capacity(FRAME_BYTES * 4);
    let mut pacer = FeedPacer::new(FRAME_BYTES, Duration::from_nanos(FRAME_NS));
    let mut clock = PtsClock {
        base_ns: 0,
        samples: 0,
    };
    while !stop.load(Ordering::Relaxed) {
        let n = match stdout.read(&mut raw) {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        let Some(running) = appsrc.current_running_time().map(|t| t.nseconds()) else {
            acc.clear();
            clock.reset();
            continue;
        };
        acc.extend_from_slice(&raw[..n]);
        pacer.on_chunk(n);
        let queued_frames = (acc.len() / 4) as u64;
        let anchor = running.saturating_sub(queued_frames * 1_000_000_000 / 48_000);
        clock.reanchor(anchor);
        pacer.wake();
        let mut sent_frames = 0u32;
        loop {
            let rel = pacer.release(Instant::now(), acc.len());
            if rel.reanchored {
                tracing::info!("захват фида: долг слота больше 100 мс, шкала заново");
            }
            if rel.slot != PaceSlot::Frame || acc.len() < FRAME_BYTES {
                break;
            }
            let mut frame = [0u8; FRAME_BYTES];
            frame.copy_from_slice(&acc[..FRAME_BYTES]);
            acc.drain(..FRAME_BYTES);
            let pts = clock.pts_ns();
            if let Some(now_run) = appsrc.current_running_time().map(|t| t.nseconds()) {
                if pts > now_run.saturating_add(CAPTURE_MAX_LEAD_NS) {
                    let wait = Duration::from_nanos(pts - now_run - CAPTURE_MAX_LEAD_NS);
                    if wait.as_nanos() >= 5_000_000 {
                        tracing::info!(
                            wait_ns = wait.as_nanos() as u64,
                            "захват фида: кусок ждал потолок метки"
                        );
                    }
                    std::thread::sleep(wait);
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                }
            }
            match push_capture_chunk(&appsrc, &frame, pts, FRAME_NS) {
                CapturePush::In => {}
                CapturePush::Flushing => {
                    // Stop ставит Null раньше, чем гаснет захват, а Start
                    // доводит Playing не мгновенно.
                    acc.clear();
                    clock.reset();
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(20));
                    break;
                }
                CapturePush::Closed => return,
            }
            clock.advance(FRAME_BYTES / 2);
            sent_frames += 1;
            if sent_frames >= 2 {
                break;
            }
        }
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let now = Instant::now();
        let wait = match pacer.due() {
            Some(due) if due > now => (due - now).min(PACE_MAX_SLEEP),
            _ => Duration::ZERO,
        };
        if !wait.is_zero() {
            std::thread::sleep(wait);
        }
    }
}
