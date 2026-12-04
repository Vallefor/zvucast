use std::io::Read;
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

/// Читает source кабеля отдельным процессом. pipewiresrc в агенте на этом
/// узле не забирает буферы: его цикл блокируется в set_state.
pub(super) struct MonitorCapture {
    stop: Arc<AtomicBool>,
    child: Mutex<Option<Child>>,
    thread: Mutex<Option<JoinHandle<()>>>,
    appsrc: gst::Element,
    program: String,
    args: Vec<String>,
}

impl MonitorCapture {
    pub(super) fn start(appsrc: gst::Element, node: &str) -> Result<Self> {
        Self::spawn(appsrc, "pw-record", source_capture_args(node))
    }

    /// Монитор своего синка. Цель — сам синк, `stream.capture.sink`.
    pub(super) fn start_feed(appsrc: gst::Element, monitor: &str) -> Result<Self> {
        Self::spawn(
            appsrc,
            "pw-record",
            crate::virtual_output::feed_capture_args(monitor),
        )
    }

    pub(super) fn spawn(appsrc: gst::Element, program: &str, args: Vec<String>) -> Result<Self> {
        let cap = Self {
            stop: Arc::new(AtomicBool::new(false)),
            child: Mutex::new(None),
            thread: Mutex::new(None),
            appsrc,
            program: program.to_string(),
            args,
        };
        cap.launch()?;
        Ok(cap)
    }

    /// Stop убивает процесс. Start вызывает это, когда пайплайн уже Playing:
    /// тот же appsrc и те же аргументы.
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
        let mut child = Command::new(&self.program)
            .args(&self.args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .with_context(|| format!("{} не запустился", self.program))?;
        let stdout = match child.stdout.take() {
            Some(stdout) => stdout,
            None => {
                let _ = child.kill();
                let _ = child.wait();
                anyhow::bail!("захват без stdout");
            }
        };
        let appsrc = match self.appsrc.clone().dynamic_cast::<gst_app::AppSrc>() {
            Ok(appsrc) => appsrc,
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                anyhow::bail!("cap не appsrc");
            }
        };
        let stop_thread = self.stop.clone();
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
        if let Ok(mut slot) = self.child.lock() {
            *slot = Some(child);
        }
        if let Ok(mut slot) = self.thread.lock() {
            *slot = Some(thread);
        }
        Ok(())
    }

    pub(super) fn shutdown(&self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Ok(mut slot) = self.child.lock() {
            if let Some(mut child) = slot.take() {
                let _ = child.kill();
                let _ = child.wait();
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


/// Просьба line-in, кадры. Граф этим не запирается. Захват фида
/// просит 240 и читает монитор своего синка. Чтение остаётся по 128 кадров:
/// кадр провода 5 мс собирается из этих кусков.
const CAPTURE_LATENCY: &str = "256";
/// Один read pw-record. Квант захвата больше, пайсер режет по 512 байт.
pub(super) const CAPTURE_BYTES: usize = 128 * 2 * 2;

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


/// Кадр на проводе. 5 мс, 240 отсчётов на канал, 960 байт. С RTP-заголовком
/// это меньше MTU 1400. Квант захвата остаётся 128: его копим, а не шлём.
pub(super) const FRAME_BYTES: usize = 240 * 2 * 2;
pub(super) const FRAME_NS: u64 = 5_000_000;
/// Дольше этого один слот не ждём. Труба захвата конечная.
const PACE_MAX_SLEEP: Duration = Duration::from_millis(10);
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
}

/// Запас метки впереди часов пайплайна, нс (16 мс).
pub(super) const CAPTURE_MAX_LEAD_NS: u64 = 16_000_000;

pub(super) enum CapturePush {
    In,
    /// Пайплайн в Null или ещё не дошёл до Playing. Захват должен пережить это.
    Flushing,
    Closed,
}

pub(super) fn push_capture_chunk(appsrc: &gst_app::AppSrc, raw: &[u8], pts: u64, dur_ns: u64) -> CapturePush {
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
    // Квант PipeWire — не кадр. Читаем по 128 кадров и копим. На провод уходит
    // кадр 5 мс. Пачку не размечаем одной меткой и не вычитываем в копилку
    // целиком: иначе каждый слот берёт бонус. За пробуждение — один квант и
    // не больше двух кадров. Срок впереди — ждём его, но не дольше 10 мс.
    // Срок позади дополнительно не спим: чтение кванта уже ждало звук, второй
    // сон уводит слот за 100 мс и шкала начинается заново на каждом кадре.
    // Старше 100 мс долг прощается. Метка — время прихода минус то, что ещё
    // лежит в копилке, и только вперёд. Дальше CAPTURE_MAX_LEAD_NS впереди
    // часов пайплайна кадр не ставим, ждём. Тишину в микшер не пишем.
    appsrc.set_property("do-timestamp", false);
    appsrc.set_property("max-buffers", 32u64);
    let mut raw = [0u8; CAPTURE_BYTES];
    let mut acc = Vec::<u8>::with_capacity(FRAME_BYTES * 4);
    let mut pacer = FeedPacer::new(FRAME_BYTES, Duration::from_nanos(FRAME_NS));
    let mut clock = PtsClock {
        base_ns: 0,
        samples: 0,
    };
    while !stop.load(Ordering::Relaxed) {
        if stdout.read_exact(&mut raw).is_err() {
            break;
        }
        acc.extend_from_slice(&raw);
        pacer.on_chunk(raw.len());
        let running = appsrc.current_running_time().map(|t| t.nseconds()).unwrap_or(0);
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
            let now_run = appsrc.current_running_time().map(|t| t.nseconds()).unwrap_or(0);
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
            match push_capture_chunk(&appsrc, &frame, pts, FRAME_NS) {
                CapturePush::In => {}
                CapturePush::Flushing => {
                    // Stop ставит Null раньше, чем гаснет процесс, а Start
                    // доводит Playing не мгновенно. Выход здесь оставлял
                    // виртуальную карту без pw-record до нового SetFeeds.
                    acc.clear();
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
