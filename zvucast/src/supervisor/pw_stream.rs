//! Нативные PipeWire-потоки (`pw_stream`) для захвата и воспроизведения на
//! x86_64 и aarch64. Убирают промежуточные процессы `pw-record`/`pw-play`,
//! kernel pipes и лишнюю буферизацию `pw-cat`.

use std::io::{self, Read};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, Once};
use std::thread::JoinHandle;

use anyhow::{Context, Result};
use pipewire as pw;
use pw::properties::properties;
use pw::spa;
use spa::pod::Pod;

const RATE_HZ: u32 = 48_000;
const CHANNELS: u32 = 2;
const BYTES_PER_FRAME: usize = 4; // S16LE * 2ch

/// 64 КБ = 341 мс @ 48 кГц стерео S16LE. Степень двойки для битовой маски.
const RING_CAP: usize = 65_536;
const RING_MASK: usize = RING_CAP - 1;

fn init_pw() {
    static ONCE: Once = Once::new();
    ONCE.call_once(pw::init);
}

/// Lock-free SPSC кольцевой буфер байтов между потоком GStreamer (`appsink`)
/// и RT-коллбэком `pw_stream::process`. Без мьютексов и аллокаций в RT-потоке.
pub(super) struct SpscRing {
    buf: Box<[AtomicU8]>,
    head: AtomicUsize,
    tail: AtomicUsize,
}

impl SpscRing {
    pub(super) fn new() -> Self {
        let mut v = Vec::with_capacity(RING_CAP);
        for _ in 0..RING_CAP {
            v.push(AtomicU8::new(0));
        }
        Self {
            buf: v.into_boxed_slice(),
            head: AtomicUsize::new(0),
            tail: AtomicUsize::new(0),
        }
    }

    pub(super) fn len(&self) -> usize {
        let tail = self.tail.load(Ordering::Acquire);
        let head = self.head.load(Ordering::Acquire);
        tail.wrapping_sub(head)
    }

    pub(super) fn write(&self, src: &[u8]) -> usize {
        let tail = self.tail.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Acquire);
        let used = tail.wrapping_sub(head);
        let free = RING_CAP.saturating_sub(used);
        let n = src.len().min(free);
        for (i, &b) in src[..n].iter().enumerate() {
            self.buf[tail.wrapping_add(i) & RING_MASK].store(b, Ordering::Relaxed);
        }
        self.tail.store(tail.wrapping_add(n), Ordering::Release);
        n
    }

    pub(super) fn read(&self, dst: &mut [u8]) -> usize {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Acquire);
        let avail = tail.wrapping_sub(head);
        let n = dst.len().min(avail);
        for (i, slot) in dst[..n].iter_mut().enumerate() {
            *slot = self.buf[head.wrapping_add(i) & RING_MASK].load(Ordering::Relaxed);
        }
        self.head.store(head.wrapping_add(n), Ordering::Release);
        n
    }
}

fn s16le_stereo_pod() -> Vec<u8> {
    let mut audio_info = spa::param::audio::AudioInfoRaw::new();
    audio_info.set_format(spa::param::audio::AudioFormat::S16LE);
    audio_info.set_rate(RATE_HZ);
    audio_info.set_channels(CHANNELS);
    let mut position = [0; spa::param::audio::MAX_CHANNELS];
    position[0] = spa::sys::SPA_AUDIO_CHANNEL_FL;
    position[1] = spa::sys::SPA_AUDIO_CHANNEL_FR;
    audio_info.set_position(position);

    pw::spa::pod::serialize::PodSerializer::serialize(
        std::io::Cursor::new(Vec::new()),
        &pw::spa::pod::Value::Object(pw::spa::pod::Object {
            type_: spa::sys::SPA_TYPE_OBJECT_Format,
            id: spa::sys::SPA_PARAM_EnumFormat,
            properties: audio_info.into(),
        }),
    )
    .expect("serialize SPA_PARAM_EnumFormat")
    .0
    .into_inner()
}

/// Адаптер `Read` поверх канала чанков из RT-коллбэка PipeWire.
pub(super) struct CaptureReader {
    rx: mpsc::Receiver<Vec<u8>>,
    pending: Vec<u8>,
    pos: usize,
}

impl Read for CaptureReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        while self.pos >= self.pending.len() {
            match self.rx.recv() {
                Ok(buf) => {
                    self.pending = buf;
                    self.pos = 0;
                }
                Err(_) => return Ok(0),
            }
        }
        let avail = self.pending.len() - self.pos;
        let n = avail.min(out.len());
        out[..n].copy_from_slice(&self.pending[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// Нативный захват PipeWire (`pw_stream` в своём `MainLoop`).
pub(super) struct PwCapture {
    quit: Mutex<Option<pw::channel::Sender<()>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl PwCapture {
    pub(super) fn start(
        target: &str,
        capture_sink: bool,
        quantum: u32,
    ) -> Result<(Self, CaptureReader)> {
        let target_owned = target.to_string();
        let (data_tx, data_rx) = mpsc::sync_channel::<Vec<u8>>(32);
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<pw::channel::Sender<()>>>(1);

        let thread = std::thread::Builder::new()
            .name("zvucast-pw-cap".into())
            .spawn(move || {
                run_capture_loop(target_owned, capture_sink, quantum, data_tx, ready_tx);
            })
            .context("поток pw-capture")?;

        match ready_rx.recv() {
            Ok(Ok(quit_tx)) => Ok((
                Self {
                    quit: Mutex::new(Some(quit_tx)),
                    thread: Mutex::new(Some(thread)),
                },
                CaptureReader {
                    rx: data_rx,
                    pending: Vec::new(),
                    pos: 0,
                },
            )),
            Ok(Err(e)) => {
                let _ = thread.join();
                Err(e)
            }
            Err(_) => {
                let _ = thread.join();
                anyhow::bail!("pw-capture завершился до старта")
            }
        }
    }

    pub(super) fn shutdown(&self) {
        if let Ok(mut slot) = self.quit.lock() {
            if let Some(tx) = slot.take() {
                let _ = tx.send(());
            }
        }
        if let Ok(mut slot) = self.thread.lock() {
            if let Some(thread) = slot.take() {
                let _ = thread.join();
            }
        }
    }
}

impl Drop for PwCapture {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn capture_stream_props(
    node_name: &str,
    target: &str,
    capture_sink: bool,
    quantum: u32,
) -> pw::properties::PropertiesBox {
    let latency = format!("{quantum}/{RATE_HZ}");
    // Без `media.role` и с выключенным `state.restore-*`: WirePlumber иначе
    // подставляет сохранённую громкость чужой роли (например `Music`) или
    // самого потока, скрыто ослабляя сигнал поверх громкости устройства.
    let mut props = properties! {
        *pw::keys::MEDIA_TYPE => "Audio",
        *pw::keys::MEDIA_CATEGORY => "Capture",
        *pw::keys::APP_NAME => "zvucast",
        *pw::keys::NODE_NAME => node_name,
        *pw::keys::TARGET_OBJECT => target,
        *pw::keys::NODE_LATENCY => latency.as_str(),
        "node.dont-fallback" => "true",
        "node.dont-move" => "true",
        "state.restore-props" => "false",
        "state.restore-target" => "false",
    };
    if capture_sink {
        props.insert(*pw::keys::STREAM_CAPTURE_SINK, "true");
        props.insert(*pw::keys::NODE_PASSIVE, "true");
    }
    props
}

fn play_stream_props(target: &str, quantum: u32) -> pw::properties::PropertiesBox {
    let latency = format!("{quantum}/{RATE_HZ}");
    // Без `media.role` и с выключенным `state.restore-*`: поток воспроизведения
    // обязан оставаться на 1.0, а громкостью управляет только sink в веб-UI.
    properties! {
        *pw::keys::MEDIA_TYPE => "Audio",
        *pw::keys::MEDIA_CATEGORY => "Playback",
        *pw::keys::APP_NAME => "zvucast",
        *pw::keys::NODE_NAME => "zvucast-play",
        *pw::keys::TARGET_OBJECT => target,
        *pw::keys::NODE_LATENCY => latency.as_str(),
        "node.dont-fallback" => "true",
        "node.dont-move" => "true",
        "state.restore-props" => "false",
        "state.restore-target" => "false",
    }
}

fn run_capture_loop(
    target: String,
    capture_sink: bool,
    quantum: u32,
    data_tx: mpsc::SyncSender<Vec<u8>>,
    ready_tx: mpsc::SyncSender<Result<pw::channel::Sender<()>>>,
) {
    init_pw();
    let res: Result<()> = (|| {
        let mainloop = pw::main_loop::MainLoopRc::new(None)
            .map_err(|e| anyhow::anyhow!("pw mainloop: {e}"))?;
        let context = pw::context::ContextRc::new(&mainloop, None)
            .map_err(|e| anyhow::anyhow!("pw context: {e}"))?;
        let core = context
            .connect_rc(None)
            .map_err(|e| anyhow::anyhow!("pw connect: {e}"))?;

        let node_name = if capture_sink {
            "zvucast-feed-cap"
        } else {
            "zvucast-line-cap"
        };
        let props = capture_stream_props(node_name, &target, capture_sink, quantum);

        let stream = pw::stream::StreamBox::new(&core, node_name, props)
            .map_err(|e| anyhow::anyhow!("pw capture stream: {e}"))?;

        let ml_err = mainloop.clone();
        let _listener = stream
            .add_local_listener_with_user_data(data_tx)
            .state_changed(move |_, _, _old, new| {
                if let pw::stream::StreamState::Error(msg) = new {
                    tracing::warn!(%msg, "pw-capture: stream error");
                    ml_err.quit();
                }
            })
            .process(|stream, tx| {
                let Some(mut buffer) = stream.dequeue_buffer() else {
                    return;
                };
                let datas = buffer.datas_mut();
                if datas.is_empty() {
                    return;
                }
                let data = &mut datas[0];
                let chunk = data.chunk();
                let off = chunk.offset() as usize;
                let size = chunk.size() as usize;
                if size == 0 {
                    return;
                }
                if let Some(slice) = data.data() {
                    let end = off.saturating_add(size).min(slice.len());
                    if end > off {
                        let _ = tx.try_send(slice[off..end].to_vec());
                    }
                }
            })
            .register()
            .map_err(|e| anyhow::anyhow!("pw capture listener: {e}"))?;

        let pod_bytes = s16le_stereo_pod();
        let mut params = [Pod::from_bytes(&pod_bytes).context("capture pod")?];
        stream
            .connect(
                spa::utils::Direction::Input,
                None,
                pw::stream::StreamFlags::AUTOCONNECT
                    | pw::stream::StreamFlags::MAP_BUFFERS
                    | pw::stream::StreamFlags::RT_PROCESS,
                &mut params,
            )
            .map_err(|e| anyhow::anyhow!("pw capture connect: {e}"))?;

        let (quit_tx, quit_rx) = pw::channel::channel::<()>();
        let ml_quit = mainloop.clone();
        let _attached = quit_rx.attach(mainloop.loop_(), move |_| {
            ml_quit.quit();
        });

        let _ = ready_tx.send(Ok(quit_tx));
        mainloop.run();
        Ok(())
    })();
    if let Err(e) = res {
        let _ = ready_tx.send(Err(e));
    }
}

/// Нативное воспроизведение PipeWire (`pw_stream` + lock-free `SpscRing`).
pub(super) struct PwPlay {
    quit: Mutex<Option<pw::channel::Sender<()>>>,
    alive: Arc<AtomicBool>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl PwPlay {
    pub(super) fn start(target: &str, ring: Arc<SpscRing>, quantum: u32) -> Result<Self> {
        let target_owned = target.to_string();
        let alive = Arc::new(AtomicBool::new(true));
        let alive_thread = alive.clone();
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<pw::channel::Sender<()>>>(1);

        let thread = std::thread::Builder::new()
            .name("zvucast-pw-play".into())
            .spawn(move || {
                run_play_loop(target_owned, ring, quantum, alive_thread, ready_tx);
            })
            .context("поток pw-play")?;

        match ready_rx.recv() {
            Ok(Ok(quit_tx)) => Ok(Self {
                quit: Mutex::new(Some(quit_tx)),
                alive,
                thread: Mutex::new(Some(thread)),
            }),
            Ok(Err(e)) => {
                alive.store(false, Ordering::Relaxed);
                let _ = thread.join();
                Err(e)
            }
            Err(_) => {
                alive.store(false, Ordering::Relaxed);
                let _ = thread.join();
                anyhow::bail!("pw-play завершился до старта")
            }
        }
    }

    pub(super) fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Relaxed)
    }

    pub(super) fn shutdown(&self) {
        self.alive.store(false, Ordering::Relaxed);
        if let Ok(mut slot) = self.quit.lock() {
            if let Some(tx) = slot.take() {
                let _ = tx.send(());
            }
        }
        if let Ok(mut slot) = self.thread.lock() {
            if let Some(thread) = slot.take() {
                let _ = thread.join();
            }
        }
    }
}

impl Drop for PwPlay {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn run_play_loop(
    target: String,
    ring: Arc<SpscRing>,
    quantum: u32,
    alive: Arc<AtomicBool>,
    ready_tx: mpsc::SyncSender<Result<pw::channel::Sender<()>>>,
) {
    init_pw();
    let res: Result<()> = (|| {
        let mainloop = pw::main_loop::MainLoopRc::new(None)
            .map_err(|e| anyhow::anyhow!("pw mainloop: {e}"))?;
        let context = pw::context::ContextRc::new(&mainloop, None)
            .map_err(|e| anyhow::anyhow!("pw context: {e}"))?;
        let core = context
            .connect_rc(None)
            .map_err(|e| anyhow::anyhow!("pw connect: {e}"))?;

        let props = play_stream_props(&target, quantum);

        let stream = pw::stream::StreamBox::new(&core, "zvucast-play", props)
            .map_err(|e| anyhow::anyhow!("pw play stream: {e}"))?;

        let ml_err = mainloop.clone();
        let alive_err = alive.clone();
        let _listener = stream
            .add_local_listener_with_user_data(ring)
            .state_changed(move |_, _, _old, new| {
                if let pw::stream::StreamState::Error(msg) = new {
                    tracing::warn!(%msg, "pw-play: stream error");
                    alive_err.store(false, Ordering::Relaxed);
                    ml_err.quit();
                }
            })
            .process(move |stream, ring| {
                let Some(mut buffer) = stream.dequeue_buffer() else {
                    return;
                };
                let req = buffer.requested() as usize;
                let datas = buffer.datas_mut();
                if datas.is_empty() {
                    return;
                }
                let data = &mut datas[0];
                let written = if let Some(slice) = data.data() {
                    let max_frames = slice.len() / BYTES_PER_FRAME;
                    let n_frames = if req > 0 {
                        req.min(max_frames)
                    } else {
                        (quantum as usize).min(max_frames)
                    };
                    let want = n_frames * BYTES_PER_FRAME;
                    let got = ring.read(&mut slice[..want]);
                    if got < want {
                        slice[got..want].fill(0);
                    }
                    want
                } else {
                    0
                };
                let chunk = data.chunk_mut();
                *chunk.offset_mut() = 0;
                *chunk.stride_mut() = BYTES_PER_FRAME as i32;
                *chunk.size_mut() = written as u32;
            })
            .register()
            .map_err(|e| anyhow::anyhow!("pw play listener: {e}"))?;

        let pod_bytes = s16le_stereo_pod();
        let mut params = [Pod::from_bytes(&pod_bytes).context("play pod")?];
        stream
            .connect(
                spa::utils::Direction::Output,
                None,
                pw::stream::StreamFlags::AUTOCONNECT
                    | pw::stream::StreamFlags::MAP_BUFFERS
                    | pw::stream::StreamFlags::RT_PROCESS,
                &mut params,
            )
            .map_err(|e| anyhow::anyhow!("pw play connect: {e}"))?;

        let (quit_tx, quit_rx) = pw::channel::channel::<()>();
        let ml_quit = mainloop.clone();
        let _attached = quit_rx.attach(mainloop.loop_(), move |_| {
            ml_quit.quit();
        });

        let _ = ready_tx.send(Ok(quit_tx));
        mainloop.run();
        Ok(())
    })();
    if let Err(e) = res {
        let _ = ready_tx.send(Err(e));
    }
    alive.store(false, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spsc_ring_roundtrips_and_wraps_around() {
        let ring = SpscRing::new();
        assert_eq!(ring.len(), 0);
        let chunk: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
        let mut out = vec![0u8; 1024];
        // Прокручиваем больше RING_CAP, чтобы гарантированно пройти переполнение индекса.
        for _ in 0..80 {
            assert_eq!(ring.write(&chunk), chunk.len());
            assert_eq!(ring.len(), chunk.len());
            assert_eq!(ring.read(&mut out), chunk.len());
            assert_eq!(out, chunk);
            assert_eq!(ring.len(), 0);
        }
    }

    #[test]
    fn spsc_ring_caps_at_capacity_and_partial_read() {
        let ring = SpscRing::new();
        let big = vec![0x5Au8; RING_CAP + 128];
        assert_eq!(ring.write(&big), RING_CAP);
        assert_eq!(ring.len(), RING_CAP);
        assert_eq!(ring.write(&[1, 2, 3]), 0);
        let mut small = [0u8; 512];
        assert_eq!(ring.read(&mut small), 512);
        assert!(small.iter().all(|&b| b == 0x5A));
        assert_eq!(ring.len(), RING_CAP - 512);
    }

    #[test]
    fn capture_reader_streams_chunks_and_eof() {
        let (tx, rx) = mpsc::sync_channel(4);
        tx.send(vec![1, 2, 3, 4]).unwrap();
        tx.send(vec![5, 6]).unwrap();
        drop(tx);
        let mut reader = CaptureReader {
            rx,
            pending: Vec::new(),
            pos: 0,
        };
        let mut buf = [0u8; 3];
        assert_eq!(reader.read(&mut buf).unwrap(), 3);
        assert_eq!(buf, [1, 2, 3]);
        assert_eq!(reader.read(&mut buf).unwrap(), 1);
        assert_eq!(buf[0], 4);
        assert_eq!(reader.read(&mut buf).unwrap(), 2);
        assert_eq!(&buf[..2], &[5, 6]);
        assert_eq!(reader.read(&mut buf).unwrap(), 0);
    }

    #[test]
    fn format_pod_serializes_valid_bytes() {
        let bytes = s16le_stereo_pod();
        assert!(!bytes.is_empty());
        assert!(Pod::from_bytes(&bytes).is_some());
    }

    #[test]
    fn stream_props_omit_media_role_and_disable_wireplumber_restore() {
        init_pw();
        let play = play_stream_props("alsa_output.test", 128);
        assert_eq!(play.get(*pw::keys::MEDIA_ROLE), None);
        assert_eq!(play.get("state.restore-props"), Some("false"));
        assert_eq!(play.get("state.restore-target"), Some("false"));
        assert_eq!(play.get(*pw::keys::TARGET_OBJECT), Some("alsa_output.test"));
        assert_eq!(play.get(*pw::keys::NODE_LATENCY), Some("128/48000"));

        let feed = capture_stream_props("zvucast-feed-cap", "zvucast-sendspin-1", true, 128);
        assert_eq!(feed.get(*pw::keys::MEDIA_ROLE), None);
        assert_eq!(feed.get("state.restore-props"), Some("false"));
        assert_eq!(feed.get("state.restore-target"), Some("false"));
        assert_eq!(feed.get(*pw::keys::STREAM_CAPTURE_SINK), Some("true"));
        assert_eq!(feed.get(*pw::keys::NODE_PASSIVE), Some("true"));

        let line = capture_stream_props("zvucast-line-cap", "alsa_input.test", false, 128);
        assert_eq!(line.get(*pw::keys::MEDIA_ROLE), None);
        assert_eq!(line.get("state.restore-props"), Some("false"));
        assert_eq!(line.get("state.restore-target"), Some("false"));
        assert_eq!(line.get(*pw::keys::STREAM_CAPTURE_SINK), None);
    }

    #[test]
    #[ignore = "требует живую сессию PipeWire и ZVUCAST_TEST_SINK"]
    fn live_pipewire_play_and_capture_roundtrip() {
        let sink = std::env::var("ZVUCAST_TEST_SINK").expect("задайте ZVUCAST_TEST_SINK");
        let (cap, mut reader) = PwCapture::start(&sink, true, 128).expect("PwCapture::start");
        let ring = Arc::new(SpscRing::new());
        ring.write(&vec![0u8; 4096]);
        let play = PwPlay::start(&sink, ring.clone(), 128).expect("PwPlay::start");
        assert!(play.is_alive());

        // Ждём, пока RT-коллбэк PwPlay вычитает байты из кольца.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while ring.len() > 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(ring.len(), 0, "PwPlay не вычитал кольцо за 2с");

        // Читаем хотя бы один чанк из PwCapture (монитор того же синка).
        let mut buf = [0u8; 4096];
        let n = reader.read(&mut buf).expect("CaptureReader::read");
        eprintln!("live_pipewire_play_and_capture_roundtrip: captured {n} bytes");
        assert!(n > 0 && n % BYTES_PER_FRAME == 0, "ожидали кратное 4 байтам, получили {n}");

        play.shutdown();
        assert!(!play.is_alive());
        cap.shutdown();
    }
}
