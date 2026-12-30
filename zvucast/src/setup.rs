use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Output};
use zproto::{SetupIssue, SoloistState};

use crate::config::Backend;

pub const UNSUPPORTED_OS_DETAIL: &str = "unsupported-os";

const OS_RELEASE: &str = "/etc/os-release";
const AGENT_UNIT: &str = "/etc/systemd/system/zvucast-agent.service";
const AGENT_UNIT_DIR: &str = "/etc/systemd/system/zvucast-agent.service.d";
const LIMITS: &str = "/etc/security/limits.conf";
const ASOUND_CARDS: &str = "/proc/asound/cards";
const SOLOIST_BIN: &str = "/usr/local/bin/soloist";
const PW_CLI: &str = "/usr/bin/pw-cli";
const PW_DUMP: &str = "/usr/bin/pw-dump";
const WPCTL: &str = "/usr/bin/wpctl";
const PW_RECORD: &str = "/usr/bin/pw-record";
const PW_PLAY: &str = "/usr/bin/pw-play";
const QUANTUM_CONF: &str = "/etc/pipewire/pipewire.conf.d/99-zvucast-quantum.conf";
const LATENCY_CONF: &str = "/etc/wireplumber/wireplumber.conf.d/99-zvucast-latency.conf";

const GST_REQUIRED: &[&str] = &[
    "appsrc",
    "audiomixer",
    "udpsrc",
    "rtpjitterbuffer",
    "rtpL16pay",
    "level",
];

const QUANTUM_MARKS: &[&str] = &[
    "default.clock.rate = 48000",
    "default.clock.allowed-rates = [ 48000 ]",
];
/// Общее правило периода ALSA — нужно на любом PipeWire-узле.
const BASE_LATENCY_MARKS: &[&str] = &[
    "api.alsa.period-size = 128",
    "api.alsa.headroom = 0",
    "api.alsa.disable-batch = true",
];
const HEADPHONES_LATENCY_MARKS: &[&str] = &[
    "alsa.card_name = \"bcm2835 Headphones\"",
    "api.alsa.period-size = 1024",
    "api.alsa.headroom = 2048",
    "api.alsa.disable-batch = false",
];
const USB_CODEC_LATENCY_MARKS: &[&str] = &[
    "alsa.card_name = \"USB Audio CODEC\"",
    "api.alsa.period-size = 960",
    "api.alsa.period-num = 16",
    "api.alsa.headroom = 1920",
];

/// Контекст проверки: бэкенд, наличие роли передачи и активный интерфейс.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InspectCtx {
    pub backend: Backend,
    pub is_tx: bool,
    pub active_iface: Option<String>,
}

impl Default for InspectCtx {
    fn default() -> Self {
        Self {
            backend: Backend::PipeWire,
            is_tx: true,
            active_iface: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Family {
    Apt,
    Pacman,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cmd {
    pub code: Option<i32>,
    pub stdout: String,
}

pub trait Host: Sync {
    fn read_to_string(&self, path: &str) -> Option<String>;
    fn executable(&self, path: &str) -> bool;
    fn run(&self, secs: u64, program: &str, args: &[String]) -> Cmd;
    fn uname_m(&self) -> String;
    fn wireless_ifaces(&self) -> Vec<String>;
    /// `limits.conf` и `limits.d/*.conf` одним текстом. Каталога может не быть.
    fn limits_text(&self) -> String;
    /// Юнит агента и drop-in'ы `zvucast-agent.service.d/*.conf` одним текстом.
    fn agent_unit_text(&self) -> String {
        self.read_to_string(AGENT_UNIT).unwrap_or_default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetupSnapshot {
    pub setup: Vec<SetupIssue>,
    pub soloist: SoloistState,
    pub soloist_command: String,
    pub ready: bool,
}

impl SetupSnapshot {
    pub fn pending() -> Self {
        Self {
            setup: Vec::new(),
            soloist: SoloistState::Unknown,
            soloist_command: String::new(),
            ready: false,
        }
    }
}

pub struct SystemHost;

impl Host for SystemHost {
    fn read_to_string(&self, path: &str) -> Option<String> {
        match std::fs::read_to_string(path) {
            Ok(text) => Some(text),
            // Сокет PipeWire существует, но текстом не читается.
            Err(_) if std::path::Path::new(path).exists() => Some(String::new()),
            Err(_) => None,
        }
    }

    fn executable(&self, path: &str) -> bool {
        std::fs::metadata(path)
            .map(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
    }

    fn run(&self, secs: u64, program: &str, args: &[String]) -> Cmd {
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let argv = timeout_argv(secs, program, &refs);
        let mut command = Command::new(&argv[0]);
        command.args(&argv[1..]);
        match command.output() {
            Ok(output) => cmd_from_output(output),
            Err(_) => Cmd {
                code: None,
                stdout: String::new(),
            },
        }
    }

    fn uname_m(&self) -> String {
        self.run(2, "uname", &["-m".to_string()])
            .stdout
            .trim()
            .to_string()
    }

    fn wireless_ifaces(&self) -> Vec<String> {
        let mut names = Vec::new();
        let Ok(entries) = std::fs::read_dir("/sys/class/net") else {
            return names;
        };
        for entry in entries.flatten() {
            if entry.path().join("wireless").is_dir() {
                names.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        names.sort();
        names
    }

    fn limits_text(&self) -> String {
        read_conf_stack(self, LIMITS, "/etc/security/limits.d")
    }

    fn agent_unit_text(&self) -> String {
        read_conf_stack(self, AGENT_UNIT, AGENT_UNIT_DIR)
    }
}

fn read_conf_stack(host: &impl Host, base: &str, dropin_dir: &str) -> String {
    let mut chunks = Vec::new();
    if let Some(text) = host.read_to_string(base) {
        chunks.push(text);
    }
    let Ok(entries) = std::fs::read_dir(dropin_dir) else {
        return chunks.join("\n");
    };
    let mut paths: Vec<_> = entries.flatten().map(|entry| entry.path()).collect();
    paths.sort();
    for path in paths {
        if path.extension().and_then(|ext| ext.to_str()) != Some("conf") {
            continue;
        }
        let Some(path) = path.to_str() else {
            continue;
        };
        if let Some(text) = host.read_to_string(path) {
            chunks.push(text);
        }
    }
    chunks.join("\n")
}

fn cmd_from_output(output: Output) -> Cmd {
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    // timeout --signal=KILL: 124, либо 137 если процесс убит SIGKILL.
    let code = match output.status.code() {
        Some(124) | Some(137) | None => None,
        Some(code) => Some(code),
    };
    Cmd { code, stdout }
}

pub fn family_of(os_release: &str) -> Family {
    let id = os_field(os_release, "ID");
    let like = os_field(os_release, "ID_LIKE");
    let words: Vec<&str> = like.split_whitespace().collect();
    let apt = matches!(id.as_str(), "debian" | "ubuntu" | "raspbian")
        || words
            .iter()
            .any(|word| *word == "debian" || *word == "ubuntu");
    let pacman =
        matches!(id.as_str(), "arch" | "cachyos") || words.iter().any(|word| *word == "arch");
    match (apt, pacman) {
        (true, false) => Family::Apt,
        (false, true) => Family::Pacman,
        _ => Family::Other,
    }
}

fn os_field(text: &str, key: &str) -> String {
    for line in text.lines() {
        let Some((name, value)) = line.trim().split_once('=') else {
            continue;
        };
        if name == key {
            return unquote(value.trim());
        }
    }
    String::new()
}

fn unquote(value: &str) -> String {
    let bytes = value.as_bytes();
    if bytes.len() >= 2 {
        let open = bytes[0];
        let close = bytes[bytes.len() - 1];
        if (open == b'"' && close == b'"') || (open == b'\'' && close == b'\'') {
            return value[1..value.len() - 1].to_string();
        }
    }
    value.to_string()
}

pub fn audio_uid(unit_text: &str) -> u32 {
    const MARK: &str = "XDG_RUNTIME_DIR=/run/user/";
    for line in unit_text.lines().rev() {
        let trimmed = line.trim();
        if trimmed.starts_with('#') || trimmed.starts_with(';') {
            continue;
        }
        if let Some(at) = trimmed.rfind(MARK) {
            let rest = &trimmed[at + MARK.len()..];
            let token_len = rest.find(char::is_whitespace).unwrap_or(rest.len());
            let token = rest[..token_len].trim_matches(|ch: char| ch == '"' || ch == '\'');
            return token.parse().unwrap_or(1000);
        }
    }
    1000
}

pub fn soloist_arch(uname_m: &str) -> Option<&'static str> {
    match uname_m.trim() {
        "x86_64" => Some("x86_64"),
        "aarch64" => Some("arm64"),
        "armv7l" => Some("arm32"),
        _ => None,
    }
}

pub fn soloist_command(arch: &str) -> String {
    format!(
        "tmp=$(mktemp -d) && curl --fail --location --max-time 90 -o \"$tmp/soloist.tar.gz\" \"https://soloist-builds.spotifycdn.com/soloist_release_{arch}.tar.gz\" && tar -xzf \"$tmp/soloist.tar.gz\" -C \"$tmp\" && sudo install -m 755 \"$tmp/soloist\" /usr/local/bin/soloist && rm -rf \"$tmp\" && soloist --version"
    )
}

pub fn pipewire_command(
    family: Family,
    user: &str,
    uid: u32,
    include_pulse: bool,
) -> Option<String> {
    let services = if include_pulse {
        "pipewire.service pipewire-pulse.service wireplumber.service"
    } else {
        "pipewire.service wireplumber.service"
    };
    let tail = format!(
        "sudo loginctl enable-linger {user} && sudo systemctl start user@{uid}.service && sudo -u {user} XDG_RUNTIME_DIR=/run/user/{uid} DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/{uid}/bus systemctl --user enable --now {services}"
    );
    match family {
        Family::Apt => {
            let pkgs = if include_pulse {
                "pipewire pipewire-bin pipewire-pulse wireplumber"
            } else {
                "pipewire pipewire-bin wireplumber"
            };
            Some(format!("sudo apt-get install -y {pkgs} && {tail}"))
        }
        Family::Pacman => {
            let pkgs = if include_pulse {
                "pipewire pipewire-pulse wireplumber"
            } else {
                "pipewire wireplumber"
            };
            Some(format!("sudo pacman -S --needed --noconfirm {pkgs} && {tail}"))
        }
        Family::Other => None,
    }
}

pub fn gstreamer_command(family: Family) -> Option<String> {
    match family {
        Family::Apt => Some(
            "sudo apt-get install -y gstreamer1.0-tools gstreamer1.0-plugins-base gstreamer1.0-plugins-good"
                .to_string(),
        ),
        Family::Pacman => Some(
            "sudo pacman -S --needed --noconfirm gstreamer gst-plugins-base gst-plugins-good"
                .to_string(),
        ),
        Family::Other => None,
    }
}

pub fn linger_command(user: &str, uid: u32) -> String {
    format!("sudo loginctl enable-linger {user} && sudo systemctl start user@{uid}.service")
}

pub fn limits_command(user: &str) -> String {
    format!(
        "grep -q '@audio - rtprio 95' /etc/security/limits.conf || printf '%s\\n' '@audio - rtprio 95' '@audio - memlock unlimited' | sudo tee -a /etc/security/limits.conf; sudo usermod -aG audio {user}"
    )
}

pub fn wifi_command(family: Family, iface: &str, iw_missing: bool) -> Option<String> {
    let disable = format!(
        "sudo iw dev {iface} set power_save off && sudo mkdir -p /etc/NetworkManager/conf.d && printf '[connection]\\nwifi.powersave = 2\\n' | sudo tee /etc/NetworkManager/conf.d/wifi-powersave-off.conf >/dev/null"
    );
    if !iw_missing {
        return Some(disable);
    }
    match family {
        Family::Apt => Some(format!("sudo apt-get install -y iw && {disable}")),
        Family::Pacman => Some(format!(
            "sudo pacman -S --needed --noconfirm iw && {disable}"
        )),
        Family::Other => None,
    }
}

pub fn controller_command() -> &'static str {
    "sudo systemctl enable --now zvucast-controller"
}

const QUANTUM_BODY: &str = include_str!("../../deploy/pipewire/99-zvucast-quantum.conf");
const LATENCY_BODY: &str = include_str!("../../deploy/wireplumber/99-zvucast-latency.conf");

/// Пишет оба дропа и перезапускает пользовательский PipeWire.
/// Текст файлов — тот же, что кладёт установщик.
pub fn quantum_command(user: &str, uid: u32, include_pulse: bool) -> String {
    let services = if include_pulse {
        "pipewire.service pipewire-pulse.service wireplumber.service"
    } else {
        "pipewire.service wireplumber.service"
    };
    format!(
        "sudo mkdir -p -- /etc/pipewire/pipewire.conf.d /etc/wireplumber/wireplumber.conf.d\n\
         sudo tee -- /etc/pipewire/pipewire.conf.d/99-zvucast-quantum.conf >/dev/null <<'ZVUCAST_QUANTUM'\n\
         {quantum}\
         ZVUCAST_QUANTUM\n\
         sudo tee -- /etc/wireplumber/wireplumber.conf.d/99-zvucast-latency.conf >/dev/null <<'ZVUCAST_LATENCY'\n\
         {latency}\
         ZVUCAST_LATENCY\n\
         sudo -u {user} XDG_RUNTIME_DIR=/run/user/{uid} DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/{uid}/bus systemctl --user restart {services}",
        quantum = QUANTUM_BODY,
        latency = LATENCY_BODY,
    )
}

fn marks_ok(text: &str, marks: &[&str]) -> bool {
    marks.iter().all(|mark| text.contains(mark))
}

fn has_uncommented(text: &str, needle: &str) -> bool {
    text.lines()
        .map(str::trim_start)
        .any(|line| !line.starts_with('#') && line.contains(needle))
}

/// Проверяет, что в блоке правила `snd_rpi_hifiberry_dac` выставлен `api.alsa.period-size = 128`.
fn hifiberry_period_ok(latency: &str) -> bool {
    let Some(pos) = latency.find("alsa.card_name = \"snd_rpi_hifiberry_dac\"") else {
        return false;
    };
    let tail = &latency[pos..];
    let block = tail
        .find("alsa.card_name = \"USB Audio CODEC\"")
        .map_or(tail, |end| &tail[..end]);
    has_uncommented(block, "api.alsa.period-size = 128")
}

/// Дропы установщика на месте: 48 кГц без запирания кванта машины, базовое
/// правило ALSA 128/0/disable-batch и правила для карт, которые реально есть
/// в `/proc/asound/cards` этого узла.
fn quanta_ok(quantum: Option<&str>, latency: Option<&str>, cards: Option<&str>) -> bool {
    let (Some(quantum), Some(latency)) = (quantum, latency) else {
        return false;
    };
    if !marks_ok(quantum, QUANTUM_MARKS)
        || has_uncommented(quantum, "default.clock.quantum")
        || !marks_ok(latency, BASE_LATENCY_MARKS)
    {
        return false;
    }
    let Some(cards) = cards else {
        return true;
    };
    if cards.contains("bcm2835 Headphones") && !marks_ok(latency, HEADPHONES_LATENCY_MARKS) {
        return false;
    }
    if cards.contains("snd_rpi_hifiberry_dac") && !hifiberry_period_ok(latency) {
        return false;
    }
    if cards.contains("USB Audio CODEC") && !marks_ok(latency, USB_CODEC_LATENCY_MARKS) {
        return false;
    }
    true
}

fn needs_pw_cat(uname_m: &str) -> bool {
    !matches!(uname_m.trim(), "x86_64" | "aarch64")
}

fn wifi_targets(ifaces: &[String], active_iface: Option<&str>, host: &impl Host) -> Vec<String> {
    if let Some(active) = active_iface {
        if ifaces.iter().any(|iface| iface == active) {
            return vec![active.to_string()];
        }
        return Vec::new();
    }
    ifaces
        .iter()
        .filter(|iface| {
            let path = format!("/sys/class/net/{iface}/operstate");
            match host.read_to_string(&path) {
                Some(state) => state.trim() == "up",
                None => true,
            }
        })
        .cloned()
        .collect()
}

pub fn timeout_argv(secs: u64, program: &str, args: &[&str]) -> Vec<String> {
    let mut argv = Vec::with_capacity(4 + args.len());
    argv.push("timeout".to_string());
    argv.push("--signal=KILL".to_string());
    argv.push(secs.to_string());
    argv.push(program.to_string());
    argv.extend(args.iter().map(|arg| (*arg).to_string()));
    argv
}

pub fn inspect(host: &(impl Host + Sync)) -> SetupSnapshot {
    inspect_with(host, &InspectCtx::default())
}

pub fn inspect_with(host: &(impl Host + Sync), ctx: &InspectCtx) -> SetupSnapshot {
    let (os_release, unit_text, uname) = std::thread::scope(|scope| {
        let os = scope.spawn(|| host.read_to_string(OS_RELEASE).unwrap_or_default());
        let unit = scope.spawn(|| host.agent_unit_text());
        let uname = scope.spawn(|| host.uname_m());
        (
            os.join().expect("os-release"),
            unit.join().expect("unit"),
            uname.join().expect("uname"),
        )
    });

    let family = family_of(&os_release);
    let uid = audio_uid(&unit_text);
    let use_pipewire = ctx.backend == Backend::PipeWire;
    let check_pw_cat = use_pipewire && needs_pw_cat(&uname);
    let mut ifaces = host.wireless_ifaces();
    ifaces.sort();
    let wifi_ifaces = wifi_targets(&ifaces, ctx.active_iface.as_deref(), host);

    let probed = std::thread::scope(|scope| {
        let passwd = scope.spawn(|| host.run(2, "getent", &owned(&["passwd", &uid.to_string()])));
        let pipewire = scope.spawn(|| use_pipewire.then(|| user_service(host, uid, "pipewire")));
        let wireplumber =
            scope.spawn(|| use_pipewire.then(|| user_service(host, uid, "wireplumber")));
        let pulse = scope.spawn(|| {
            (use_pipewire && ctx.is_tx).then(|| user_service(host, uid, "pipewire-pulse"))
        });
        let pw_tools = scope.spawn(|| {
            !use_pipewire
                || (host.executable(PW_CLI)
                    && host.executable(PW_DUMP)
                    && host.executable(WPCTL))
        });
        let pw_cat = scope.spawn(|| {
            !check_pw_cat || (host.executable(PW_RECORD) && host.executable(PW_PLAY))
        });
        let gst: Vec<_> = GST_REQUIRED
            .iter()
            .map(|&elem| scope.spawn(move || host.run(2, "gst-inspect-1.0", &owned(&[elem]))))
            .collect();
        let linger = scope.spawn(|| {
            use_pipewire.then(|| {
                host.run(
                    2,
                    "loginctl",
                    &owned(&["show-user", &uid.to_string(), "-p", "Linger"]),
                )
            })
        });
        let socket = scope.spawn(|| {
            !use_pipewire
                || host
                    .read_to_string(&format!("/run/user/{uid}/pipewire-0"))
                    .is_some()
        });
        let quantum = scope.spawn(|| use_pipewire.then(|| host.read_to_string(QUANTUM_CONF)));
        let latency = scope.spawn(|| use_pipewire.then(|| host.read_to_string(LATENCY_CONF)));
        let cards = scope.spawn(|| use_pipewire.then(|| host.read_to_string(ASOUND_CARDS)));
        let limits = scope.spawn(|| host.limits_text());
        let enabled = scope.spawn(|| {
            host.run(
                2,
                "systemctl",
                &owned(&["is-enabled", "zvucast-controller"]),
            )
        });
        let active =
            scope.spawn(|| host.run(2, "systemctl", &owned(&["is-active", "zvucast-controller"])));
        let wifi: Vec<_> = wifi_ifaces
            .iter()
            .map(|iface| {
                let iface = iface.clone();
                scope.spawn(move || {
                    let cmd = host.run(2, "iw", &owned(&["dev", &iface, "get", "power_save"]));
                    (iface, cmd)
                })
            })
            .collect();
        let soloist = scope.spawn(|| {
            if host.executable(SOLOIST_BIN) {
                Some(host.run(3, "soloist", &owned(&["--version"])))
            } else {
                None
            }
        });

        Probes {
            passwd: passwd.join().expect("getent"),
            pipewire: pipewire.join().expect("pipewire"),
            wireplumber: wireplumber.join().expect("wireplumber"),
            pulse: pulse.join().expect("pipewire-pulse"),
            pw_tools: pw_tools.join().expect("pw-tools"),
            pw_cat: pw_cat.join().expect("pw-cat"),
            gst_ok: gst
                .into_iter()
                .all(|handle| handle.join().expect("gst").code == Some(0)),
            linger: linger.join().expect("linger"),
            socket: socket.join().expect("socket"),
            quantum: quantum.join().expect("quantum").flatten(),
            latency: latency.join().expect("latency").flatten(),
            cards: cards.join().expect("cards").flatten(),
            limits: limits.join().expect("limits"),
            enabled: enabled.join().expect("enabled"),
            active: active.join().expect("active"),
            wifi: wifi
                .into_iter()
                .map(|handle| handle.join().expect("wifi"))
                .collect(),
            soloist: soloist.join().expect("soloist"),
        }
    });

    let user = user_name(&probed.passwd, uid);
    let mut setup = Vec::new();
    let packages = pipewire_command(family, &user, uid, ctx.is_tx);
    if let Some(cmd) = probed.pipewire.as_ref() {
        if !is_running(cmd) {
            setup.push(pkg_issue("pipewire", packages.clone()));
        }
    }
    if let Some(cmd) = probed.wireplumber.as_ref() {
        if !is_running(cmd) {
            setup.push(pkg_issue("wireplumber", packages.clone()));
        }
    }
    if let Some(cmd) = probed.pulse.as_ref() {
        if !is_running(cmd) {
            setup.push(pkg_issue("pipewire-pulse", packages.clone()));
        }
    }
    if !probed.pw_tools {
        setup.push(pkg_issue("pw-tools", packages.clone()));
    }
    if !probed.pw_cat {
        setup.push(pkg_issue("pw-cat", packages.clone()));
    }
    if !probed.gst_ok {
        setup.push(pkg_issue("gstreamer", gstreamer_command(family)));
    }
    if let Some(linger) = probed.linger.as_ref() {
        if !linger.stdout.contains("Linger=yes") {
            setup.push(issue("linger", linger_command(&user, uid)));
        }
    }
    if !probed.socket {
        setup.push(pkg_issue("pipewire-socket", packages));
    }
    if use_pipewire
        && !quanta_ok(
            probed.quantum.as_deref(),
            probed.latency.as_deref(),
            probed.cards.as_deref(),
        )
    {
        setup.push(issue(
            "pipewire-quantum",
            quantum_command(&user, uid, ctx.is_tx),
        ));
    }
    if !audio_rtprio_ok(&probed.limits) {
        setup.push(issue("rt-limits", limits_command(&user)));
    }
    for (iface, cmd) in probed.wifi {
        let iw_missing = cmd.code == Some(127);
        if iw_missing || cmd.stdout.contains("on") {
            let mut item = pkg_issue("wifi-powersave", wifi_command(family, &iface, iw_missing));
            if item.detail.is_empty() {
                item.detail = iface;
            }
            setup.push(item);
        }
    }
    if probed.enabled.stdout.trim() == "enabled" && !is_running(&probed.active) {
        setup.push(issue("controller", controller_command().to_string()));
    }

    let soloist = match probed.soloist {
        None => SoloistState::Missing,
        Some(cmd) => match cmd.code {
            Some(0) => SoloistState::Ok,
            Some(10) => SoloistState::Expired,
            _ => SoloistState::Failed,
        },
    };
    let soloist_command = soloist_arch(&uname)
        .map(soloist_command)
        .unwrap_or_default();

    SetupSnapshot {
        setup,
        soloist,
        soloist_command,
        ready: true,
    }
}

struct Probes {
    passwd: Cmd,
    pipewire: Option<Cmd>,
    wireplumber: Option<Cmd>,
    pulse: Option<Cmd>,
    pw_tools: bool,
    pw_cat: bool,
    gst_ok: bool,
    linger: Option<Cmd>,
    socket: bool,
    quantum: Option<String>,
    latency: Option<String>,
    cards: Option<String>,
    limits: String,
    enabled: Cmd,
    active: Cmd,
    wifi: Vec<(String, Cmd)>,
    soloist: Option<Cmd>,
}

fn owned(args: &[&str]) -> Vec<String> {
    args.iter().map(|arg| (*arg).to_string()).collect()
}

/// С 257 systemd не пускает root в чужой user bus через `XDG_RUNTIME_DIR`:
/// «Operation not permitted». Менеджер этого uid открывается как
/// `systemctl --machine=<uid>@ --user`.
fn user_service(host: &impl Host, uid: u32, service: &str) -> Cmd {
    let machine = format!("--machine={uid}@");
    host.run(
        2,
        "systemctl",
        &owned(&[&machine, "--user", "is-active", service]),
    )
}

/// `@audio` или `@pipewire` с rtprio не ниже 95. Строка может лежать в `limits.d`,
/// значение может быть выше 95: на CachyOS это `@audio - rtprio 99` или
/// `@pipewire - rtprio 95`.
fn audio_rtprio_ok(text: &str) -> bool {
    text.lines().any(|line| {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            return false;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 4 || !matches!(parts[0], "@audio" | "@pipewire") || parts[2] != "rtprio" {
            return false;
        }
        if !matches!(parts[1], "-" | "hard" | "soft") {
            return false;
        }
        parts[3].parse::<u32>().ok().is_some_and(|n| n >= 95)
    })
}

fn user_name(listed: &Cmd, uid: u32) -> String {
    let line = listed.stdout.lines().next().map(str::trim).unwrap_or("");
    if line.is_empty() {
        return uid.to_string();
    }
    line.split(':').next().unwrap_or("").to_string()
}

fn is_running(cmd: &Cmd) -> bool {
    cmd.code == Some(0) && cmd.stdout.trim() == "active"
}

fn issue(id: &str, command: String) -> SetupIssue {
    SetupIssue {
        id: id.to_string(),
        command,
        detail: String::new(),
    }
}

fn pkg_issue(id: &str, command: Option<String>) -> SetupIssue {
    match command {
        Some(command) => issue(id, command),
        None => SetupIssue {
            id: id.to_string(),
            command: String::new(),
            detail: UNSUPPORTED_OS_DETAIL.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};
    use std::sync::Mutex;
    use std::time::Instant;
    use zproto::SoloistState;

    struct Fake {
        os: String,
        unit: String,
        files: HashMap<String, String>,
        exec: HashSet<String>,
        uname: String,
        wireless: Vec<String>,
        answers: HashMap<(String, Vec<String>), Cmd>,
        starts: Mutex<Vec<(String, Vec<String>, Instant)>>,
    }

    impl Fake {
        fn answer(&mut self, program: &str, args: &[&str], cmd: Cmd) {
            self.answers.insert(
                (
                    program.to_string(),
                    args.iter().map(|s| (*s).to_string()).collect(),
                ),
                cmd,
            );
        }

        fn set_os(&mut self, os: &str) {
            self.os = os.to_string();
        }

        fn set_uname(&mut self, uname: &str) {
            self.uname = uname.to_string();
        }

        fn set_wireless(&mut self, wireless: Vec<String>) {
            self.wireless = wireless;
        }

        fn make_exec(&mut self, path: &str) {
            self.exec.insert(path.to_string());
        }

        fn unset_exec(&mut self, path: &str) {
            self.exec.remove(path);
        }
    }

    impl Host for Fake {
        fn read_to_string(&self, path: &str) -> Option<String> {
            match path {
                "/etc/os-release" => Some(self.os.clone()),
                "/etc/systemd/system/zvucast-agent.service" => Some(self.unit.clone()),
                _ => self.files.get(path).cloned(),
            }
        }

        fn executable(&self, path: &str) -> bool {
            self.exec.contains(path)
        }

        fn run(&self, _secs: u64, program: &str, args: &[String]) -> Cmd {
            self.starts.lock().expect("starts").push((
                program.to_string(),
                args.to_vec(),
                Instant::now(),
            ));
            std::thread::sleep(std::time::Duration::from_millis(150));
            self.answers
                .get(&(program.to_string(), args.to_vec()))
                .cloned()
                .unwrap_or(Cmd {
                    code: Some(1),
                    stdout: String::new(),
                })
        }

        fn uname_m(&self) -> String {
            self.uname.clone()
        }

        fn wireless_ifaces(&self) -> Vec<String> {
            self.wireless.clone()
        }

        fn limits_text(&self) -> String {
            let mut paths: Vec<&String> = self
                .files
                .keys()
                .filter(|path| {
                    path.as_str() == LIMITS || path.starts_with("/etc/security/limits.d/")
                })
                .collect();
            paths.sort();
            paths
                .into_iter()
                .filter_map(|path| self.files.get(path))
                .cloned()
                .collect::<Vec<_>>()
                .join("\n")
        }

        fn agent_unit_text(&self) -> String {
            let mut chunks = vec![self.unit.clone()];
            let mut paths: Vec<&String> = self
                .files
                .keys()
                .filter(|path| {
                    path.starts_with("/etc/systemd/system/zvucast-agent.service.d/")
                        && path.ends_with(".conf")
                })
                .collect();
            paths.sort();
            for path in paths {
                if let Some(text) = self.files.get(path) {
                    chunks.push(text.clone());
                }
            }
            chunks.join("\n")
        }
    }

    fn healthy_debian() -> Fake {
        let mut host = Fake {
            os: "ID=debian\nID_LIKE=\n".into(),
            unit: "Environment=XDG_RUNTIME_DIR=/run/user/1000\n".into(),
            files: HashMap::new(),
            exec: HashSet::new(),
            uname: "x86_64".into(),
            wireless: Vec::new(),
            answers: HashMap::new(),
            starts: Mutex::new(Vec::new()),
        };
        host.files.insert(
            "/etc/security/limits.conf".into(),
            "@audio - rtprio 95\n".into(),
        );
        host.files
            .insert(QUANTUM_CONF.into(), QUANTUM_BODY.into());
        host.files
            .insert(LATENCY_CONF.into(), LATENCY_BODY.into());
        host.files.insert(
            ASOUND_CARDS.into(),
            " 0 [Headphones     ]: bcm2835_headpho - bcm2835 Headphones\n \
             1 [sndrpihifiberry]: RPi-simple - snd_rpi_hifiberry_dac\n \
             2 [CODEC          ]: USB-Audio - USB Audio CODEC\n"
                .into(),
        );
        host.files
            .insert("/run/user/1000/pipewire-0".into(), String::new());
        host.answer(
            "getent",
            &["passwd", "1000"],
            Cmd {
                code: Some(0),
                stdout: "audio:x:1000:\n".into(),
            },
        );
        for service in ["pipewire", "wireplumber", "pipewire-pulse"] {
            host.answer(
                "systemctl",
                &["--machine=1000@", "--user", "is-active", service],
                Cmd {
                    code: Some(0),
                    stdout: "active\n".into(),
                },
            );
        }
        for bin in [PW_CLI, PW_DUMP, WPCTL, PW_RECORD, PW_PLAY] {
            host.make_exec(bin);
        }
        for elem in GST_REQUIRED {
            host.answer(
                "gst-inspect-1.0",
                &[elem],
                Cmd {
                    code: Some(0),
                    stdout: String::new(),
                },
            );
        }
        host.answer(
            "loginctl",
            &["show-user", "1000", "-p", "Linger"],
            Cmd {
                code: Some(0),
                stdout: "Linger=yes\n".into(),
            },
        );
        host.answer(
            "systemctl",
            &["is-enabled", "zvucast-controller"],
            Cmd {
                code: Some(1),
                stdout: "disabled\n".into(),
            },
        );
        host
    }

    #[test]
    fn user_services_are_read_from_that_users_manager() {
        let host = healthy_debian();
        let snap = inspect(&host);
        let starts = host.starts.lock().expect("starts");
        for service in ["pipewire", "wireplumber", "pipewire-pulse"] {
            assert!(
                starts.iter().any(|(name, args, _)| {
                    name == "systemctl"
                        && args.as_slice() == ["--machine=1000@", "--user", "is-active", service]
                }),
                "no --machine query for {service}"
            );
        }
        assert!(snap.setup.iter().all(|issue| {
            !matches!(
                issue.id.as_str(),
                "pipewire" | "wireplumber" | "pipewire-pulse"
            )
        }));
    }

    #[test]
    fn audio_uid_honors_systemd_dropin_and_ignores_comments() {
        let mut host = healthy_debian();
        host.files.insert(
            "/etc/systemd/system/zvucast-agent.service.d/override.conf".into(),
            "# Environment=XDG_RUNTIME_DIR=/run/user/9999\n\
             Environment=XDG_RUNTIME_DIR=/run/user/1001\n"
                .into(),
        );
        assert_eq!(audio_uid(&host.agent_unit_text()), 1001);
        host.files
            .insert("/run/user/1001/pipewire-0".into(), String::new());
        host.answer(
            "getent",
            &["passwd", "1001"],
            Cmd {
                code: Some(0),
                stdout: "media:x:1001:\n".into(),
            },
        );
        for service in ["pipewire", "wireplumber", "pipewire-pulse"] {
            host.answer(
                "systemctl",
                &["--machine=1001@", "--user", "is-active", service],
                Cmd {
                    code: Some(0),
                    stdout: "active\n".into(),
                },
            );
        }
        host.answer(
            "loginctl",
            &["show-user", "1001", "-p", "Linger"],
            Cmd {
                code: Some(0),
                stdout: "Linger=yes\n".into(),
            },
        );
        assert!(inspect(&host).setup.is_empty());
    }

    #[test]
    fn alsa_backend_skips_pipewire_checks() {
        let mut host = healthy_debian();
        host.files.remove(QUANTUM_CONF);
        host.files.remove(LATENCY_CONF);
        host.files.remove("/run/user/1000/pipewire-0");
        for bin in [PW_CLI, PW_DUMP, WPCTL, PW_RECORD, PW_PLAY] {
            host.unset_exec(bin);
        }
        for service in ["pipewire", "wireplumber", "pipewire-pulse"] {
            host.answer(
                "systemctl",
                &["--machine=1000@", "--user", "is-active", service],
                Cmd {
                    code: Some(3),
                    stdout: "inactive\n".into(),
                },
            );
        }
        host.answer(
            "loginctl",
            &["show-user", "1000", "-p", "Linger"],
            Cmd {
                code: Some(0),
                stdout: "Linger=no\n".into(),
            },
        );
        let ctx = InspectCtx {
            backend: Backend::Alsa,
            is_tx: false,
            active_iface: None,
        };
        let snap = inspect_with(&host, &ctx);
        assert!(snap.setup.is_empty(), "unexpected issues: {:?}", snap.setup);
    }

    #[test]
    fn rx_only_node_does_not_require_pipewire_pulse() {
        let mut host = healthy_debian();
        host.answer(
            "systemctl",
            &["--machine=1000@", "--user", "is-active", "pipewire-pulse"],
            Cmd {
                code: Some(3),
                stdout: "inactive\n".into(),
            },
        );
        let ctx = InspectCtx {
            backend: Backend::PipeWire,
            is_tx: false,
            active_iface: None,
        };
        let snap = inspect_with(&host, &ctx);
        assert!(
            snap.setup.iter().all(|i| i.id != "pipewire-pulse"),
            "unexpected pipewire-pulse issue on rx-only node"
        );
        let cmd = pipewire_command(Family::Apt, "audio", 1000, false).unwrap();
        assert!(!cmd.contains("pipewire-pulse"));
        let qcmd = quantum_command("audio", 1000, false);
        assert!(!qcmd.contains("pipewire-pulse"));
    }

    #[test]
    fn installed_quanta_are_not_a_problem() {
        let host = healthy_debian();
        assert!(inspect(&host)
            .setup
            .iter()
            .all(|issue| issue.id != "pipewire-quantum"));
    }

    #[test]
    fn non_pi_host_only_requires_base_latency_rule() {
        let mut host = healthy_debian();
        host.files.insert(
            ASOUND_CARDS.into(),
            " 0 [Generic        ]: HDA-Intel - HD-Audio Generic\n".into(),
        );
        host.files.insert(
            LATENCY_CONF.into(),
            "api.alsa.period-size = 128\napi.alsa.headroom = 0\napi.alsa.disable-batch = true\n"
                .into(),
        );
        assert!(inspect(&host)
            .setup
            .iter()
            .all(|issue| issue.id != "pipewire-quantum"));
    }

    #[test]
    fn latency_with_previous_hifiberry_period_is_reported() {
        let mut host = healthy_debian();
        host.files.insert(
            LATENCY_CONF.into(),
            LATENCY_BODY.replace(
                "api.alsa.period-size = 128\n        api.alsa.period-num = 20",
                "api.alsa.period-size = 256\n        api.alsa.period-num = 20",
            ),
        );
        assert!(inspect(&host)
            .setup
            .iter()
            .any(|issue| issue.id == "pipewire-quantum"));
    }

    #[test]
    fn small_hifiberry_ring_for_play5_is_not_a_problem() {
        let mut host = healthy_debian();
        host.files.insert(
            LATENCY_CONF.into(),
            LATENCY_BODY.replace(
                "api.alsa.period-size = 128\n        api.alsa.period-num = 20\n        api.alsa.headroom = 1920",
                "api.alsa.period-size = 128\n        api.alsa.period-num = 4\n        api.alsa.headroom = 256",
            ),
        );
        assert!(inspect(&host)
            .setup
            .iter()
            .all(|issue| issue.id != "pipewire-quantum"));
    }

    #[test]
    fn latency_without_headphone_rule_is_reported_when_card_present() {
        let mut host = healthy_debian();
        host.files.insert(
            LATENCY_CONF.into(),
            "api.alsa.period-size = 128\napi.alsa.headroom = 0\napi.alsa.disable-batch = true\n"
                .into(),
        );
        let issue = inspect(&host)
            .setup
            .into_iter()
            .find(|issue| issue.id == "pipewire-quantum")
            .expect("stale latency drop");
        let command = quantum_command("audio", 1000, true);
        assert_eq!(issue.command, command);
        assert!(
            command.contains("sudo tee -- /etc/pipewire/pipewire.conf.d/99-zvucast-quantum.conf")
        );
        assert!(command
            .contains("sudo tee -- /etc/wireplumber/wireplumber.conf.d/99-zvucast-latency.conf"));
        assert!(command.contains("alsa.card_name = \"bcm2835 Headphones\""));
        assert!(command.contains("api.alsa.period-size = 1024"));
        assert!(command.contains(
            "sudo -u audio XDG_RUNTIME_DIR=/run/user/1000 DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/1000/bus systemctl --user restart pipewire.service pipewire-pulse.service wireplumber.service"
        ));
        assert!(!command.contains("install.sh"));
    }

    #[test]
    fn locked_machine_quantum_is_reported() {
        let mut host = healthy_debian();
        host.files.insert(
            QUANTUM_CONF.into(),
            "default.clock.rate = 48000\n\
             default.clock.allowed-rates = [ 48000 ]\n\
             default.clock.quantum = 256\n\
             default.clock.min-quantum = 256\n\
             default.clock.max-quantum = 256\n"
                .into(),
        );
        assert!(inspect(&host)
            .setup
            .iter()
            .any(|issue| issue.id == "pipewire-quantum"));
    }

    #[test]
    fn missing_quantum_drop_is_reported() {
        let mut host = healthy_debian();
        host.files.remove(QUANTUM_CONF);
        assert!(inspect(&host)
            .setup
            .iter()
            .any(|issue| issue.id == "pipewire-quantum"));
    }

    #[test]
    fn audio_rtprio_in_limits_d_is_enough() {
        let mut host = healthy_debian();
        host.files
            .insert("/etc/security/limits.conf".into(), "# none\n".into());
        host.files.insert(
            "/etc/security/limits.d/20-audio.conf".into(),
            "@audio - rtprio 99\n".into(),
        );
        assert!(!inspect(&host).setup.iter().any(|i| i.id == "rt-limits"));
    }

    #[test]
    fn pipewire_group_rtprio_also_satisfies_rt_limits() {
        let mut host = healthy_debian();
        host.files
            .insert("/etc/security/limits.conf".into(), "# none\n".into());
        host.files.insert(
            "/etc/security/limits.d/25-pw-rlimits.conf".into(),
            "@pipewire   - rtprio  95\n".into(),
        );
        assert!(!inspect(&host).setup.iter().any(|i| i.id == "rt-limits"));

        host.files.insert(
            "/etc/security/limits.d/25-pw-rlimits.conf".into(),
            "@pipewire - rtprio 80\n".into(),
        );
        assert!(inspect(&host).setup.iter().any(|i| i.id == "rt-limits"));
    }

    #[test]
    fn debian_inactive_pipewire_uses_apt_command() {
        let mut host = healthy_debian();
        host.answer(
            "systemctl",
            &["--machine=1000@", "--user", "is-active", "pipewire"],
            Cmd {
                code: Some(3),
                stdout: "inactive\n".into(),
            },
        );
        let snap = inspect(&host);
        let issue = snap.setup.iter().find(|i| i.id == "pipewire").unwrap();
        assert_eq!(
            Some(issue.command.clone()),
            pipewire_command(Family::Apt, "audio", 1000, true)
        );
        assert!(issue.detail.is_empty());
    }

    #[test]
    fn arch_pipewire_uses_pacman_command() {
        let mut host = healthy_debian();
        host.set_os("ID=cachyos\nID_LIKE=arch\n");
        host.answer(
            "systemctl",
            &["--machine=1000@", "--user", "is-active", "pipewire"],
            Cmd {
                code: Some(3),
                stdout: "inactive\n".into(),
            },
        );
        let snap = inspect(&host);
        let issue = snap.setup.iter().find(|i| i.id == "pipewire").unwrap();
        assert_eq!(
            Some(issue.command.clone()),
            pipewire_command(Family::Pacman, "audio", 1000, true)
        );
    }

    #[test]
    fn both_families_emit_unsupported_os_detail_without_command() {
        assert_eq!(family_of("ID=debian\nID_LIKE=arch\n"), Family::Other);
        assert_eq!(pipewire_command(Family::Other, "audio", 1000, true), None);
        assert_eq!(gstreamer_command(Family::Other), None);

        let mut host = healthy_debian();
        host.set_os("ID=alpine\n");
        host.answer(
            "gst-inspect-1.0",
            &["appsrc"],
            Cmd {
                code: Some(1),
                stdout: String::new(),
            },
        );
        let issue = inspect(&host)
            .setup
            .into_iter()
            .find(|i| i.id == "gstreamer")
            .unwrap();
        assert_eq!(issue.command, "");
        assert_eq!(issue.detail, UNSUPPORTED_OS_DETAIL);
    }

    #[test]
    fn soloist_codes_and_cleanup() {
        let mut host = healthy_debian();
        host.make_exec("/usr/local/bin/soloist");
        host.answer(
            "soloist",
            &["--version"],
            Cmd {
                code: Some(0),
                stdout: "ok\n".into(),
            },
        );
        assert_eq!(inspect(&host).soloist, SoloistState::Ok);

        host.answer(
            "soloist",
            &["--version"],
            Cmd {
                code: Some(10),
                stdout: String::new(),
            },
        );
        assert_eq!(inspect(&host).soloist, SoloistState::Expired);

        host.answer(
            "soloist",
            &["--version"],
            Cmd {
                code: None,
                stdout: String::new(),
            },
        );
        assert_eq!(inspect(&host).soloist, SoloistState::Failed);

        host.unset_exec("/usr/local/bin/soloist");
        let snap = inspect(&host);
        assert_eq!(snap.soloist, SoloistState::Missing);
        assert!(snap.soloist_command.contains("soloist_release_x86_64"));
        assert!(snap.soloist_command.contains("rm -rf \"$tmp\""));
    }

    #[test]
    fn unknown_cpu_has_no_soloist_command() {
        let mut host = healthy_debian();
        host.set_uname("mips");
        assert_eq!(inspect(&host).soloist_command, "");
    }

    #[test]
    fn wifi_rows_follow_the_iface_and_skip_when_wired_or_down() {
        let mut host = healthy_debian();
        host.set_wireless(vec!["wlan1".into(), "wlan0".into()]);
        host.files
            .insert("/sys/class/net/wlan0/operstate".into(), "up\n".into());
        host.files
            .insert("/sys/class/net/wlan1/operstate".into(), "down\n".into());
        host.answer(
            "iw",
            &["dev", "wlan0", "get", "power_save"],
            Cmd {
                code: Some(0),
                stdout: "Power save: on\n".into(),
            },
        );
        host.answer(
            "iw",
            &["dev", "wlan1", "get", "power_save"],
            Cmd {
                code: Some(0),
                stdout: "Power save: on\n".into(),
            },
        );
        let rows: Vec<_> = inspect(&host)
            .setup
            .into_iter()
            .filter(|i| i.id == "wifi-powersave")
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].detail, "wlan0");
        assert!(rows[0].command.contains("wlan0"));
        assert!(rows[0].command.contains("wifi-powersave-off.conf"));
        assert!(!rows[0].command.contains("apt-get"));

        // При активном проводном интерфейсе Wi-Fi powersave не проверяется.
        let wired_ctx = InspectCtx {
            backend: Backend::PipeWire,
            is_tx: true,
            active_iface: Some("eth0".into()),
        };
        assert!(inspect_with(&host, &wired_ctx)
            .setup
            .iter()
            .all(|i| i.id != "wifi-powersave"));

        // При активном Wi-Fi проверяется именно активный интерфейс.
        let wifi_ctx = InspectCtx {
            backend: Backend::PipeWire,
            is_tx: true,
            active_iface: Some("wlan0".into()),
        };
        let active_rows: Vec<_> = inspect_with(&host, &wifi_ctx)
            .setup
            .into_iter()
            .filter(|i| i.id == "wifi-powersave")
            .collect();
        assert_eq!(active_rows.len(), 1);
        assert_eq!(active_rows[0].detail, "wlan0");
    }

    #[test]
    fn missing_iw_prefixes_the_package_but_timeout_does_not() {
        let mut host = healthy_debian();
        host.set_wireless(vec!["wlan0".into()]);
        host.answer(
            "iw",
            &["dev", "wlan0", "get", "power_save"],
            Cmd {
                code: Some(127),
                stdout: String::new(),
            },
        );
        let row = inspect(&host)
            .setup
            .into_iter()
            .find(|i| i.id == "wifi-powersave")
            .unwrap();
        assert!(row
            .command
            .starts_with("sudo apt-get install -y iw && sudo iw dev wlan0 set power_save off"));
        assert_eq!(row.detail, "wlan0");

        host.answer(
            "iw",
            &["dev", "wlan0", "get", "power_save"],
            Cmd {
                code: None,
                stdout: String::new(),
            },
        );
        assert!(inspect(&host)
            .setup
            .iter()
            .all(|i| i.id != "wifi-powersave"));
    }

    #[test]
    fn alsa_and_pipewiresrc_are_not_required_but_good_plugins_are() {
        let mut host = healthy_debian();
        let snap = inspect(&host);
        let starts = host.starts.lock().expect("starts");
        assert!(!starts.iter().any(|(name, args, _)| {
            name == "gst-inspect-1.0"
                && matches!(
                    args.first().map(String::as_str),
                    Some("alsasrc" | "pipewiresrc")
                )
        }));
        drop(starts);
        assert!(!snap.setup.iter().any(|issue| issue.id == "gstreamer"));

        host.answer(
            "gst-inspect-1.0",
            &["rtpL16pay"],
            Cmd {
                code: Some(1),
                stdout: String::new(),
            },
        );
        assert!(inspect(&host).setup.iter().any(|i| i.id == "gstreamer"));
    }

    #[test]
    fn pw_tools_required_everywhere_pw_cat_only_on_armv7() {
        let mut host = healthy_debian();
        // На x86_64/aarch64 отсутствие pw-record/pw-play не проблема.
        host.unset_exec(PW_RECORD);
        host.unset_exec(PW_PLAY);
        assert!(inspect(&host).setup.iter().all(|i| i.id != "pw-cat"));

        // А отсутствие pw-cli / pw-dump / wpctl — проблема на любой архитектуре.
        host.unset_exec(WPCTL);
        let issue = inspect(&host)
            .setup
            .into_iter()
            .find(|i| i.id == "pw-tools")
            .unwrap();
        assert_eq!(
            Some(issue.command),
            pipewire_command(Family::Apt, "audio", 1000, true)
        );

        // На armv7l pw-record/pw-play обязательны.
        host.make_exec(WPCTL);
        host.set_uname("armv7l");
        let issue = inspect(&host)
            .setup
            .into_iter()
            .find(|i| i.id == "pw-cat")
            .unwrap();
        assert_eq!(
            Some(issue.command),
            pipewire_command(Family::Apt, "audio", 1000, true)
        );
        host.make_exec(PW_RECORD);
        assert!(inspect(&host).setup.iter().any(|i| i.id == "pw-cat"));
        host.make_exec(PW_PLAY);
        assert!(inspect(&host).setup.iter().all(|i| i.id != "pw-cat"));
    }

    #[test]
    fn gstreamer_and_linger_commands_match_the_spec() {
        let mut host = healthy_debian();
        host.answer(
            "gst-inspect-1.0",
            &["appsrc"],
            Cmd {
                code: Some(1),
                stdout: String::new(),
            },
        );
        host.answer(
            "loginctl",
            &["show-user", "1000", "-p", "Linger"],
            Cmd {
                code: Some(0),
                stdout: "Linger=no\n".into(),
            },
        );
        let snap = inspect(&host);
        let gst = snap.setup.iter().find(|i| i.id == "gstreamer").unwrap();
        assert_eq!(Some(gst.command.clone()), gstreamer_command(Family::Apt));
        assert!(!gst.command.contains("alsa"));
        assert!(!gst.command.contains("pipewire"));
        assert!(!gst.command.contains("plugins-bad"));
        assert!(!gstreamer_command(Family::Pacman)
            .unwrap()
            .contains("plugins-bad"));
        assert_eq!(
            snap.setup
                .iter()
                .find(|i| i.id == "linger")
                .unwrap()
                .command,
            linger_command("audio", 1000)
        );
    }

    #[test]
    fn controller_only_when_enabled_and_down() {
        let mut host = healthy_debian();
        host.answer(
            "systemctl",
            &["is-enabled", "zvucast-controller"],
            Cmd {
                code: Some(0),
                stdout: "enabled\n".into(),
            },
        );
        host.answer(
            "systemctl",
            &["is-active", "zvucast-controller"],
            Cmd {
                code: Some(3),
                stdout: "inactive\n".into(),
            },
        );
        assert!(inspect(&host).setup.iter().any(|i| i.id == "controller"));

        host.answer(
            "systemctl",
            &["is-enabled", "zvucast-controller"],
            Cmd {
                code: Some(1),
                stdout: "disabled\n".into(),
            },
        );
        assert!(!inspect(&host).setup.iter().any(|i| i.id == "controller"));
    }

    #[test]
    fn getent_starts_with_the_pipewire_probe() {
        let host = healthy_debian();
        let _ = inspect(&host);
        let starts = host.starts.lock().expect("starts");
        let stamp = |program: &str, args: &[&str]| {
            starts
                .iter()
                .find(|(name, got, _)| {
                    name == program && got.iter().map(String::as_str).eq(args.iter().copied())
                })
                .map(|(_, _, at)| *at)
                .unwrap_or_else(|| panic!("no start for {program} {args:?}"))
        };
        let getent = stamp("getent", &["passwd", "1000"]);
        let pipewire = stamp(
            "systemctl",
            &["--machine=1000@", "--user", "is-active", "pipewire"],
        );
        let gap =
            getent.saturating_duration_since(pipewire) + pipewire.saturating_duration_since(getent);
        assert!(
            gap < std::time::Duration::from_millis(80),
            "getent and pipewire started {gap:?} apart"
        );
    }

    #[test]
    fn parallel_probes_finish_together() {
        let host = healthy_debian();
        let started = std::time::Instant::now();
        let _ = inspect(&host);
        assert!(started.elapsed() < std::time::Duration::from_millis(800));
    }

    #[test]
    fn timeout_argv_caps_soloist_at_three_seconds() {
        assert_eq!(
            timeout_argv(2, "systemctl", &["is-active", "pipewire"])[..3],
            ["timeout", "--signal=KILL", "2"]
        );
        assert_eq!(timeout_argv(3, "soloist", &["--version"])[2], "3");
    }
}
