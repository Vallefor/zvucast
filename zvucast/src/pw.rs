//! Shared PipeWire CLI/socket helpers with explicit timeouts.

use std::path::PathBuf;
use std::process::Command;

use anyhow::{Context, Result};

/// Checks that the user PipeWire socket exists under `XDG_RUNTIME_DIR`
/// (falling back to `/run/user/1000`).
pub fn socket_ready() -> Result<()> {
    let dir = std::env::var("XDG_RUNTIME_DIR").unwrap_or_else(|_| "/run/user/1000".into());
    let sock = PathBuf::from(dir).join("pipewire-0");
    if sock.exists() {
        Ok(())
    } else {
        anyhow::bail!("pipewire ещё не слушает {}", sock.display());
    }
}

/// Runs `timeout <secs> pw-dump` and returns raw JSON text.
pub fn dump_text_timeout(secs: u32) -> Result<String> {
    let limit = secs.to_string();
    let out = Command::new("timeout")
        .args([limit.as_str(), "pw-dump"])
        .output()
        .context("pw-dump не запустился")?;
    if !out.status.success() {
        anyhow::bail!("pw-dump: {}", String::from_utf8_lossy(&out.stderr));
    }
    let text = String::from_utf8(out.stdout).context("pw-dump: не UTF-8")?;
    Ok(text)
}

/// Runs `timeout 2 pw-dump`.
pub fn dump_text() -> Result<String> {
    dump_text_timeout(2)
}

/// Runs `timeout <secs> pw-dump` and parses the JSON array.
pub fn dump_json_timeout(secs: u32) -> Option<Vec<serde_json::Value>> {
    let text = dump_text_timeout(secs).ok()?;
    serde_json::from_str(&text).ok()
}

/// Runs `timeout 3 pw-cli <args...>`.
pub fn pw_cli(args: &[&str]) -> Result<String> {
    let out = Command::new("timeout")
        .arg("3")
        .arg("pw-cli")
        .args(args)
        .output()
        .context("pw-cli не запустился")?;
    if !out.status.success() {
        anyhow::bail!("pw-cli {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}
