//! shellrec — per-command session recorder for wezterm + zsh.
//!
//! Listens on a Unix domain socket. Each shell sends two newline-delimited
//! JSON events per command: `begin` from `preexec`, `end` from `precmd`.
//! On `begin` and `end`, we snapshot recent pane text via `wezterm cli get-text`,
//! diff the two snapshots to recover the command's visible output, and append
//! a record to ~/.local/share/shellrec/YYYY-MM-DD.jsonl.

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::{DateTime, TimeZone, Utc};
use clap::Parser;
use serde::{Deserialize, Serialize};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::Command;
use tokio::sync::Mutex;

/// Hard cap per command — invoicing wants the gist, not a CSV dump.
const MAX_OUTPUT_BYTES: usize = 256 * 1024;
const SNAPSHOT_LINES: usize = 4000;

#[derive(Parser, Debug)]
#[command(version, about = "zsh + wezterm session recorder")]
struct Args {
    /// Unix socket path. Defaults to $XDG_RUNTIME_DIR/shellrec.sock.
    #[arg(long, env = "SHELLREC_SOCKET")]
    socket: Option<PathBuf>,
    /// Directory for JSONL session logs.
    #[arg(long, env = "SHELLREC_LOG_DIR")]
    log_dir: Option<PathBuf>,
    /// Path to the `wezterm` binary (defaults to PATH lookup).
    #[arg(long, env = "SHELLREC_WEZTERM", default_value = "wezterm")]
    wezterm: String,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Event {
    Begin {
        session: String,
        cmd: String,
        cwd: String,
        #[serde(default)]
        pane: Option<String>,
        #[serde(default)]
        wezterm_unix_socket: Option<String>,
        ts: f64,
    },
    End {
        session: String,
        exit: i32,
        ts: f64,
    },
}

#[derive(Debug, Clone)]
struct InFlight {
    cmd: String,
    cwd: String,
    pane: Option<String>,
    wezterm_unix_socket: Option<String>,
    pre_snapshot: Option<String>,
    start_ts: f64,
}

#[derive(Debug, Serialize)]
struct Record<'a> {
    id: String,
    session: &'a str,
    start_ts: DateTime<Utc>,
    end_ts: DateTime<Utc>,
    duration_ms: i64,
    cwd: &'a str,
    cmd: &'a str,
    exit: i32,
    pane: Option<&'a str>,
    output: String,
    output_truncated: bool,
}

type State = Arc<Mutex<HashMap<String, InFlight>>>;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "shellrec=debug".into()),
        )
        .init();

    let args = Args::parse();
    let socket = args.socket.unwrap_or_else(default_socket);
    let log_dir = args.log_dir.unwrap_or_else(default_log_dir);

    tokio::fs::create_dir_all(&log_dir)
        .await
        .with_context(|| format!("create log dir {}", log_dir.display()))?;
    tokio::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o700)).await?;

    // Bind UDS. Remove any stale socket first.
    let _ = tokio::fs::remove_file(&socket).await;
    if let Some(parent) = socket.parent() {
        tokio::fs::create_dir_all(parent).await.ok();
    }
    let listener = UnixListener::bind(&socket)
        .with_context(|| format!("bind {}", socket.display()))?;
    tokio::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600)).await?;

    tracing::info!(
        socket = %socket.display(),
        log_dir = %log_dir.display(),
        "shellrec listening"
    );

    let state: State = Arc::new(Mutex::new(HashMap::new()));
    let log_dir = Arc::new(log_dir);
    let wezterm = Arc::new(args.wezterm);

    // Clean shutdown on SIGTERM/SIGINT so we remove the socket file.
    let socket_for_cleanup = socket.clone();
    tokio::spawn(async move {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
        let _ = std::fs::remove_file(&socket_for_cleanup);
        std::process::exit(0);
    });

    loop {
        let (stream, _) = listener.accept().await?;
        let state = state.clone();
        let log_dir = log_dir.clone();
        let wezterm = wezterm.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(stream, state, log_dir, wezterm).await {
                tracing::warn!("client dropped: {e:#}");
            }
        });
    }
}

fn default_socket() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join("shellrec.sock")
}

fn default_log_dir() -> PathBuf {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    home.join(".local/share/shellrec")
}

async fn handle_client(
    stream: UnixStream,
    state: State,
    log_dir: Arc<PathBuf>,
    wezterm: Arc<String>,
) -> Result<()> {
    let mut lines = BufReader::new(stream).lines();
    while let Some(line) = lines.next_line().await? {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let evt: Event = match serde_json::from_str(line) {
            Ok(e) => e,
            Err(e) => {
                tracing::warn!("bad event ({e}): {line}");
                continue;
            }
        };
        tracing::debug!(?evt, "received event");
        match evt {
            Event::Begin { session, cmd, cwd, pane, wezterm_unix_socket, ts } => {
                let pre_snapshot = match pane.as_deref() {
                    Some(p) => match capture_snapshot(&wezterm, p, wezterm_unix_socket.as_deref()).await {
                        Ok(snapshot) => Some(snapshot),
                        Err(e) => {
                            tracing::debug!(pane = p, wezterm_unix_socket, "begin snapshot failed: {e:#}");
                            None
                        }
                    },
                    None => None,
                };
                state.lock().await.insert(
                    session,
                    InFlight { cmd, cwd, pane, wezterm_unix_socket, pre_snapshot, start_ts: ts },
                );
            }
            Event::End { session, exit, ts: end_ts } => {
                let in_flight = { state.lock().await.remove(&session) };
                let Some(InFlight { cmd, cwd, pane, wezterm_unix_socket, pre_snapshot, start_ts }) = in_flight else {
                    tracing::debug!(%session, "End without Begin; ignoring");
                    continue;
                };
                let log_dir = log_dir.clone();
                let wezterm = wezterm.clone();
                // Finalize off the hot path; the shell already has its prompt back.
                tokio::spawn(async move {
                    if let Err(e) = finalize(
                        &session, &cmd, &cwd, pane.as_deref(), wezterm_unix_socket.as_deref(),
                        pre_snapshot.as_deref(),
                        start_ts, end_ts, exit,
                        &log_dir, &wezterm,
                    ).await {
                        tracing::warn!("finalize {session}: {e:#}");
                    }
                });
            }
        }
    }
    Ok(())
}

async fn finalize(
    session: &str,
    cmd: &str,
    cwd: &str,
    pane: Option<&str>,
    wezterm_unix_socket: Option<&str>,
    pre_snapshot: Option<&str>,
    start_ts: f64,
    end_ts: f64,
    exit: i32,
    log_dir: &Path,
    wezterm: &str,
) -> Result<()> {
    let (output, truncated) = if let Some(p) = pane {
        match extract_output(wezterm, p, wezterm_unix_socket, pre_snapshot, cmd).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(pane = p, wezterm_unix_socket, "get-text failed: {e:#}");
                (String::new(), false)
            }
        }
    } else {
        (String::new(), false)
    };

    let rec = Record {
        id: uuid::Uuid::new_v4().to_string(),
        session,
        start_ts: ts_to_dt(start_ts),
        end_ts: ts_to_dt(end_ts),
        duration_ms: ((end_ts - start_ts) * 1000.0) as i64,
        cwd,
        cmd,
        exit,
        pane,
        output,
        output_truncated: truncated,
    };

    append_jsonl(log_dir, &rec).await
}

fn ts_to_dt(ts: f64) -> DateTime<Utc> {
    let secs = ts.trunc() as i64;
    let nanos = (ts.fract() * 1e9).round() as u32;
    Utc.timestamp_opt(secs, nanos).single().unwrap_or_else(Utc::now)
}

async fn extract_output(
    wezterm: &str,
    pane: &str,
    wezterm_unix_socket: Option<&str>,
    pre_snapshot: Option<&str>,
    cmd: &str,
) -> Result<(String, bool)> {
    let raw_output = if let Some(before) = pre_snapshot {
        let after = capture_snapshot(wezterm, pane, wezterm_unix_socket).await?;
        let delta = diff_snapshots(before, &after);
        if delta.is_empty() {
            tracing::debug!(pane, wezterm_unix_socket, "snapshot diff produced empty output");
        }
        delta
    } else {
        tracing::debug!(pane, wezterm_unix_socket, "missing begin snapshot; falling back to legacy OSC extraction");
        extract_output_legacy(wezterm, pane, wezterm_unix_socket).await?
    };

    let cleaned = normalize_command_output(&raw_output, cmd);

    let truncated = cleaned.len() > MAX_OUTPUT_BYTES;
    let cleaned = if truncated {
        // truncate on a UTF-8 boundary
        let mut idx = MAX_OUTPUT_BYTES;
        while idx > 0 && !cleaned.is_char_boundary(idx) {
            idx -= 1;
        }
        cleaned[..idx].to_string()
    } else {
        cleaned
    };
    Ok((cleaned, truncated))
}

async fn capture_snapshot(
    wezterm: &str,
    pane: &str,
    wezterm_unix_socket: Option<&str>,
) -> Result<String> {
    let start_line = format!("-{}", SNAPSHOT_LINES);
    let out = run_wezterm_get_text(
        wezterm,
        pane,
        wezterm_unix_socket,
        &["--start-line", start_line.as_str()],
    )
    .await?;
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

async fn extract_output_legacy(
    wezterm: &str,
    pane: &str,
    wezterm_unix_socket: Option<&str>,
) -> Result<String> {
    let out = run_wezterm_get_text(wezterm, pane, wezterm_unix_socket, &["--escapes"]).await?;
    let raw = String::from_utf8_lossy(&out.stdout);
    let zone = slice_last_command_zone(&raw);
    if zone.is_empty() {
        tracing::debug!(
            pane,
            wezterm_unix_socket,
            bytes = raw.len(),
            has_c = raw.contains("\x1b]133;C"),
            has_d = raw.contains("\x1b]133;D"),
            "no OSC 133 command zone found"
        );
    }
    Ok(strip_osc(zone))
}

async fn run_wezterm_get_text(
    wezterm: &str,
    pane: &str,
    wezterm_unix_socket: Option<&str>,
    extra_args: &[&str],
) -> Result<std::process::Output> {
    let mut cmd = Command::new(wezterm);
    cmd.args(["cli", "get-text", "--pane-id", pane]);
    cmd.args(extra_args);
    match wezterm_unix_socket {
        Some(socket) => {
            cmd.env("WEZTERM_UNIX_SOCKET", socket);
        }
        None => {
            cmd.env_remove("WEZTERM_UNIX_SOCKET");
        }
    }
    let out = cmd
        .output()
        .await
        .context("spawn `wezterm cli get-text`")?;
    if !out.status.success() {
        anyhow::bail!(
            "wezterm cli failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(out)
}

fn diff_snapshots(before: &str, after: &str) -> String {
    let before_lines = snapshot_lines(before);
    let after_lines = snapshot_lines(after);
    let overlap = overlapping_line_count(&before_lines, &after_lines);
    let mut delta = after_lines[overlap..].join("\n");

    if !after.ends_with('\n') {
        let prompt_line = after_lines.last().copied().unwrap_or("");
        if !prompt_line.is_empty() {
            if delta == prompt_line {
                delta.clear();
            } else if let Some(stripped) = delta.strip_suffix(&format!("\n{prompt_line}")) {
                delta = stripped.to_string();
            }
        }
    }

    delta.trim_matches('\n').to_string()
}

fn snapshot_lines(s: &str) -> Vec<&str> {
    if s.is_empty() {
        Vec::new()
    } else {
        s.split_terminator('\n').collect()
    }
}

fn overlapping_line_count(before: &[&str], after: &[&str]) -> usize {
    let max = before.len().min(after.len());
    for overlap in (0..=max).rev() {
        if lines_match(
            &before[before.len().saturating_sub(overlap)..],
            &after[..overlap],
        ) {
            return overlap;
        }
    }
    0
}

fn lines_match(before: &[&str], after: &[&str]) -> bool {
    before.len() == after.len()
        && before
            .iter()
            .zip(after.iter())
            .all(|(left, right)| normalize_line(left) == normalize_line(right))
}

fn normalize_line(line: &str) -> &str {
    line.trim_end_matches([' ', '\t', '\r'])
}

fn normalize_command_output(raw: &str, cmd: &str) -> String {
    let mut lines = snapshot_lines(raw);

    while matches!(lines.first(), Some(line) if line.trim().is_empty()) {
        lines.remove(0);
    }
    while matches!(lines.last(), Some(line) if line.trim().is_empty()) {
        lines.pop();
    }

    if let Some(idx) = lines
        .iter()
        .position(|line| normalize_line(line).ends_with(cmd))
    {
        lines.drain(..=idx);
    }

    while matches!(lines.first(), Some(line) if line.trim().is_empty()) {
        lines.remove(0);
    }

    strip_trailing_prompt_block(&mut lines);

    lines.join("\n")
}

fn strip_trailing_prompt_block(lines: &mut Vec<&str>) {
    while matches!(lines.last(), Some(line) if line.trim().is_empty()) {
        lines.pop();
    }

    let Some(last_prompt_idx) = lines.iter().rposition(|line| is_prompt_line(line)) else {
        return;
    };

    if last_prompt_idx == lines.len().saturating_sub(1) {
        lines.truncate(last_prompt_idx);
        while matches!(lines.last(), Some(line) if line.trim().is_empty()) {
            lines.pop();
        }
        while let Some(line) = lines.last() {
            if looks_like_prompt_context(line) {
                lines.pop();
            } else {
                break;
            }
        }
        while matches!(lines.last(), Some(line) if line.trim().is_empty()) {
            lines.pop();
        }
    }
}

fn is_prompt_line(line: &str) -> bool {
    let trimmed = normalize_line(line).trim_start();
    trimmed == "%" || trimmed.ends_with("%") || trimmed.ends_with("$") || trimmed.ends_with("#")
}

fn looks_like_prompt_context(line: &str) -> bool {
    let trimmed = normalize_line(line).trim();
    !trimmed.is_empty()
        && !trimmed.contains(' ')
        && (trimmed.contains('@') || trimmed.contains(':') || trimmed.contains('~') || trimmed.contains('/'))
}

/// Slice between the most recent OSC 133 `;C` and the most recent `;D`.
/// Returns the slice of `raw` corresponding to the last command's output.
fn slice_last_command_zone(raw: &str) -> &str {
    let bytes = raw.as_bytes();
    let cmd_marker = b"\x1b]133;C";
    let end_marker = b"\x1b]133;D";

    let Some(d_at) = find_last(bytes, end_marker) else {
        return ""; // no completed command in buffer; nothing to record
    };
    let Some(c_at) = find_last(&bytes[..d_at], cmd_marker) else {
        return "";
    };
    let c_end = skip_osc_terminator(bytes, c_at + cmd_marker.len());
    // Safe: c_end and d_at are byte indices into the same UTF-8 string,
    // and OSC sequences themselves are 7-bit ASCII, so they sit on char boundaries.
    raw.get(c_end..d_at).unwrap_or("")
}

fn find_last(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    (0..=haystack.len() - needle.len())
        .rev()
        .find(|&i| haystack[i..].starts_with(needle))
}

/// OSC sequences end at BEL (0x07) or ST (ESC \). Skip past whichever comes first.
fn skip_osc_terminator(buf: &[u8], from: usize) -> usize {
    let mut i = from;
    while i < buf.len() {
        if buf[i] == 0x07 {
            return i + 1;
        }
        if buf[i] == 0x1b && i + 1 < buf.len() && buf[i + 1] == b'\\' {
            return i + 2;
        }
        i += 1;
    }
    i
}

/// Drop any remaining OSC sequences from a slice — we only want the visible text.
/// CSI/SGR (color) sequences are kept; if you want them stripped too, do it at
/// query time with a one-liner. Most invoicing workflows benefit from keeping
/// color so transcripts read naturally when piped into less -R.
fn strip_osc(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b']' {
            i += 2;
            while i < bytes.len() {
                if bytes[i] == 0x07 {
                    i += 1;
                    break;
                }
                if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                    i += 2;
                    break;
                }
                i += 1;
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

async fn append_jsonl(log_dir: &Path, rec: &Record<'_>) -> Result<()> {
    let day = rec.end_ts.format("%Y-%m-%d");
    let path = log_dir.join(format!("{day}.jsonl"));
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .await
        .with_context(|| format!("open {}", path.display()))?;
    let mut line = serde_json::to_string(rec)?;
    line.push('\n');
    f.write_all(line.as_bytes()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slices_last_zone_between_c_and_d() {
        // BEL-terminated OSC 133 markers, two commands.
        let raw = "prompt $ \x1b]133;C\x07first output\x1b]133;D\x07prompt $ \x1b]133;C\x07second output\x1b]133;D\x07";
        assert_eq!(slice_last_command_zone(raw), "second output");
    }

    #[test]
    fn slices_with_st_terminator() {
        let raw = "x\x1b]133;C\x1b\\hello\x1b]133;D\x1b\\";
        assert_eq!(slice_last_command_zone(raw), "hello");
    }

    #[test]
    fn no_zone_returns_empty() {
        assert_eq!(slice_last_command_zone("nothing here"), "");
    }

    #[test]
    fn strips_osc_keeps_csi() {
        let s = "\x1b]7;file:///tmp\x07hello\x1b[31mred\x1b[0m";
        // CSI (\x1b[) preserved, OSC (\x1b]) gone.
        assert_eq!(strip_osc(s), "hello\x1b[31mred\x1b[0m");
    }

    #[test]
    fn diff_snapshots_returns_inserted_lines() {
        let before = "prompt $ ls\n";
        let after = "prompt $ ls\nfile-a\nfile-b\nprompt $ ";
        assert_eq!(diff_snapshots(before, after), "file-a\nfile-b");
    }

    #[test]
    fn diff_snapshots_handles_shifted_window() {
        let before = "old-1\nold-2\nprompt $ ls\n";
        let after = "old-2\nprompt $ ls\nout-1\nout-2\nprompt $ ";
        assert_eq!(diff_snapshots(before, after), "out-1\nout-2");
    }

    #[test]
    fn overlapping_line_count_uses_suffix_prefix_match() {
        let before = ["a", "b", "c"];
        let after = ["b", "c", "d"];
        assert_eq!(overlapping_line_count(&before, &after), 2);
    }

    #[test]
    fn overlapping_line_count_ignores_trailing_padding() {
        let before = ["% printf 'a\\nb\\n'", "a", "b", "% "];
        let after = ["% printf 'a\\nb\\n'             ", "a", "b", "% "];
        assert_eq!(overlapping_line_count(&before, &after), 4);
    }

    #[test]
    fn normalize_command_output_strips_prompt_and_echo() {
        let raw = "                                                                                                                \njesse@archl:~\n% date +%s\n1777993734\n                                                                                                                \njesse@archl:~\n% ";
        assert_eq!(normalize_command_output(raw, "date +%s"), "1777993734");
    }

    #[test]
    fn normalize_command_output_keeps_multiline_body() {
        let raw = "jesse@archl:~\n% printf 'a\\nb\\n'                                                           \na\nb\n                                                                                                                \njesse@archl:~\n% ";
        assert_eq!(normalize_command_output(raw, "printf 'a\\nb\\n'"), "a\nb");
    }
}
