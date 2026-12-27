use std::collections::HashMap;
use std::io::{self, BufRead, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{LazyLock, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout};

use crate::herdr::{
    AgentSession, AgentSnapshot, HerdrSpace, HerdrTab, Layout, STATUS_BLOCKED, STATUS_DONE,
    STATUS_IDLE, STATUS_WORKING, Sent, codex_session_in,
};

pub const ENV_REX_BLOCK: &str = "REX_BLOCK";
const REX: &str = "rex";
const WORKER_SCRIPT: &str = include_str!("rex_worker.lua");
const WORKER_MAX_AGE: Duration = Duration::from_secs(10 * 60);
const WORKER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const APP_CLAUDE: &str = "claude-code";
const APP_CODEX: &str = "codex";
const START_WAIT: Duration = Duration::from_secs(10);
const STOP_WAIT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(250);
const NAME_TIMEOUT: Duration = Duration::from_secs(10);
const PASTE_START: &str = "\x1b[200~";
const PASTE_END: &str = "\x1b[201~";
const CAPTURE_CHUNK_BYTES: usize = 960 * 1024;
const DOORBELL_BLOCK_EVENTS: [&str; 3] = [
    "program_status_changed",
    "program_status_removed",
    "process_changed",
];

#[derive(Clone, Copy, Debug, Default)]
pub struct Rex;

static WORKER: Mutex<Option<Worker>> = Mutex::new(None);
static SESSION_ERRORS: LazyLock<Mutex<HashMap<String, String>>> = LazyLock::new(Mutex::default);

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(REX);
    command
        .arg("--autostart=false")
        .args(args)
        .env_remove("REX_SESSION")
        .env_remove(ENV_REX_BLOCK);
    command
}

fn checked(args: &[&str], output: &Output) -> Result<Vec<u8>, String> {
    if output.status.success() {
        return Ok(output.stdout.clone());
    }
    Err(format!(
        "rex {} failed ({}): {}",
        args.join(" "),
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    ))
}

fn run(args: &[&str]) -> Result<Vec<u8>, String> {
    let output = command(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| format!("rex {}: {error}", args.join(" ")))?;
    checked(args, &output)
}

struct Worker {
    child: std::process::Child,
    responses: mpsc::Receiver<String>,
    stderr: Option<JoinHandle<Vec<u8>>>,
    started_at: Instant,
}

impl Worker {
    fn start() -> Result<Self, String> {
        let mut child = command(&["do", "-e", WORKER_SCRIPT])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("rex worker: {error}"))?;
        let stdout = child.stdout.take().ok_or("rex worker has no stdout")?;
        let mut stderr = child.stderr.take().ok_or("rex worker has no stderr")?;
        let (sender, responses) = mpsc::channel();
        std::thread::spawn(move || {
            for line in io::BufReader::new(stdout).lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    return;
                }
            }
        });
        let stderr = std::thread::spawn(move || {
            let mut output = Vec::new();
            let _ = stderr.read_to_end(&mut output);
            output
        });
        Ok(Self {
            child,
            responses,
            stderr: Some(stderr),
            started_at: Instant::now(),
        })
    }

    fn stopped(&mut self, reason: &str) -> String {
        let _ = self.child.kill();
        let stderr = self
            .stderr
            .take()
            .and_then(|reader| reader.join().ok())
            .unwrap_or_default();
        let stderr = String::from_utf8_lossy(&stderr);
        if stderr.trim().is_empty() {
            reason.to_owned()
        } else {
            stderr.trim().to_owned()
        }
    }

    fn request<T: for<'de> Deserialize<'de>>(
        &mut self,
        name: &str,
        args: &Value,
    ) -> Result<T, String> {
        let mut request = json!({"name": name, "args": args}).to_string();
        request.push('\n');
        let stdin = self.child.stdin.as_mut().ok_or("rex worker has no stdin")?;
        if let Err(error) = stdin.write_all(request.as_bytes()) {
            return Err(self.stopped(&error.to_string()));
        }
        match self.responses.recv_timeout(WORKER_READ_TIMEOUT) {
            Ok(response) => {
                serde_json::from_str(&response).map_err(|error| format!("unexpected JSON: {error}"))
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                Err(format!("no answer within {WORKER_READ_TIMEOUT:?}"))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(self.stopped("worker output closed")),
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read<T: for<'de> Deserialize<'de>>(name: &str, args: &Value) -> Result<T, String> {
    let mut worker = WORKER.lock().map_err(|error| error.to_string())?;
    if worker
        .as_ref()
        .is_some_and(|active| active.started_at.elapsed() >= WORKER_MAX_AGE)
    {
        worker.take();
    }
    let active = match worker.as_mut() {
        Some(active) => active,
        None => worker.insert(Worker::start()?),
    };
    let result = active.request(name, args);
    if result.is_err() {
        worker.take();
    }
    drop(worker);
    result.map_err(|error| format!("rex worker {name}: {error}"))
}

fn block_call<T: for<'de> Deserialize<'de>>(
    session: &str,
    block: &str,
    method: &str,
    args: &Value,
) -> Result<T, String> {
    read(
        "block.method",
        &json!({"session_id": session, "block_id": block, "method": method, "args": args}),
    )
}

#[derive(Deserialize)]
struct ProgramStatus {
    records: Vec<StatusRecord>,
}

#[derive(Deserialize)]
struct StatusRecord {
    #[serde(default)]
    id: String,
    state: String,
    #[serde(default)]
    app: Option<String>,
    updated_at: Option<String>,
}

impl StatusRecord {
    fn revision(&self) -> Result<u64, String> {
        let updated_at = self
            .updated_at
            .as_deref()
            .ok_or("rex status has no updated_at")?;
        let timestamp =
            time::OffsetDateTime::parse(updated_at, &time::format_description::well_known::Rfc3339)
                .map_err(|error| format!("invalid rex status updated_at: {error}"))?;
        u64::try_from(timestamp.unix_timestamp_nanos())
            .map_err(|error| format!("rex status updated_at is out of range: {error}"))
    }

    fn has_progressed(&self, revision: u64) -> Result<bool, String> {
        Ok(self.state == STATUS_WORKING || self.revision()? > revision)
    }
}

#[derive(Deserialize)]
struct Foreground {
    pid: u32,
    #[serde(default)]
    cwd: Option<String>,
}

#[derive(Deserialize)]
struct Modes {
    modes: Vec<Mode>,
}

#[derive(Deserialize)]
struct Mode {
    name: String,
    set: bool,
}

#[derive(Deserialize)]
struct Size {
    rows: usize,
}

#[derive(Deserialize)]
struct Screen {
    content: String,
    id: Option<u64>,
}

#[derive(Deserialize)]
struct ScreenChunk {
    data: String,
    eof: bool,
}

#[derive(Deserialize)]
struct Terminal {
    #[serde(rename = "session_id")]
    session: String,
    #[serde(rename = "window_id")]
    window: String,
    #[serde(rename = "block_id")]
    block: String,
    status: Option<StatusRecord>,
    foreground: Option<Foreground>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Entry {
    Session {
        session_id: String,
        label: String,
    },
    Window {
        session_id: String,
        window_id: String,
        label: String,
    },
    Terminal(Terminal),
}

fn program_state(session: &str, block: &str) -> Result<Option<StatusRecord>, String> {
    let status: ProgramStatus = block_call(session, block, "program_status", &json!({}))?;
    Ok(status
        .records
        .into_iter()
        .find(|record| record.id.is_empty()))
}

fn state(session: &str, block: &str) -> Result<StatusRecord, String> {
    program_state(session, block)?
        .ok_or_else(|| format!("rex block {block} reports no program status"))
}

fn session_of(block: &str) -> Result<String, String> {
    read("session_of", &json!({"block": block}))
}

fn view() -> Result<(Layout, Vec<Terminal>), String> {
    let entries: Vec<Entry> = read("topology", &json!({}))?;
    let mut layout = Layout::default();
    let mut terminals = Vec::new();
    let mut window_index = 0;
    for entry in entries {
        match entry {
            Entry::Session { session_id, label } => {
                if label.trim().is_empty() {
                    return Err(format!("rex session {session_id} has no label"));
                }
                window_index = 0;
                layout.spaces.push(HerdrSpace {
                    space_id: session_id.into(),
                    label,
                });
            }
            Entry::Window {
                session_id,
                window_id,
                label,
            } => {
                window_index += 1;
                let label = label.trim();
                layout.tabs.push(HerdrTab {
                    tab_id: window_id.into(),
                    space_id: session_id.into(),
                    label: if label.is_empty() {
                        window_index.to_string()
                    } else {
                        label.to_owned()
                    },
                });
            }
            Entry::Terminal(terminal) => terminals.push(terminal),
        }
    }
    Ok((layout, terminals))
}

fn claude_config_dir(pid: u32) -> Result<Option<PathBuf>, String> {
    let path = Path::new("/proc").join(pid.to_string()).join("environ");
    let environ = match std::fs::read(&path) {
        Ok(environ) => environ,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    if let Some(dir) = environ
        .split(|byte| *byte == 0)
        .find_map(|entry| entry.strip_prefix(b"CLAUDE_CONFIG_DIR="))
    {
        return Ok(Some(PathBuf::from(
            String::from_utf8_lossy(dir).into_owned(),
        )));
    }
    std::env::var_os(crate::ENV_HOME)
        .map(|home| Some(Path::new(&home).join(".claude")))
        .ok_or_else(|| "HOME is not configured".to_owned())
}

fn claude_session(pid: u32) -> Result<Option<String>, String> {
    let Some(dir) = claude_config_dir(pid)? else {
        return Ok(None);
    };
    let path = dir.join("sessions").join(format!("{pid}.json"));
    let text = match std::fs::read(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    serde_json::from_slice::<Value>(&text)
        .map_err(|error| format!("{} is malformed: {error}", path.display()))?
        .get("sessionId")
        .and_then(Value::as_str)
        .map(|id| Some(id.to_owned()))
        .ok_or_else(|| format!("{} has no sessionId", path.display()))
}

fn agent_session(vendor: &str, pid: u32) -> Result<Option<String>, String> {
    if vendor == crate::VENDOR_CLAUDE {
        claude_session(pid)
    } else {
        codex_session_in(&Path::new("/proc").join(pid.to_string()).join("fd"))
    }
}

fn report_session_error(block: &str, error: Option<String>) -> Result<(), String> {
    let previous = {
        let mut reported = SESSION_ERRORS.lock().map_err(|error| error.to_string())?;
        match error.clone() {
            Some(error) => reported.insert(block.to_owned(), error),
            None => reported.remove(block),
        }
    };
    if let Some(error) = error.filter(|error| previous.as_ref() != Some(error)) {
        crate::bridge_eprintln!("rex terminal {block} is not mirrored: {error}");
    }
    Ok(())
}

fn agent(terminal: Terminal) -> Result<Option<AgentSnapshot>, String> {
    let Some(record) = terminal.status else {
        return Ok(None);
    };
    let vendor = match record.app.as_deref() {
        Some(APP_CLAUDE) => crate::VENDOR_CLAUDE,
        Some(APP_CODEX) => crate::VENDOR_CODEX,
        _ => return Ok(None),
    };
    let (session, cwd) = match terminal.foreground {
        Some(foreground) => {
            let (session, error) = match agent_session(vendor, foreground.pid) {
                Ok(session) => (session, None),
                Err(error) => (None, Some(error)),
            };
            report_session_error(&terminal.block, error)?;
            (session, foreground.cwd)
        }
        None => (None, None),
    };
    Ok(Some(AgentSnapshot {
        agent: Some(vendor.to_owned()),
        terminal_id: terminal.block.into(),
        agent_status: record.state,
        tab_id: terminal.window.into(),
        space_id: terminal.session.into(),
        cwd,
        session: session.map(|value| AgentSession {
            agent: vendor.to_owned(),
            value,
        }),
    }))
}

fn wait_for_state(
    session: &str,
    block: &str,
    bound: Duration,
    done: impl Fn(&StatusRecord) -> Result<bool, String>,
) -> Result<Option<String>, String> {
    let start = Instant::now();
    loop {
        let now = state(session, block)?;
        if done(&now)? {
            return Ok(None);
        }
        if start.elapsed() >= bound {
            return Ok(Some(now.state));
        }
        std::thread::sleep(POLL);
    }
}

fn rings_doorbell(event: &Value) -> bool {
    let kind = event
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if kind != "session_event" {
        return kind.starts_with("session_");
    }
    let inner = event.pointer("/payload/event/type").and_then(Value::as_str);
    match inner {
        Some("block_event") => event
            .pointer("/payload/event/payload/name")
            .and_then(Value::as_str)
            .is_some_and(|name| DOORBELL_BLOCK_EVENTS.contains(&name)),
        Some(inner) => {
            inner.starts_with("session_") || inner.starts_with("window_") || inner == "block_closed"
        }
        None => false,
    }
}

pub struct RexSubscription {
    _child: Child,
    lines: Lines<BufReader<ChildStdout>>,
}

async fn rename_window_within(window: &str, label: &str) -> Result<(), String> {
    let args = ["window", "rename", "--", window, label];
    let mut command = tokio::process::Command::from(command(&args));
    command.stdin(Stdio::null()).kill_on_drop(true);
    let output = tokio::time::timeout(NAME_TIMEOUT, command.output())
        .await
        .map_err(|_| {
            format!(
                "rex window rename timed out after {} s",
                NAME_TIMEOUT.as_secs()
            )
        })?
        .map_err(|error| format!("rex window rename: {error}"))?;
    checked(&args, &output).map(drop)
}

fn rex_id<'a>(id: &'a str, kind: &str) -> Option<&'a str> {
    id.strip_prefix(kind)?.strip_prefix(':').filter(|uuid| {
        uuid.len() == 36
            && uuid
                .bytes()
                .all(|byte| byte == b'-' || byte.is_ascii_hexdigit())
    })
}

impl crate::Host for Rex {
    type Subscription = RexSubscription;

    fn is_space_id(id: &str) -> bool {
        rex_id(id, "session").is_some()
    }

    fn is_tab_id(id: &str) -> bool {
        rex_id(id, "window").is_some()
    }

    fn is_terminal_id(id: &str) -> bool {
        rex_id(id, "block").is_some()
    }

    fn short_id(id: &str) -> String {
        let uuid = rex_id(id, "session")
            .or_else(|| rex_id(id, "window"))
            .unwrap_or(id);
        uuid.chars()
            .skip(uuid.chars().count().saturating_sub(10))
            .collect()
    }

    fn terminal_from_env() -> Result<Option<String>, String> {
        std::env::var_os(ENV_REX_BLOCK)
            .map(|block| {
                block
                    .into_string()
                    .map_err(|_| format!("{ENV_REX_BLOCK} is not valid UTF-8"))
            })
            .transpose()
    }

    fn layout(&self) -> Result<Layout, String> {
        view().map(|(layout, _)| layout)
    }

    fn topology(&self) -> Result<(Vec<AgentSnapshot>, Layout), String> {
        let (layout, terminals) = view()?;
        let mut agents = Vec::new();
        for terminal in terminals {
            agents.extend(agent(terminal)?);
        }
        Ok((agents, layout))
    }

    fn read_screen(&self, terminal: &str) -> Result<String, String> {
        let session = session_of(terminal)?;
        let size: Size = block_call(&session, terminal, "size", &json!({}))?;
        let Screen { mut content, id } = block_call(
            &session,
            terminal,
            "format",
            &json!({"format": "text", "max_bytes": CAPTURE_CHUNK_BYTES}),
        )?;
        if let Some(id) = id {
            loop {
                let chunk: ScreenChunk = block_call(
                    &session,
                    terminal,
                    "blob_read",
                    &json!({"id": id, "offset": content.len(), "max_bytes": CAPTURE_CHUNK_BYTES}),
                )?;
                content.push_str(&chunk.data);
                if chunk.eof {
                    break;
                }
            }
        }
        let mut lines: Vec<&str> = content.lines().rev().take(size.rows).collect();
        lines.reverse();
        Ok(lines.join("\n"))
    }

    async fn subscribe(&self) -> Result<RexSubscription, String> {
        tokio::task::spawn_blocking(|| -> Result<(), String> {
            WORKER.lock().map_err(|error| error.to_string())?.take();
            read::<Value>("session.list", &json!({})).map(drop)
        })
        .await
        .map_err(|error| format!("rex subscription task failed: {error}"))??;
        let mut child = tokio::process::Command::from(command(&["events", "--all", "--json"]))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| format!("rex events: {error}"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "rex events has no stdout".to_owned())?;
        Ok(RexSubscription {
            _child: child,
            lines: BufReader::new(stdout).lines(),
        })
    }

    async fn next_doorbell(subscription: &mut RexSubscription) -> Result<(), String> {
        loop {
            let line = subscription
                .lines
                .next_line()
                .await
                .map_err(|error| format!("rex event stream: {error}"))?
                .ok_or_else(|| "rex event stream closed".to_owned())?;
            let event: Value = serde_json::from_str(&line)
                .map_err(|error| format!("rex event stream sent malformed JSON: {error}"))?;
            if rings_doorbell(&event) {
                return Ok(());
            }
        }
    }

    fn send(&self, terminal: &str, text: &str, _force: bool) -> Result<Sent, String> {
        let session = session_of(terminal)?;
        let status = state(&session, terminal)?;
        let turn = status.revision()?;
        let modes: Modes = block_call(&session, terminal, "modes", &json!({}))?;
        let pasted = if modes
            .modes
            .iter()
            .any(|mode| mode.name == "bracketed_paste" && mode.set)
        {
            format!("{PASTE_START}{text}{PASTE_END}")
        } else {
            text.to_owned()
        };
        run(&["send", "-s", &session, "-b", terminal, "--", &pasted])?;
        run(&["send-key", "-s", &session, "-b", terminal, "enter"])?;
        let started = if matches!(status.state.as_str(), STATUS_IDLE | STATUS_DONE) {
            Some(
                wait_for_state(&session, terminal, START_WAIT, |now| {
                    now.has_progressed(turn)
                })?
                .is_none(),
            )
        } else {
            None
        };
        Ok(Sent {
            started,
            status: Some(status.state),
            turn,
        })
    }

    fn keys(&self, terminal: &str, keys: &[&str]) -> Result<(), String> {
        let session = session_of(terminal)?;
        let mut args = vec!["send-key", "-s", &session, "-b", terminal, "--"];
        args.extend_from_slice(keys);
        run(&args).map(drop)
    }

    fn turn(&self, terminal: &str) -> Result<(Option<String>, u64), String> {
        let record = state(&session_of(terminal)?, terminal)?;
        let turn = record.revision()?;
        Ok((Some(record.state), turn))
    }

    fn interrupt(&self, terminal: &str) -> Result<(), String> {
        let session = session_of(terminal)?;
        run(&["send-key", "-s", &session, "-b", terminal, "escape"])?;
        wait_for_state(&session, terminal, STOP_WAIT, |now| {
            Ok(!matches!(
                now.state.as_str(),
                STATUS_WORKING | STATUS_BLOCKED
            ))
        })?
        .map_or(Ok(()), |now| {
            Err(format!("rex terminal {terminal} still {now} after Esc"))
        })
    }

    fn rename_tab(&self, tab_id: &str, label: &str) -> Result<(), String> {
        run(&["window", "rename", "--", tab_id, label]).map(drop)
    }

    fn rename_space(&self, space_id: &str, label: &str) -> Result<(), String> {
        run(&["session", "rename", "--", space_id, label]).map(drop)
    }

    fn close_tab(&self, tab_id: &str) -> Result<(), String> {
        run(&["window", "close", "--", tab_id]).map(drop)
    }

    fn close_space(&self, space_id: &str) -> Result<(), String> {
        run(&["session", "kill", "--", space_id]).map(drop)
    }

    async fn name_tab(&self, tab_id: &str, name: &str) -> Result<(), String> {
        rename_window_within(tab_id, name).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use serde_json::{Value, json};

    use super::{
        APP_CLAUDE, APP_CODEX, Foreground, SESSION_ERRORS, STOP_WAIT, StatusRecord, Terminal,
        agent, rings_doorbell, run,
    };
    use crate::Host;

    fn session_event(event: &serde_json::Value) -> serde_json::Value {
        json!({"type": "session_event", "payload": {"session_id": "session:01a23056-79aa-7163-ba71-ddf38b7b1698", "event": event}})
    }

    fn block_event(name: &str) -> serde_json::Value {
        session_event(
            &json!({"type": "block_event", "payload": {"block_id": "block:01a23056-79aa-786c-afbb-c9696ba9fadc", "creator_name": "com.superlogical.terminal", "name": name, "payload": {}}}),
        )
    }

    #[test]
    fn rex_doorbell_rings_for_topology_and_agent_events_only() {
        let cases = [
            (
                json!({"type": "session_created", "payload": {"session": {"session_id": "session:01a23056-79aa-7163-ba71-ddf38b7b1698", "label": "testrun-probe"}}}),
                true,
            ),
            (json!({"type": "session_destroyed", "payload": {}}), true),
            (
                session_event(
                    &json!({"type": "session_label_changed", "payload": {"label": "testrun-probe2"}}),
                ),
                true,
            ),
            (
                session_event(
                    &json!({"type": "window_created", "payload": {"window_id": "window:01a23056-79c8-7f07-aceb-0ccc156e0509", "label": "testrun-w2"}}),
                ),
                true,
            ),
            (
                session_event(
                    &json!({"type": "window_label_changed", "payload": {"window_id": "window:01a23056-79c8-7f07-aceb-0ccc156e0509", "label": "testrun-w3"}}),
                ),
                true,
            ),
            (
                session_event(
                    &json!({"type": "window_closed", "payload": {"window_id": "window:01a23056-79c8-7f07-aceb-0ccc156e0509"}}),
                ),
                true,
            ),
            (
                session_event(
                    &json!({"type": "block_closed", "payload": {"block_id": "block:01a23056-79c7-7bad-bfff-5d4e027ee397"}}),
                ),
                true,
            ),
            (block_event("program_status_changed"), true),
            (block_event("program_status_removed"), true),
            (block_event("process_changed"), true),
            (block_event("size_changed"), false),
            (block_event("pwd_changed"), false),
            (block_event("title_changed"), false),
            (
                session_event(&json!({"type": "client_connected", "payload": {}})),
                false,
            ),
            (
                session_event(&json!({"type": "client_disconnected", "payload": {}})),
                false,
            ),
            (
                session_event(&json!({"type": "block_owner_changed", "payload": {}})),
                false,
            ),
            (json!({"type": "client_joined", "payload": {}}), false),
            (json!({"type": "client_left", "payload": {}}), false),
        ];
        for (event, rings) in cases {
            assert_eq!(rings_doorbell(&event), rings, "{event}");
        }
    }

    #[test]
    fn status_progress_detects_a_turn_that_finished_between_polls() {
        let before: StatusRecord = serde_json::from_value(json!({
            "state": "idle",
            "updated_at": "2026-01-01T09:00:00.000000001+09:00",
        }))
        .unwrap();
        let revision = before.revision().unwrap();
        for (state, updated_at, progressed) in [
            ("idle", "2026-01-01T00:00:00.000000001Z", false),
            ("idle", "2026-01-01T00:00:00.000000002Z", true),
            ("done", "2026-01-01T00:00:00.000000002Z", true),
            ("working", "2026-01-01T00:00:00.000000002Z", true),
        ] {
            let current: StatusRecord =
                serde_json::from_value(json!({"state": state, "updated_at": updated_at})).unwrap();
            assert_eq!(current.has_progressed(revision).unwrap(), progressed);
        }
    }

    fn sample_terminal(block: &str, app: &str, pid: u32) -> Terminal {
        Terminal {
            session: "session:00000000-0000-4000-8000-000000000001".into(),
            window: "window:00000000-0000-4000-8000-000000000001".into(),
            block: block.into(),
            status: Some(StatusRecord {
                id: String::new(),
                state: "idle".into(),
                app: Some(app.into()),
                updated_at: None,
            }),
            foreground: Some(Foreground {
                pid,
                cwd: Some("/tmp".into()),
            }),
        }
    }

    #[test]
    fn unreadable_codex_session_is_logged_once_and_other_agents_still_list() {
        let hidden = "block:00000000-0000-4000-8000-0000000000c0";
        let other = "block:00000000-0000-4000-8000-0000000000c1";
        let first = agent(sample_terminal(hidden, APP_CODEX, 1))
            .expect("unreadable Codex stays listed")
            .expect("Codex with a foreground process is an agent");
        assert_eq!(first.session, None);
        assert_eq!(first.terminal_id, hidden);
        let again = agent(sample_terminal(hidden, APP_CODEX, 1))
            .expect("the same unreadability is still listed")
            .expect("Codex with a foreground process is an agent");
        assert_eq!(again.session, None);
        let listed = agent(sample_terminal(other, APP_CLAUDE, std::process::id()))
            .expect("a readable sibling stays listed")
            .expect("Claude with a foreground process is an agent");
        assert_eq!(listed.terminal_id, other);
        let (hidden_error, has_other) = {
            let reported = SESSION_ERRORS.lock().expect("session error map");
            (reported.get(hidden).cloned(), reported.contains_key(other))
        };
        assert_eq!(
            hidden_error.as_deref(),
            Some("read /proc/1/fd: Permission denied (os error 13)"),
        );
        assert!(!has_other);
    }

    #[test]
    fn rex_interrupt_of_a_sleeping_terminal_fails_without_waiting_out_the_stop_window()
    -> Result<(), String> {
        let label = format!("testrun-rex-interrupt-{}", std::process::id());
        let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
        let cwd = cwd.display().to_string();
        let created: serde_json::Value = serde_json::from_slice(&run(&[
            "new", &label, "-c", &cwd, "--window", &label, "--json", "--", "sleep", "60",
        ])?)
        .map_err(|error| error.to_string())?;
        let session = created
            .get("session_id")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("rex new returned no session_id: {created}"))?
            .to_owned();
        let block = created
            .pointer("/initial_windows/0/block_ids/0")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("rex new returned no block_id: {created}"))?
            .to_owned();
        let begun = Instant::now();
        let interrupted = crate::Rex.interrupt(&block);
        let waited = begun.elapsed();
        crate::Rex.close_space(&session)?;
        assert!(
            waited < STOP_WAIT,
            "interrupt waited {waited:?} for {interrupted:?}"
        );
        assert!(
            interrupted
                .as_ref()
                .is_err_and(|error| !error.contains("no answer within")),
            "{interrupted:?}"
        );
        Ok(())
    }

    #[test]
    fn rex_windows_sharing_their_first_ten_characters_get_distinct_channel_names() {
        let session = "session:01a1ebb4-c033-7e61-a233-14643f54fa8f";
        let first = "window:01a1ebb4-c046-790f-8ae8-474b07fbebfd";
        let second = "window:01a1ebb4-c09e-7b3b-aab4-a226a9144649";
        assert_eq!(first[..17], second[..17]);
        assert_eq!(
            crate::slack_channel_name("default", session, "tab", first),
            Ok("default-643f54fa8f-tab-4b07fbebfd".to_owned())
        );
        assert_ne!(
            crate::slack_channel_name("default", session, "tab", first),
            crate::slack_channel_name("default", session, "tab", second)
        );
    }
}
