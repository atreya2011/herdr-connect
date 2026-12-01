use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout};

use crate::herdr::{
    AgentSession, AgentSnapshot, HerdrSpace, HerdrTab, Layout, STATUS_BLOCKED, STATUS_DONE,
    STATUS_IDLE, STATUS_WORKING, Sent, codex_session_in,
};

const REX: &str = "rex";
const TERMINAL: &str = "com.superlogical.terminal";
const APP_CLAUDE: &str = "claude-code";
const APP_CODEX: &str = "codex";
const START_WAIT: Duration = Duration::from_secs(10);
const STOP_WAIT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(250);
const NAME_TIMEOUT: Duration = Duration::from_secs(10);
const PASTE_START: &str = "\x1b[200~";
const PASTE_END: &str = "\x1b[201~";
const DOORBELL_BLOCK_EVENTS: [&str; 3] = [
    "program_status_changed",
    "program_status_removed",
    "process_changed",
];

#[derive(Clone, Copy, Debug, Default)]
pub struct Rex;

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(REX);
    command
        .arg("--autostart=false")
        .args(args)
        .env_remove("REX_SESSION")
        .env_remove("REX_BLOCK");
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

fn json<T: for<'de> Deserialize<'de>>(args: &[&str]) -> Result<T, String> {
    serde_json::from_slice(&run(args)?)
        .map_err(|error| format!("rex {} returned unexpected JSON: {error}", args.join(" ")))
}

fn block_call<T: for<'de> Deserialize<'de>>(
    session: &str,
    block: &str,
    method: &str,
) -> Result<T, String> {
    json(&["block", "call", "-s", session, "-b", block, method])
}

#[derive(Deserialize)]
struct Sessions {
    sessions: Vec<SessionEntry>,
}

#[derive(Deserialize)]
struct SessionEntry {
    session_id: String,
    label: String,
}

#[derive(Deserialize)]
struct SessionView {
    #[serde(default)]
    windows: Vec<Window>,
}

#[derive(Deserialize)]
struct Window {
    #[serde(rename = "window_id")]
    id: String,
    #[serde(default)]
    label: String,
    layers: Vec<Layer>,
}

#[derive(Deserialize)]
struct Layer {
    blocks: Vec<Block>,
}

#[derive(Deserialize)]
struct Block {
    block_id: String,
    creator_name: String,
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
}

#[derive(Deserialize)]
struct Process {
    foreground: Option<Foreground>,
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
struct Inspected {
    session_id: String,
}

struct Terminal {
    session: String,
    window: String,
    block: String,
}

fn program_state(session: &str, block: &str) -> Result<Option<StatusRecord>, String> {
    let status: ProgramStatus = block_call(session, block, "program_status")?;
    Ok(status
        .records
        .into_iter()
        .find(|record| record.id.is_empty()))
}

fn state(session: &str, block: &str) -> Result<String, String> {
    program_state(session, block)?
        .map(|record| record.state)
        .ok_or_else(|| format!("rex block {block} reports no program status"))
}

fn session_of(block: &str) -> Result<String, String> {
    json::<Inspected>(&["block", "inspect", block, "--json"]).map(|found| found.session_id)
}

fn view() -> Result<(Layout, Vec<Terminal>), String> {
    let mut layout = Layout::default();
    let mut terminals = Vec::new();
    for session in json::<Sessions>(&["ls", "--json"])?.sessions {
        if session.label.trim().is_empty() {
            return Err(format!("rex session {} has no label", session.session_id));
        }
        let view: SessionView = json(&["session", "inspect", &session.session_id, "--json"])?;
        for (index, window) in view.windows.into_iter().enumerate() {
            let label = window.label.trim();
            layout.tabs.push(HerdrTab {
                tab_id: window.id.as_str().into(),
                space_id: session.session_id.as_str().into(),
                label: if label.is_empty() {
                    (index + 1).to_string()
                } else {
                    label.to_owned()
                },
            });
            terminals.extend(
                window
                    .layers
                    .into_iter()
                    .flat_map(|layer| layer.blocks)
                    .filter(|block| block.creator_name == TERMINAL)
                    .map(|block| Terminal {
                        session: session.session_id.clone(),
                        window: window.id.clone(),
                        block: block.block_id,
                    }),
            );
        }
        layout.spaces.push(HerdrSpace {
            space_id: session.session_id.into(),
            label: session.label,
        });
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

fn agent(terminal: Terminal) -> Result<Option<AgentSnapshot>, String> {
    let Some(record) = program_state(&terminal.session, &terminal.block)? else {
        return Ok(None);
    };
    let vendor = match record.app.as_deref() {
        Some(APP_CLAUDE) => crate::VENDOR_CLAUDE,
        Some(APP_CODEX) => crate::VENDOR_CODEX,
        _ => return Ok(None),
    };
    let process: Process = block_call(&terminal.session, &terminal.block, "process")?;
    let (session, cwd) = match process.foreground {
        Some(foreground) => (
            if vendor == crate::VENDOR_CLAUDE {
                claude_session(foreground.pid)?
            } else {
                codex_session_in(
                    &Path::new("/proc")
                        .join(foreground.pid.to_string())
                        .join("fd"),
                )?
            },
            foreground.cwd,
        ),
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
    done: impl Fn(&str) -> bool,
) -> Result<Option<String>, String> {
    let start = Instant::now();
    loop {
        let now = state(session, block)?;
        if done(&now) {
            return Ok(None);
        }
        if start.elapsed() >= bound {
            return Ok(Some(now));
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
        std::env::var_os("REX_BLOCK")
            .map(|block| {
                block
                    .into_string()
                    .map_err(|_| "REX_BLOCK is not valid UTF-8".to_owned())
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
        let size: Size = block_call(&session, terminal, "size")?;
        let captured = run(&["capture", "-s", &session, "-b", terminal])?;
        let captured = String::from_utf8_lossy(&captured);
        let lines: Vec<&str> = captured.lines().collect();
        Ok(lines[lines.len().saturating_sub(size.rows)..].join("\n"))
    }

    async fn subscribe(&self) -> Result<RexSubscription, String> {
        tokio::task::spawn_blocking(|| run(&["ls", "--json"]))
            .await
            .map_err(|error| format!("rex ls task failed: {error}"))??;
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
        let modes: Modes = block_call(&session, terminal, "modes")?;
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
        let started = if matches!(status.as_str(), STATUS_IDLE | STATUS_DONE) {
            Some(
                wait_for_state(&session, terminal, START_WAIT, |now| now == STATUS_WORKING)?
                    .is_none(),
            )
        } else {
            None
        };
        Ok(Sent {
            started,
            status: Some(status),
            turn: 0,
        })
    }

    fn keys(&self, terminal: &str, keys: &[&str]) -> Result<(), String> {
        let session = session_of(terminal)?;
        let mut args = vec!["send-key", "-s", &session, "-b", terminal, "--"];
        args.extend_from_slice(keys);
        run(&args).map(drop)
    }

    fn turn(&self, terminal: &str) -> Result<(Option<String>, u64), String> {
        Ok((Some(state(&session_of(terminal)?, terminal)?), 0))
    }

    fn interrupt(&self, terminal: &str) -> Result<(), String> {
        let session = session_of(terminal)?;
        run(&["send-key", "-s", &session, "-b", terminal, "escape"])?;
        wait_for_state(&session, terminal, STOP_WAIT, |now| {
            !matches!(now, STATUS_WORKING | STATUS_BLOCKED)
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
    use serde_json::json;

    use super::rings_doorbell;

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
