use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::BuildHasher;
use std::io::{BufRead, BufReader, Write};
use std::ops::Deref;
use std::os::unix::net::{SocketAddr, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

pub const STATUS_IDLE: &str = "idle";
pub const STATUS_WORKING: &str = "working";
pub const STATUS_BLOCKED: &str = "blocked";
pub const STATUS_DONE: &str = "done";

pub const TEST_RUN_PREFIX: &str = "testrun-";

pub const SESSION_LABEL: &str = "herdr-connect.session";
pub const ENV_HC_TERMINAL_ID: &str = "HC_TERMINAL_ID";

const LAYOUT_DOC: &str = "herdr-app";
const TAB_LABEL: &str = "herdr.tab";
const APP_CLAUDE: &str = "claude-code";
const APP_CODEX: &str = "codex";
const LIVE: &str = "live";

const RPC_ID_KEY: &str = "id";
const ERROR_CODE_KEY: &str = "code";
const ERROR_KEY: &str = "error";
const ERROR_MESSAGE_KEY: &str = "message";
const RPC_READ_TIMEOUT: Duration = Duration::from_secs(10);
const SEND_READ_TIMEOUT: Duration = Duration::from_secs(75);
const INTERRUPT_WATCH: Duration = Duration::from_secs(10);
const INTERRUPT_STOPPED: &str = "stopped";
const HERDR_APP_TIMEOUT: Duration = Duration::from_secs(10);

static RPC_SEQUENCE: AtomicU64 = AtomicU64::new(0);

macro_rules! herdr_id {
    ($name:ident) => {
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl Deref for $name {
            type Target = str;
            fn deref(&self) -> &str {
                &self.0
            }
        }

        impl Borrow<str> for $name {
            fn borrow(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.0)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_owned())
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl PartialEq<str> for $name {
            fn eq(&self, other: &str) -> bool {
                self.0 == other
            }
        }

        impl PartialEq<&str> for $name {
            fn eq(&self, other: &&str) -> bool {
                self.0 == *other
            }
        }

        impl PartialEq<String> for $name {
            fn eq(&self, other: &String) -> bool {
                &self.0 == other
            }
        }
    };
}

herdr_id!(SpaceId);
herdr_id!(TabId);
herdr_id!(TerminalId);

fn next_rpc_id() -> String {
    format!(
        "herdr-connect:{}:{}",
        std::process::id(),
        RPC_SEQUENCE.fetch_add(1, Ordering::Relaxed) + 1
    )
}

fn hc_socket_path() -> Result<PathBuf, String> {
    if let Some(path) = std::env::var_os("HC_SOCKET").filter(|path| !path.is_empty()) {
        return Ok(PathBuf::from(path));
    }
    std::env::var_os("XDG_RUNTIME_DIR")
        .filter(|dir| !dir.is_empty())
        .map(|dir| Path::new(&dir).join("herdr-core/default.sock"))
        .ok_or_else(|| "XDG_RUNTIME_DIR is not configured and HC_SOCKET is unset".to_owned())
}

fn rpc_error(method: &str, error: &Value) -> String {
    format!(
        "hc {method} failed: {}: {}",
        error
            .pointer("/data/kind")
            .and_then(Value::as_str)
            .map_or_else(
                || error
                    .get(ERROR_CODE_KEY)
                    .unwrap_or(&Value::Null)
                    .to_string(),
                str::to_owned
            ),
        error
            .get(ERROR_MESSAGE_KEY)
            .and_then(Value::as_str)
            .unwrap_or("unknown error")
    )
}

fn connect_blocking(path: &Path, timeout: Duration) -> Result<UnixStream, String> {
    let address = SocketAddr::from_pathname(path).map_err(|e| e.to_string())?;
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(UnixStream::connect_addr(&address));
    });
    receiver
        .recv_timeout(timeout)
        .map_err(|_| format!("connect to {} timed out", path.display()))?
        .map_err(|e| format!("connect to {} failed: {e}", path.display()))
}

fn read_response(method: &str, id: &str, stream: impl std::io::Read) -> Result<Value, String> {
    let mut line = String::new();
    BufReader::new(stream)
        .read_line(&mut line)
        .map_err(|e| e.to_string())?;
    let response: Value = serde_json::from_str(&line).map_err(|e| e.to_string())?;
    if let Some(error) = response.get(ERROR_KEY) {
        return Err(rpc_error(method, error));
    }
    let returned_id = response
        .get(RPC_ID_KEY)
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    if returned_id != id {
        return Err(format!(
            "{method} returned response id {returned_id} for request {id}"
        ));
    }
    response
        .get("result")
        .cloned()
        .ok_or_else(|| format!("{method} response has neither result nor error"))
}

pub fn hc_call(method: &str, params: &Value) -> Result<Value, String> {
    hc_call_within(method, params, RPC_READ_TIMEOUT)
}

fn hc_call_within(method: &str, params: &Value, read_timeout: Duration) -> Result<Value, String> {
    let path = hc_socket_path()?;
    let id = next_rpc_id();
    let request = json!({"jsonrpc": "2.0", RPC_ID_KEY: id, "method": method, "params": params});
    let mut stream =
        connect_blocking(&path, Duration::from_secs(4)).map_err(|e| format!("hc {e}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(4)))
        .map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(read_timeout))
        .map_err(|e| e.to_string())?;
    writeln!(stream, "{request}").map_err(|e| e.to_string())?;
    read_response(method, &id, stream).map_err(|error| {
        if error.starts_with("hc ") {
            error
        } else {
            format!("hc {method} failed: {error}")
        }
    })
}

#[derive(Debug, PartialEq, Eq, Clone, Deserialize)]
pub struct AgentSession {
    pub agent: String,
    pub value: String,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct HerdrSpace {
    pub space_id: SpaceId,
    pub label: String,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct HerdrTab {
    pub tab_id: TabId,
    pub space_id: SpaceId,
    pub label: String,
}

#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct Layout {
    pub spaces: Vec<HerdrSpace>,
    pub tabs: Vec<HerdrTab>,
}

#[derive(Deserialize)]
struct LayoutDoc {
    spaces: Vec<DocSpace>,
}

#[derive(Deserialize)]
struct DocSpace {
    id: SpaceId,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    folder: Option<String>,
    tabs: Vec<DocTab>,
}

#[derive(Deserialize)]
struct DocTab {
    id: TabId,
    #[serde(default)]
    name: Option<String>,
}

fn display_name(name: Option<&str>) -> Option<String> {
    name.map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
}

fn folder_name(folder: &str) -> String {
    Path::new(folder).file_name().map_or_else(
        || folder.to_owned(),
        |name| name.to_string_lossy().into_owned(),
    )
}

fn parse_layout(result: &Value) -> Result<Layout, String> {
    if result.get("version").and_then(Value::as_u64) == Some(0) {
        return Err(format!("hc doc {LAYOUT_DOC} has never been written"));
    }
    let doc = LayoutDoc::deserialize(result.get("value").unwrap_or(&Value::Null))
        .map_err(|error| format!("hc doc {LAYOUT_DOC} is malformed: {error}"))?;
    let mut layout = Layout::default();
    for space in doc.spaces {
        let name = display_name(space.name.as_deref())
            .or_else(|| display_name(space.folder.as_deref().map(folder_name).as_deref()))
            .ok_or_else(|| {
                format!(
                    "hc doc {LAYOUT_DOC} space {} has neither a name nor a folder",
                    space.id
                )
            })?;
        for (index, tab) in space.tabs.into_iter().enumerate() {
            layout.tabs.push(HerdrTab {
                label: display_name(tab.name.as_deref()).unwrap_or_else(|| (index + 1).to_string()),
                tab_id: tab.id,
                space_id: space.id.clone(),
            });
        }
        layout.spaces.push(HerdrSpace {
            space_id: space.id,
            label: name,
        });
    }
    Ok(layout)
}

pub fn layout() -> Result<Layout, String> {
    parse_layout(&hc_call("doc.get", &json!({"name": LAYOUT_DOC}))?)
}

pub fn tab_list_result() -> Result<Vec<HerdrTab>, String> {
    layout().map(|layout| layout.tabs)
}

pub fn space_list_result() -> Result<Vec<HerdrSpace>, String> {
    layout().map(|layout| layout.spaces)
}

#[derive(Clone, Debug)]
pub struct AgentSnapshot {
    pub agent: Option<String>,
    pub terminal_id: TerminalId,
    pub agent_status: String,
    pub tab_id: TabId,
    pub space_id: SpaceId,
    pub cwd: Option<String>,
    pub session: Option<AgentSession>,
}

#[derive(Deserialize)]
struct HcTerminal {
    address: TerminalId,
    state: String,
    #[serde(default)]
    labels: HashMap<String, String>,
    #[serde(default)]
    status: Option<HcStatus>,
    #[serde(default)]
    foreground: Option<HcForeground>,
}

#[derive(Deserialize)]
struct HcStatus {
    #[serde(default)]
    app: Option<String>,
    state: String,
}

#[derive(Deserialize)]
struct HcForeground {
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    pid: Option<u32>,
}

pub fn codex_session_in(fd_dir: &Path) -> Result<Option<String>, String> {
    let entries = match std::fs::read_dir(fd_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read {}: {error}", fd_dir.display())),
    };
    for entry in entries {
        let entry = entry.map_err(|error| format!("read {}: {error}", fd_dir.display()))?;
        let Ok(target) = std::fs::read_link(entry.path()) else {
            continue;
        };
        let is_rollout = target
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("rollout-"))
            && target
                .extension()
                .is_some_and(|extension| extension == "jsonl")
            && target
                .components()
                .any(|part| part.as_os_str() == "sessions");
        if !is_rollout {
            continue;
        }
        let file = std::fs::File::open(&target)
            .map_err(|error| format!("open {}: {error}", target.display()))?;
        let mut first = Vec::new();
        BufReader::new(file)
            .read_until(b'\n', &mut first)
            .map_err(|error| format!("read {}: {error}", target.display()))?;
        if !first.ends_with(b"\n") {
            return Ok(None);
        }
        let meta: Value = serde_json::from_slice(&first)
            .map_err(|error| format!("{} has no session_meta line: {error}", target.display()))?;
        if meta.get("type").and_then(Value::as_str) != Some("session_meta") {
            return Err(format!(
                "{} does not start with session_meta",
                target.display()
            ));
        }
        return meta
            .pointer("/payload/id")
            .and_then(Value::as_str)
            .map(|id| Some(id.to_owned()))
            .ok_or_else(|| format!("{} session_meta has no payload.id", target.display()));
    }
    Ok(None)
}

fn agent_snapshot(terminal: HcTerminal, layout: &Layout) -> Result<Option<AgentSnapshot>, String> {
    if terminal.state != LIVE {
        return Ok(None);
    }
    let Some(status) = terminal.status else {
        return Ok(None);
    };
    let vendor = match status.app.as_deref() {
        Some(APP_CLAUDE) => crate::VENDOR_CLAUDE,
        Some(APP_CODEX) => crate::VENDOR_CODEX,
        _ => return Ok(None),
    };
    let Some(tab) = terminal
        .labels
        .get(TAB_LABEL)
        .and_then(|tab| layout.tabs.iter().find(|known| known.tab_id == *tab))
    else {
        return Ok(None);
    };
    let session = if vendor == crate::VENDOR_CLAUDE {
        terminal.labels.get(SESSION_LABEL).cloned()
    } else {
        match terminal
            .foreground
            .as_ref()
            .and_then(|foreground| foreground.pid)
        {
            Some(pid) => codex_session_in(&Path::new("/proc").join(pid.to_string()).join("fd"))?,
            None => None,
        }
    };
    Ok(Some(AgentSnapshot {
        agent: Some(vendor.to_owned()),
        agent_status: status.state,
        tab_id: tab.tab_id.clone(),
        space_id: tab.space_id.clone(),
        cwd: terminal.foreground.and_then(|foreground| foreground.cwd),
        session: session
            .filter(|session| !session.is_empty())
            .map(|value| AgentSession {
                agent: vendor.to_owned(),
                value,
            }),
        terminal_id: terminal.address,
    }))
}

fn agents_in(terminals: &Value, layout: &Layout) -> Result<Vec<AgentSnapshot>, String> {
    let terminals = terminals
        .get("terminals")
        .and_then(Value::as_array)
        .ok_or_else(|| "hc terminal.list response did not contain terminals".to_owned())?;
    let mut agents = Vec::new();
    for value in terminals {
        let terminal = HcTerminal::deserialize(value)
            .map_err(|error| format!("{error} in hc terminal.list entry: {value}"))?;
        agents.extend(agent_snapshot(terminal, layout)?);
    }
    Ok(agents)
}

pub fn topology() -> Result<(Vec<AgentSnapshot>, Layout), String> {
    let layout = layout()?;
    let terminals = hc_call("terminal.list", &json!({}))?;
    Ok((agents_in(&terminals, &layout)?, layout))
}

pub fn list_agents() -> Result<Vec<AgentSnapshot>, String> {
    topology().map(|(agents, _)| agents)
}

pub fn label_terminal(terminal: &TerminalId, key: &str, value: &str) -> Result<(), String> {
    hc_call(
        "terminal.label",
        &json!({"terminal": terminal, "labels": {key: value}}),
    )
    .map(|_| ())
}

pub fn agent_read_detection(terminal: &str) -> Result<String, String> {
    hc_call("terminal.read", &json!({"terminal": terminal, "lines": 0}))?
        .get("text")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| "hc terminal.read response did not contain text".to_owned())
}

pub fn retain_mirrored(
    agents: &mut Vec<AgentSnapshot>,
    tabs: &mut Vec<HerdrTab>,
    spaces: &[HerdrSpace],
) {
    let open: HashSet<&SpaceId> = spaces
        .iter()
        .filter(|space| !space.label.starts_with(TEST_RUN_PREFIX))
        .map(|space| &space.space_id)
        .collect();
    let test_run_tabs: HashSet<TabId> = tabs
        .iter()
        .filter(|tab| tab.label.starts_with(TEST_RUN_PREFIX))
        .map(|tab| tab.tab_id.clone())
        .collect();
    agents.retain(|agent| open.contains(&agent.space_id) && !test_run_tabs.contains(&agent.tab_id));
    tabs.retain(|tab| open.contains(&tab.space_id) && !test_run_tabs.contains(&tab.tab_id));
}

pub fn retain_test_runs(
    agents: &mut Vec<AgentSnapshot>,
    tabs: &mut Vec<HerdrTab>,
    spaces: &[HerdrSpace],
) {
    let test_spaces = spaces
        .iter()
        .filter(|space| space.label.starts_with(TEST_RUN_PREFIX))
        .map(|space| &space.space_id)
        .collect::<HashSet<_>>();
    tabs.retain(|tab| {
        test_spaces.contains(&tab.space_id) || tab.label.starts_with(TEST_RUN_PREFIX)
    });
    let test_tabs = tabs.iter().map(|tab| &tab.tab_id).collect::<HashSet<_>>();
    agents.retain(|agent| test_tabs.contains(&agent.tab_id));
}

pub fn list_mirrored() -> Result<(Vec<AgentSnapshot>, Vec<HerdrTab>), String> {
    let (mut agents, Layout { spaces, mut tabs }) = topology()?;
    retain_mirrored(&mut agents, &mut tabs, &spaces);
    Ok((agents, tabs))
}

pub struct HerdrSubscription {
    reader: tokio::io::BufReader<tokio::net::UnixStream>,
    line_buffer: Vec<u8>,
}

pub async fn subscribe_herdr_events() -> Result<HerdrSubscription, String> {
    let path = hc_socket_path()?;
    let id = next_rpc_id();
    let request = json!({
        "jsonrpc": "2.0",
        RPC_ID_KEY: id,
        "method": "events.subscribe",
        "params": {},
    });
    tokio::time::timeout(Duration::from_secs(4), async {
        let mut stream = tokio::net::UnixStream::connect(&path)
            .await
            .map_err(|error| format!("hc events.subscribe connect failed: {error}"))?;
        stream
            .write_all(format!("{request}\n").as_bytes())
            .await
            .map_err(|error| error.to_string())?;
        stream.flush().await.map_err(|error| error.to_string())?;
        let mut reader = tokio::io::BufReader::new(stream);
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .map_err(|error| error.to_string())?;
        if read == 0 {
            return Err("hc events.subscribe stream closed before its result".to_owned());
        }
        read_response("hc events.subscribe", &id, line.as_bytes())?;
        Ok(HerdrSubscription {
            reader,
            line_buffer: Vec::new(),
        })
    })
    .await
    .map_err(|_| "hc events.subscribe timed out".to_owned())?
}

fn rings_doorbell(frame: &Value) -> Result<bool, String> {
    if let Some(error) = frame.get(ERROR_KEY) {
        return Err(rpc_error("events.subscribe", error));
    }
    Ok(match frame.get("method").and_then(Value::as_str) {
        Some("heartbeat") => false,
        Some("event") => !matches!(
            frame.pointer("/params/type").and_then(Value::as_str),
            Some("heartbeat" | "size")
        ),
        _ => true,
    })
}

impl HerdrSubscription {
    async fn next_frame(&mut self) -> Result<Value, String> {
        let read = self
            .reader
            .read_until(b'\n', &mut self.line_buffer)
            .await
            .map_err(|error| error.to_string())?;
        if read == 0 || !self.line_buffer.ends_with(b"\n") {
            return Err("hc event stream closed".to_owned());
        }
        serde_json::from_slice(&std::mem::take(&mut self.line_buffer))
            .map_err(|error| format!("hc event stream sent malformed JSON: {error}"))
    }

    pub async fn next_doorbell(&mut self) -> Result<(), String> {
        loop {
            if rings_doorbell(&self.next_frame().await?)? {
                return Ok(());
            }
        }
    }

    pub async fn next_event(&mut self) -> Result<Value, String> {
        loop {
            let mut frame = self.next_frame().await?;
            if rings_doorbell(&frame)?
                && frame.get("method").and_then(Value::as_str) == Some("event")
            {
                return frame
                    .get_mut("params")
                    .map(Value::take)
                    .ok_or_else(|| "hc event frame has no params".to_owned());
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Sent {
    pub started: Option<bool>,
    pub status: Option<String>,
    pub turn: u64,
}

pub fn terminal_send(terminal: &str, text: &str, force: bool) -> Result<Sent, String> {
    let sent = hc_call_within(
        "terminal.send",
        &json!({"terminal": terminal, "text": text, "force": force}),
        SEND_READ_TIMEOUT,
    )?;
    serde_json::from_value(sent).map_err(|error| format!("hc terminal.send result: {error}"))
}

pub fn terminal_keys(terminal: &str, keys: &[&str]) -> Result<(), String> {
    hc_call(
        "terminal.keys",
        &json!({"terminal": terminal, "keys": keys}),
    )
    .map(|_| ())
}

pub fn terminal_turn(terminal: &str) -> Result<(Option<String>, u64), String> {
    let terminal = hc_call("terminal.get", &json!({"terminal": terminal}))?;
    Ok((
        terminal
            .pointer("/status/state")
            .and_then(Value::as_str)
            .map(str::to_owned),
        terminal
            .get("turn")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
    ))
}

#[derive(Deserialize)]
struct Interrupted {
    outcome: String,
}

fn interrupt(terminal_id: &str) -> Result<(), String> {
    let result = hc_call_within(
        "terminal.interrupt",
        &json!({"terminal": terminal_id, "timeout": INTERRUPT_WATCH.as_secs_f64()}),
        INTERRUPT_WATCH + RPC_READ_TIMEOUT,
    )?;
    let interrupted: Interrupted = serde_json::from_value(result)
        .map_err(|error| format!("hc terminal.interrupt result: {error}"))?;
    if interrupted.outcome == INTERRUPT_STOPPED {
        Ok(())
    } else {
        Err(format!(
            "hc terminal.interrupt on {terminal_id} reported {}",
            interrupted.outcome
        ))
    }
}

pub fn herdr_app(command: &str, params: &Value) -> Result<Value, String> {
    let output = Command::new("herdr-app")
        .args(["do", command, &params.to_string()])
        .output()
        .map_err(|error| format!("herdr-app do {command}: {error}"))?;
    herdr_app_result(command, &output)
}

async fn herdr_app_within(command: &str, params: &Value) -> Result<Value, String> {
    let running = tokio::process::Command::new("herdr-app")
        .args(["do", command, &params.to_string()])
        .kill_on_drop(true)
        .output();
    let output = tokio::time::timeout(HERDR_APP_TIMEOUT, running)
        .await
        .map_err(|_| {
            format!(
                "herdr-app do {command} timed out after {} s",
                HERDR_APP_TIMEOUT.as_secs()
            )
        })?
        .map_err(|error| format!("herdr-app do {command}: {error}"))?;
    herdr_app_result(command, &output)
}

fn herdr_app_result(command: &str, output: &Output) -> Result<Value, String> {
    let printed = serde_json::from_slice::<Value>(&output.stdout).ok();
    let error = printed
        .as_ref()
        .and_then(|value| value.get(ERROR_KEY))
        .map(|error| {
            error
                .as_str()
                .map_or_else(|| error.to_string(), str::to_owned)
        });
    match (output.status.success(), printed, error) {
        (true, Some(value), None) => Ok(value),
        (_, _, Some(error)) => Err(format!("herdr-app do {command} failed: {error}")),
        _ => Err(format!(
            "herdr-app do {command} failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )),
    }
}

pub fn tab_close(tab_id: &str) -> Result<(), String> {
    herdr_app("tab.close", &json!({"id": tab_id, "confirmed": true})).map(drop)
}

pub fn space_close(space_id: &str) -> Result<(), String> {
    herdr_app("space.close", &json!({"id": space_id, "confirmed": true})).map(drop)
}

pub fn tab_rename(tab_id: &str, name: &str) -> Result<(), String> {
    herdr_app("tab.rename", &json!({"id": tab_id, "name": name})).map(drop)
}

pub fn space_rename(space_id: &str, name: &str) -> Result<(), String> {
    herdr_app("space.rename", &json!({"id": space_id, "name": name})).map(drop)
}

const NAME_WORDS: [&str; 64] = [
    "amber", "angle", "apple", "arrow", "aspen", "birch", "blaze", "bloom", "bridge", "brook",
    "cedar", "cinder", "cloud", "coral", "crest", "dawn", "delta", "dune", "ember", "fern",
    "field", "flint", "frost", "glade", "grove", "harbor", "hazel", "iris", "isle", "jade",
    "juniper", "kelp", "lake", "lark", "lemon", "maple", "marsh", "meadow", "mist", "moss", "oak",
    "olive", "opal", "orchid", "pearl", "pine", "pond", "quartz", "raven", "reed", "ridge",
    "river", "sage", "slate", "spruce", "stone", "storm", "tide", "thorn", "willow", "wren",
    "yarrow", "zephyr", "summit",
];

#[must_use]
pub fn is_numeric_label(label: &str) -> bool {
    let label = label.trim();
    !label.is_empty() && label.chars().all(|c| c.is_ascii_digit())
}

#[must_use]
pub fn generated_tab_name(tab_id: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in tab_id.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash.to_le_bytes()
        .iter()
        .take(3)
        .map(|byte| NAME_WORDS[usize::from(byte % 64)])
        .collect::<Vec<_>>()
        .join("-")
}

#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct TabNamingState {
    label: String,
    sessions: Vec<(TerminalId, String)>,
}

pub fn tab_naming_state(agents: &[AgentSnapshot], tab: &HerdrTab) -> TabNamingState {
    let mut sessions: Vec<(TerminalId, String)> = agents
        .iter()
        .filter(|agent| agent.tab_id == tab.tab_id)
        .filter_map(|agent| {
            agent
                .session
                .as_ref()
                .map(|session| (agent.terminal_id.clone(), session.value.clone()))
        })
        .collect();
    sessions.sort();
    TabNamingState {
        label: tab.label.clone(),
        sessions,
    }
}

#[must_use]
pub fn tabs_needing_names<S: BuildHasher>(
    agents: &[AgentSnapshot],
    tabs: &[HerdrTab],
    failed: &HashMap<String, TabNamingState, S>,
) -> Vec<(usize, String)> {
    tabs.iter()
        .enumerate()
        .filter(|(_, tab)| is_numeric_label(&tab.label))
        .filter(|(_, tab)| {
            agents
                .iter()
                .any(|agent| agent.session.is_some() && agent.tab_id == tab.tab_id)
        })
        .filter(|(_, tab)| failed.get(tab.tab_id.as_str()) != Some(&tab_naming_state(agents, tab)))
        .map(|(index, tab)| (index, generated_tab_name(&tab.tab_id)))
        .collect()
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Hc;

fn is_hc_id(text: &str, prefix: &str) -> bool {
    text.strip_prefix(prefix)
        .is_some_and(|hex| hex.len() == 32 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

impl crate::Host for Hc {
    type Subscription = HerdrSubscription;

    fn is_space_id(id: &str) -> bool {
        is_hc_id(id, "sp")
    }

    fn is_tab_id(id: &str) -> bool {
        is_hc_id(id, "tb")
    }

    fn is_terminal_id(id: &str) -> bool {
        id.strip_prefix('t').is_some_and(|rest| {
            !rest.is_empty()
                && rest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || byte.is_ascii_lowercase())
        })
    }

    fn short_id(id: &str) -> String {
        id.chars().take(10).collect()
    }

    fn terminal_from_env() -> Result<Option<String>, String> {
        std::env::var_os(ENV_HC_TERMINAL_ID)
            .map(|terminal| {
                terminal
                    .into_string()
                    .map_err(|_| format!("{ENV_HC_TERMINAL_ID} is not valid UTF-8"))
            })
            .transpose()
    }

    fn layout(&self) -> Result<Layout, String> {
        layout()
    }

    fn topology(&self) -> Result<(Vec<AgentSnapshot>, Layout), String> {
        topology()
    }

    fn read_screen(&self, terminal: &str) -> Result<String, String> {
        agent_read_detection(terminal)
    }

    async fn subscribe(&self) -> Result<HerdrSubscription, String> {
        subscribe_herdr_events().await
    }

    async fn next_doorbell(subscription: &mut HerdrSubscription) -> Result<(), String> {
        subscription.next_doorbell().await
    }

    fn send(&self, terminal: &str, text: &str, force: bool) -> Result<Sent, String> {
        terminal_send(terminal, text, force)
    }

    fn keys(&self, terminal: &str, keys: &[&str]) -> Result<(), String> {
        terminal_keys(terminal, keys)
    }

    fn turn(&self, terminal: &str) -> Result<(Option<String>, u64), String> {
        terminal_turn(terminal)
    }

    fn interrupt(&self, terminal: &str) -> Result<(), String> {
        interrupt(terminal)
    }

    fn rename_tab(&self, tab_id: &str, label: &str) -> Result<(), String> {
        tab_rename(tab_id, label)
    }

    fn rename_space(&self, space_id: &str, label: &str) -> Result<(), String> {
        space_rename(space_id, label)
    }

    fn close_tab(&self, tab_id: &str) -> Result<(), String> {
        tab_close(tab_id)
    }

    fn close_space(&self, space_id: &str) -> Result<(), String> {
        space_close(space_id)
    }

    async fn name_tab(&self, tab_id: &str, name: &str) -> Result<(), String> {
        herdr_app_within("tab.rename", &json!({"id": tab_id, "name": name}))
            .await
            .map(drop)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::process::Command;
    use std::time::{Duration, Instant};

    use serde_json::{Value, json};
    use tokio::io::AsyncWriteExt;

    use super::{
        AgentSession, AgentSnapshot, HerdrSpace, HerdrSubscription, HerdrTab, INTERRUPT_WATCH,
        Layout, NAME_WORDS, agents_in, codex_session_in, generated_tab_name, interrupt,
        parse_layout, rings_doorbell, tabs_needing_names,
    };

    const INTERRUPT_TERMINAL: &str = "testrun-interrupt";

    fn frame(kind: &str) -> Value {
        json!({"jsonrpc": "2.0", "method": "event", "params": {"type": kind, "seq": 1, "terminal": "t9", "data": {}}})
    }

    #[test]
    fn every_hc_event_except_heartbeat_and_size_rings_the_doorbell() {
        let cases = [
            (
                json!({"jsonrpc": "2.0", "method": "heartbeat", "params": {"seq": 547}}),
                Ok(false),
            ),
            (frame("size"), Ok(false)),
            (frame("heartbeat"), Ok(false)),
            (frame("status"), Ok(true)),
            (frame("created"), Ok(true)),
            (frame("finished"), Ok(true)),
            (frame("removed"), Ok(true)),
            (frame("labels"), Ok(true)),
            (frame("foreground"), Ok(true)),
            (frame("doc"), Ok(true)),
            (frame("missed"), Ok(true)),
            (
                json!({"jsonrpc": "2.0", "error": {"code": -32000, "message": "gone", "data": {"kind": "unavailable"}}}),
                Err("hc events.subscribe failed: unavailable: gone".to_owned()),
            ),
        ];
        for (frame, expected) in cases {
            assert_eq!(rings_doorbell(&frame), expected, "{frame}");
        }
    }

    #[tokio::test]
    async fn next_doorbell_skips_quiet_frames_and_survives_cancellation_across_a_split_write() {
        let (mut server, client) = tokio::net::UnixStream::pair().expect("unix socket pair");
        let mut subscription = HerdrSubscription {
            reader: tokio::io::BufReader::new(client),
            line_buffer: Vec::new(),
        };
        let quiet = format!(
            "{}\n{}\n",
            json!({"jsonrpc": "2.0", "method": "heartbeat", "params": {"seq": 1}}),
            frame("size")
        );
        server.write_all(quiet.as_bytes()).await.unwrap();
        let line = format!("{}\n", frame("status"));
        let (first_half, second_half) = line.split_at(line.len() / 2);
        server.write_all(first_half.as_bytes()).await.unwrap();
        server.flush().await.unwrap();

        let second_half = second_half.to_owned();
        let writer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            server.write_all(second_half.as_bytes()).await.unwrap();
            server.flush().await.unwrap();
            server
        });

        let mut competing_branch_ticks = 0;
        let rung = loop {
            tokio::select! {
                result = subscription.next_doorbell() => break result,
                () = tokio::time::sleep(Duration::from_millis(50)) => { competing_branch_ticks += 1; }
            }
        };
        let server = writer.await.unwrap();

        assert!(
            competing_branch_ticks > 0,
            "the competing branch must actually have fired to exercise cancellation"
        );
        assert_eq!(rung, Ok(()));
        drop(server);
        assert_eq!(
            subscription.next_doorbell().await,
            Err("hc event stream closed".to_owned())
        );
    }

    #[test]
    fn layout_reads_display_names_and_refuses_a_never_written_doc() {
        let doc = json!({"version": 23, "value": {"spaces": [
            {"id": "spA", "name": "misc", "folder": "/home/u/src/a", "tabs": [
                {"id": "tbA1", "name": "prototype"},
                {"id": "tbA2", "name": ""},
            ]},
            {"id": "spB", "name": "", "folder": "/home/u/src/bot-org", "tabs": [
                {"id": "tbB1"},
            ]},
            {"id": "spC", "name": "", "folder": "/", "tabs": [
                {"id": "tbC1", "name": "testrun-rootfolder-1"},
            ]},
        ]}});
        assert_eq!(
            parse_layout(&doc),
            Ok(Layout {
                spaces: vec![
                    HerdrSpace {
                        space_id: "spA".into(),
                        label: "misc".to_owned()
                    },
                    HerdrSpace {
                        space_id: "spB".into(),
                        label: "bot-org".to_owned()
                    },
                    HerdrSpace {
                        space_id: "spC".into(),
                        label: "/".to_owned()
                    },
                ],
                tabs: vec![
                    HerdrTab {
                        tab_id: "tbA1".into(),
                        space_id: "spA".into(),
                        label: "prototype".to_owned()
                    },
                    HerdrTab {
                        tab_id: "tbA2".into(),
                        space_id: "spA".into(),
                        label: "2".to_owned()
                    },
                    HerdrTab {
                        tab_id: "tbB1".into(),
                        space_id: "spB".into(),
                        label: "1".to_owned()
                    },
                    HerdrTab {
                        tab_id: "tbC1".into(),
                        space_id: "spC".into(),
                        label: "testrun-rootfolder-1".to_owned()
                    },
                ],
            })
        );
        assert_eq!(
            parse_layout(&json!({"version": 0, "value": null})),
            Err("hc doc herdr-app has never been written".to_owned())
        );
        assert!(
            parse_layout(&json!({"version": 3, "value": {"spaces": "x"}}))
                .is_err_and(|error| error.starts_with("hc doc herdr-app is malformed"))
        );
    }

    fn terminal(address: &str, state: &str, app: Option<&str>, tab: &str) -> Value {
        json!({
            "address": address,
            "state": state,
            "cwd": "/home/u",
            "labels": {"herdr.tab": tab, "herdr.space": "spA", "herdr-connect.session": "s-1"},
            "status": app.map(|app| json!({"app": app, "state": "working"})),
            "foreground": {"cwd": "/home/u/src/a", "name": "claude", "pid": null},
        })
    }

    #[test]
    fn agents_are_live_claude_or_codex_terminals_in_a_layout_tab() {
        let layout = Layout {
            spaces: vec![HerdrSpace {
                space_id: "spA".into(),
                label: "misc".to_owned(),
            }],
            tabs: vec![HerdrTab {
                tab_id: "tbA1".into(),
                space_id: "spA".into(),
                label: "prototype".to_owned(),
            }],
        };
        let list = json!({"hidden_finished": 0, "terminals": [
            terminal("t1", "live", Some("claude-code"), "tbA1"),
            terminal("t2", "live", Some("codex"), "tbA1"),
            terminal("t3", "finished", Some("claude-code"), "tbA1"),
            terminal("t4", "live", None, "tbA1"),
            terminal("t5", "live", Some("cursor"), "tbA1"),
            terminal("t6", "live", Some("claude-code"), "tbGone"),
        ]});
        let agents: Vec<String> = agents_in(&list, &layout)
            .unwrap()
            .into_iter()
            .map(|agent| {
                format!(
                    "{} {:?} {} {}/{} {:?} {:?}",
                    agent.terminal_id,
                    agent.agent,
                    agent.agent_status,
                    agent.space_id,
                    agent.tab_id,
                    agent.cwd,
                    agent.session.map(|session| (session.agent, session.value)),
                )
            })
            .collect();
        assert_eq!(
            agents,
            [
                r#"t1 Some("claude") working spA/tbA1 Some("/home/u/src/a") Some(("claude", "s-1"))"#,
                r#"t2 Some("codex") working spA/tbA1 Some("/home/u/src/a") None"#,
            ]
        );
        assert_eq!(
            agents_in(&json!({}), &layout).map(|agents| agents.len()),
            Err("hc terminal.list response did not contain terminals".to_owned())
        );
    }

    #[test]
    fn codex_session_comes_from_the_open_rollout_file_of_its_process() {
        let root =
            std::env::temp_dir().join(format!("herdr-connect-rollout-{}", std::process::id()));
        let sessions = root.join("sessions/2026/11/16");
        std::fs::create_dir_all(&sessions).unwrap();
        let rollout = sessions.join("rollout-2026-11-16T00-00-00-abc.jsonl");
        let metadata = "{\"type\":\"session_meta\",\"payload\":{\"id\":\"019a-session\",\"base_instructions\":{\"text\":\"Don’t\"}}}\n{\"type\":\"event\"}\n".as_bytes();
        let utf8_cut = metadata.iter().position(|byte| !byte.is_ascii()).unwrap() + 1;
        let first_newline = metadata.iter().position(|byte| *byte == b'\n').unwrap();
        let cases = [
            ("empty", 0, None),
            ("partial_ascii", 17, None),
            ("partial_utf8", utf8_cut, None),
            ("unterminated", first_newline, None),
            ("complete", metadata.len(), Some("019a-session")),
        ];
        std::fs::write(&rollout, []).unwrap();
        let open = std::fs::File::open(&rollout).unwrap();
        let mut found = Vec::new();
        for (name, end, expected) in cases {
            std::fs::write(&rollout, &metadata[..end]).unwrap();
            found.push((
                name,
                codex_session_in(std::path::Path::new("/proc/self/fd")),
                expected.map(str::to_owned),
            ));
        }
        drop(open);
        let broken = sessions.join("rollout-2026-11-16T00-00-01-def.jsonl");
        std::fs::write(&broken, "{\"type\":\"event\"}\n").unwrap();
        let open = std::fs::File::open(&broken).unwrap();
        let refused = codex_session_in(std::path::Path::new("/proc/self/fd"));
        drop(open);
        let gone = codex_session_in(std::path::Path::new("/proc/0/fd"));
        std::fs::remove_dir_all(&root).unwrap();

        for (name, result, expected) in found {
            assert_eq!(result, Ok(expected), "{name}");
        }
        assert_eq!(
            refused,
            Err(format!(
                "{} does not start with session_meta",
                broken.display()
            ))
        );
        assert_eq!(gone, Ok(None));
    }

    #[test]
    fn generated_tab_names_are_deterministic_three_word_names_from_the_word_list() {
        for tab_id in [
            "tb0c3f9a7e21d84b6f95a0e1c7d3b28f4a",
            "tb5e81d2c49a0f4e37b6c8d1a2f9e05b73",
            "tbe8c5b13f6a7d4029b7f2c6e0a48d1b3c",
            "testrun-tab",
        ] {
            let name = generated_tab_name(tab_id);
            assert_eq!(
                name,
                generated_tab_name(tab_id),
                "{tab_id} is deterministic"
            );
            let words: Vec<&str> = name.split('-').collect();
            assert_eq!(words.len(), 3, "{name} has three words");
            for word in words {
                assert!(NAME_WORDS.contains(&word), "{word} is in the word list");
            }
        }
        let siblings = [
            "tb0c3f9a7e21d84b6f95a0e1c7d3b28f4a",
            "tb5e81d2c49a0f4e37b6c8d1a2f9e05b73",
            "tb9a2e7c51f03d4b88a1e6c4f7d2b09e15",
        ];
        let first_words: std::collections::HashSet<String> = siblings
            .iter()
            .map(|id| generated_tab_name(id).split('-').next().unwrap().to_owned())
            .collect();
        assert_eq!(
            first_words.len(),
            siblings.len(),
            "sibling ids {siblings:?} differ in their first word"
        );
        let mut sorted = NAME_WORDS.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(
            sorted.len(),
            NAME_WORDS.len(),
            "word list has no duplicates"
        );
        assert!(
            NAME_WORDS
                .iter()
                .all(|word| word.chars().all(|c| c.is_ascii_lowercase())),
            "word list is lowercase letters only"
        );
    }

    fn agent_in_tab(tab_id: &str, session: bool) -> AgentSnapshot {
        AgentSnapshot {
            agent: Some("claude".to_owned()),
            terminal_id: format!("t-{tab_id}").into(),
            agent_status: "idle".to_owned(),
            tab_id: tab_id.into(),
            space_id: "sp1".into(),
            cwd: Some("/tmp/work".to_owned()),
            session: session.then(|| AgentSession {
                agent: "claude".to_owned(),
                value: "session".to_owned(),
            }),
        }
    }

    fn tab(tab_id: &str, label: &str) -> HerdrTab {
        HerdrTab {
            tab_id: tab_id.into(),
            space_id: "sp1".into(),
            label: label.to_owned(),
        }
    }

    #[test]
    fn only_numeric_labelled_tabs_with_a_reported_session_are_named() {
        let generated = generated_tab_name("tb31f6a8d07e2c4b59d0a4e8b1c73f5a96");
        let agents = [
            agent_in_tab("tb0c3f9a7e21d84b6f95a0e1c7d3b28f4a", true),
            agent_in_tab("tb5e81d2c49a0f4e37b6c8d1a2f9e05b73", true),
            agent_in_tab("tb9a2e7c51f03d4b88a1e6c4f7d2b09e15", false),
            agent_in_tab("tb31f6a8d07e2c4b59d0a4e8b1c73f5a96", true),
        ];
        let tabs = [
            tab("tb0c3f9a7e21d84b6f95a0e1c7d3b28f4a", "3"),
            tab("tb5e81d2c49a0f4e37b6c8d1a2f9e05b73", "build"),
            tab("tb9a2e7c51f03d4b88a1e6c4f7d2b09e15", "4"),
            tab("tbd47b0e3a91c64f25e8b3a7c0f19d6e42", "5"),
            tab("tb31f6a8d07e2c4b59d0a4e8b1c73f5a96", &generated),
        ];
        assert_eq!(
            tabs_needing_names(&agents, &tabs, &HashMap::new()),
            [(0, generated_tab_name("tb0c3f9a7e21d84b6f95a0e1c7d3b28f4a"))],
            "owner labels, session-less tabs, agentless tabs, and generated names are left alone"
        );
    }

    #[tokio::test]
    async fn a_failed_generated_name_is_not_retried_until_the_tab_changes() {
        assert!(
            std::env::var_os("HERDR_APP_HOME").is_some(),
            "HERDR_APP_HOME is unset: point it at the home of a herdr-app window"
        );
        let tab_id = "tbtestrun0f3a1c9e7d24b6a8c5e1f0d9b3a72c4";
        let steps = [
            ("first snapshot", "session-1", "1", true),
            ("unchanged snapshot", "session-1", "1", false),
            ("unchanged snapshot again", "session-1", "1", false),
            ("new agent session", "session-2", "1", true),
            ("unchanged after the new session", "session-2", "1", false),
            ("new position label", "session-2", "2", true),
        ];
        let mut failed = HashMap::new();
        for (step, session, label, attempted) in steps {
            let mut agent = agent_in_tab(tab_id, true);
            agent.session = Some(AgentSession {
                agent: "claude".to_owned(),
                value: session.to_owned(),
            });
            let agents = [agent];
            let mut tabs = [tab(tab_id, label)];
            let selected = tabs_needing_names(&agents, &tabs, &failed).len();
            let errors =
                crate::host::name_unlabeled_tabs(&super::Hc, &agents, &mut tabs, &mut failed).await;
            assert_eq!(selected, usize::from(attempted), "{step}");
            assert_eq!(errors.len(), usize::from(attempted), "{step}: {errors:?}");
            assert_eq!(tabs[0].label, label, "{step}");
        }
    }

    fn hc_cli(args: &[&str]) -> Result<Value, String> {
        let output = Command::new("hc")
            .args(args)
            .output()
            .map_err(|error| format!("hc {}: {error}", args.join(" ")))?;
        if !output.status.success() {
            return Err(format!(
                "hc {} failed: {}",
                args.join(" "),
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        serde_json::from_slice(&output.stdout)
            .map_err(|error| format!("hc {} printed no JSON: {error}", args.join(" ")))
    }

    #[test]
    fn interrupt_waits_out_the_watch_window_and_reports_an_outcome_other_than_stopped() {
        let started = hc_cli(&[
            "run",
            "--bg",
            "--json",
            "--no-parent",
            "--name",
            INTERRUPT_TERMINAL,
            "trap '' INT; sleep 60",
        ])
        .expect("hc starts a testrun terminal that ignores ctrl+c");
        let address = started
            .get("address")
            .and_then(Value::as_str)
            .expect("hc run prints the terminal address")
            .to_owned();
        let begun = Instant::now();
        let interrupted = interrupt(&address);
        let watched = begun.elapsed();
        let killed = hc_cli(&["kill", "--json", &address]);
        let removed = hc_cli(&["rm", "--json", &address]);
        let left = hc_cli(&["ls", "--all", "--json"]).map(|listed| {
            listed["terminals"]
                .as_array()
                .is_some_and(|terminals| terminals.iter().any(|t| t["address"] == address))
        });
        assert_eq!(
            interrupted,
            Err(format!(
                "hc terminal.interrupt on {address} reported unknown"
            ))
        );
        assert!(watched >= INTERRUPT_WATCH, "{watched:?}");
        killed.expect("hc kills the testrun terminal");
        removed.expect("hc removes the testrun terminal");
        assert_eq!(
            left,
            Ok(false),
            "named zero-leftover check: the testrun-interrupt hc terminal"
        );
    }
}
