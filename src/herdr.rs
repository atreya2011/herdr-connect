use std::borrow::Borrow;
use std::collections::HashSet;
use std::fmt;
use std::hash::BuildHasher;
use std::io::{BufRead, BufReader, Write};
use std::ops::Deref;
use std::os::unix::net::{SocketAddr, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

use crate::config::ENV_HOME;

pub const STATUS_IDLE: &str = "idle";
pub const STATUS_WORKING: &str = "working";
pub const STATUS_BLOCKED: &str = "blocked";
pub const STATUS_DONE: &str = "done";

pub const EVENT_KEY: &str = "event";

pub const TEST_RUN_PREFIX: &str = "testrun-";

const SUBSCRIPTION_TYPE_KEY: &str = "type";

const RPC_ID_KEY: &str = "id";
const ERROR_CODE_KEY: &str = "code";
const ERROR_KEY: &str = "error";
const ERROR_MESSAGE_KEY: &str = "message";
const TARGET_KEY: &str = "target";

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
    let path = hc_socket_path()?;
    let id = next_rpc_id();
    let request = json!({"jsonrpc": "2.0", RPC_ID_KEY: id, "method": method, "params": params});
    let mut stream =
        connect_blocking(&path, Duration::from_secs(4)).map_err(|e| format!("hc {e}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(4)))
        .map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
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

fn legacy_socket_path() -> Result<PathBuf, String> {
    std::env::var_os("HERDR_SOCKET_PATH").map_or_else(
        || {
            std::env::var_os(ENV_HOME)
                .filter(|home| !home.is_empty())
                .map(|home| Path::new(&home).join(".config/herdr/herdr.sock"))
                .ok_or_else(|| "HOME is not configured and HERDR_SOCKET_PATH is unset".to_owned())
        },
        |path| Ok(PathBuf::from(path)),
    )
}

pub fn request_rpc_result(method: &str) -> Result<String, String> {
    request_rpc_result_with_params(method, &json!({}))
}

fn request_rpc_result_with_params(method: &str, params: &Value) -> Result<String, String> {
    request_rpc_result_with_params_and_timeout(method, params, Duration::from_secs(4))
}

fn request_rpc_result_with_params_and_timeout(
    method: &str,
    params: &Value,
    read_timeout: Duration,
) -> Result<String, String> {
    let path = legacy_socket_path()?;
    let id = next_rpc_id();
    let request = json!({RPC_ID_KEY: id, "method": method, "params": params});
    let mut stream = connect_blocking(&path, Duration::from_secs(4))
        .map_err(|error| format!("herdr RPC {error}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(4)))
        .map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(read_timeout))
        .map_err(|e| e.to_string())?;
    writeln!(stream, "{request}").map_err(|e| e.to_string())?;
    let mut line = String::new();
    BufReader::new(stream)
        .read_line(&mut line)
        .map_err(|e| e.to_string())?;
    let response: Value = serde_json::from_str(&line).map_err(|e| e.to_string())?;
    if let Some(error) = response.get(ERROR_KEY) {
        return Err(format!(
            "herdr {method} failed: {} {}",
            error.get(ERROR_CODE_KEY).unwrap_or(&Value::Null),
            error
                .get(ERROR_MESSAGE_KEY)
                .and_then(Value::as_str)
                .unwrap_or("unknown error")
        ));
    }
    let returned_id = response
        .get(RPC_ID_KEY)
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    if returned_id != id {
        return Err(format!(
            "herdr returned response id {returned_id} for request {id}"
        ));
    }
    response
        .get("result")
        .map(Value::to_string)
        .ok_or_else(|| format!("herdr {method} response has neither result nor error"))
}

pub const PROMPT_ACKNOWLEDGED_UNCONFIRMED: &str = "prompt submitted; Herdr state unconfirmed";

fn acknowledge_prompt_result(result: Result<String, String>) -> Result<String, String> {
    match result {
        Err(error) if is_agent_prompt_stalled(&error) => {
            Ok(PROMPT_ACKNOWLEDGED_UNCONFIRMED.to_owned())
        }
        result => result,
    }
}

fn is_agent_prompt_stalled(error: &str) -> bool {
    error
        .strip_prefix("herdr agent.prompt failed: ")
        .and_then(|error| error.split_whitespace().next())
        .is_some_and(|code| code.trim_matches('"') == "agent_prompt_stalled")
}

pub fn agent_prompt(target: &str, text: &str) -> Result<String, String> {
    let params = json!({
        TARGET_KEY: target,
        "text": text,
        "wait": {
            "until": [STATUS_IDLE, STATUS_DONE, STATUS_BLOCKED, STATUS_WORKING],
            "timeout_ms": 6000,
        },
    });
    acknowledge_prompt_result(request_rpc_result_with_params_and_timeout(
        "agent.prompt",
        &params,
        Duration::from_secs(10),
    ))
}

pub fn agent_send_keys(target: &str, keys: &[&str]) -> Result<String, String> {
    request_rpc_result_with_params(
        "agent.send_keys",
        &json!({TARGET_KEY: target, "keys": keys}),
    )
}

pub fn stop_agent(pane_id: &str) -> Result<(), String> {
    if list_agents()?.iter().any(|agent| {
        agent.pane_id == pane_id
            && matches!(agent.agent_status.as_str(), STATUS_WORKING | STATUS_BLOCKED)
    }) {
        agent_send_keys(pane_id, &["esc"])?;
    }
    Ok(())
}

pub fn pane_send_text(pane_id: &str, text: &str) -> Result<String, String> {
    request_rpc_result_with_params("pane.send_text", &json!({"pane_id": pane_id, "text": text}))
}

pub fn tab_close(tab_id: &str) -> Result<String, String> {
    request_rpc_result_with_params("tab.close", &json!({"tab_id": tab_id}))
}

pub fn workspace_close(workspace_id: &str) -> Result<String, String> {
    request_rpc_result_with_params("workspace.close", &json!({"workspace_id": workspace_id}))
}

pub fn agent_read_detection(target: &str) -> Result<String, String> {
    let value: Value = serde_json::from_str(&request_rpc_result_with_params(
        "agent.read",
        &json!({TARGET_KEY: target, "source": "detection", "strip_ansi": true}),
    )?)
    .map_err(|error| error.to_string())?;
    value
        .pointer("/read/text")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| "agent.read response did not contain read.text".to_owned())
}
#[derive(Debug, PartialEq, Eq, Clone, Deserialize)]
pub struct HerdrTab {
    pub tab_id: TabId,
    #[serde(rename = "workspace_id")]
    pub space_id: SpaceId,
    pub label: String,
}

pub fn tab_list_result() -> Result<Vec<HerdrTab>, String> {
    let value: Value =
        serde_json::from_str(&request_rpc_result("tab.list")?).map_err(|e| e.to_string())?;
    value
        .get("tabs")
        .and_then(Value::as_array)
        .ok_or_else(|| "tab.list response did not contain tabs".to_owned())?
        .iter()
        .map(|tab| HerdrTab::deserialize(tab).map_err(|error| error.to_string()))
        .collect()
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

#[must_use]
fn tabs_needing_names(agents: &[AgentSnapshot], tabs: &[HerdrTab]) -> Vec<(usize, String)> {
    tabs.iter()
        .enumerate()
        .filter(|(_, tab)| is_numeric_label(&tab.label))
        .filter(|(_, tab)| {
            agents
                .iter()
                .any(|agent| agent.session.is_some() && agent.tab_id == tab.tab_id)
        })
        .map(|(index, tab)| (index, generated_tab_name(&tab.tab_id)))
        .collect()
}

pub fn name_unlabeled_tabs<S: BuildHasher>(
    agents: &[AgentSnapshot],
    tabs: &mut [HerdrTab],
    reported: &mut HashSet<String, S>,
) -> Vec<String> {
    let mut errors = Vec::new();
    for (index, name) in tabs_needing_names(agents, tabs) {
        let tab_id = tabs[index].tab_id.clone();
        let outcome = tab_rename(&tab_id, &name);
        if outcome.is_ok() {
            tabs[index].label = name;
        }
        errors.extend(rename_failure_to_report(&tab_id, outcome, reported));
    }
    errors
}

fn rename_failure_to_report(
    tab_id: &str,
    outcome: Result<(), String>,
    reported: &mut HashSet<String, impl BuildHasher>,
) -> Option<String> {
    match outcome {
        Ok(()) => {
            reported.remove(tab_id);
            None
        }
        Err(error) => reported
            .insert(tab_id.to_owned())
            .then(|| format!("herdr tab.rename {tab_id} failed: {error}")),
    }
}

pub fn tab_rename(tab_id: &str, label: &str) -> Result<(), String> {
    request_rpc_result_with_params("tab.rename", &json!({"tab_id": tab_id, "label": label}))
        .map(|_| ())
}

pub fn workspace_rename(workspace_id: &str, label: &str) -> Result<(), String> {
    request_rpc_result_with_params(
        "workspace.rename",
        &json!({"workspace_id": workspace_id, "label": label}),
    )
    .map(|_| ())
}

#[derive(Clone, Deserialize, Debug)]
pub struct AgentSnapshot {
    pub agent: Option<String>,
    pub terminal_id: TerminalId,
    pub agent_status: String,
    pub tab_id: TabId,
    #[serde(rename = "workspace_id")]
    pub space_id: SpaceId,
    pub pane_id: String,
    pub cwd: Option<String>,
    #[serde(alias = "agent_session")]
    pub session: Option<AgentSession>,
}
pub fn list_agents() -> Result<Vec<AgentSnapshot>, String> {
    let value: Value =
        serde_json::from_str(&request_rpc_result("agent.list")?).map_err(|e| e.to_string())?;
    value
        .get("agents")
        .and_then(Value::as_array)
        .ok_or_else(|| "agent.list response did not contain agents".into())
        .and_then(|a| {
            a.iter()
                .map(|v| {
                    AgentSnapshot::deserialize(v)
                        .map_err(|error| format!("{error} in agent.list entry: {v}"))
                })
                .collect::<Result<Vec<_>, _>>()
        })
}

#[derive(Debug, PartialEq, Eq, Clone, Deserialize)]
pub struct HerdrSpace {
    #[serde(rename = "workspace_id")]
    pub space_id: SpaceId,
    pub label: String,
}

pub fn space_list_result() -> Result<Vec<HerdrSpace>, String> {
    let value: Value =
        serde_json::from_str(&request_rpc_result("workspace.list")?).map_err(|e| e.to_string())?;
    value
        .get("workspaces")
        .and_then(Value::as_array)
        .ok_or_else(|| "workspace.list response did not contain workspaces".to_owned())?
        .iter()
        .map(|workspace| HerdrSpace::deserialize(workspace).map_err(|error| error.to_string()))
        .collect()
}

pub fn route_is_test_run(space_id: &str, tab_id: &str) -> Result<bool, String> {
    if space_list_result()?.iter().any(|workspace| {
        workspace.space_id == space_id && workspace.label.starts_with(TEST_RUN_PREFIX)
    }) {
        return Ok(true);
    }
    Ok(tab_list_result()?
        .iter()
        .any(|tab| tab.tab_id == tab_id && tab.label.starts_with(TEST_RUN_PREFIX)))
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
    let mut agents = list_agents()?;
    let mut tabs = tab_list_result()?;
    retain_mirrored(&mut agents, &mut tabs, &space_list_result()?);
    Ok((agents, tabs))
}

#[must_use]
pub fn lifecycle_subscriptions() -> Vec<Value> {
    vec![
        json!({SUBSCRIPTION_TYPE_KEY: "pane.created"}),
        json!({SUBSCRIPTION_TYPE_KEY: "pane.closed"}),
        json!({SUBSCRIPTION_TYPE_KEY: "pane.agent_detected"}),
        json!({SUBSCRIPTION_TYPE_KEY: "tab.closed"}),
        json!({SUBSCRIPTION_TYPE_KEY: "workspace.closed"}),
    ]
}

#[must_use]
pub fn status_subscriptions(pane_ids: &[String]) -> Vec<Value> {
    pane_ids
        .iter()
        .map(|pane_id| json!({SUBSCRIPTION_TYPE_KEY: "pane.agent_status_changed", "pane_id": pane_id}))
        .collect()
}

pub struct HerdrSubscription {
    reader: tokio::io::BufReader<tokio::net::UnixStream>,
    line_buffer: Vec<u8>,
}

pub async fn subscribe_herdr_events(subscriptions: &[Value]) -> Result<HerdrSubscription, String> {
    let path = legacy_socket_path()?;
    let id = next_rpc_id();
    let request = json!({
        RPC_ID_KEY: id,
        "method": "events.subscribe",
        "params": {"subscriptions": subscriptions},
    });
    tokio::time::timeout(Duration::from_secs(4), async {
        let mut stream = tokio::net::UnixStream::connect(&path)
            .await
            .map_err(|error| format!("herdr subscribe connect failed: {error}"))?;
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
            return Err("herdr subscribe stream closed before ack".to_owned());
        }
        let response: Value = serde_json::from_str(&line).map_err(|error| error.to_string())?;
        if let Some(error) = response.get(ERROR_KEY) {
            return Err(format!(
                "herdr events.subscribe failed: {} {}",
                error.get(ERROR_CODE_KEY).unwrap_or(&Value::Null),
                error
                    .get(ERROR_MESSAGE_KEY)
                    .and_then(Value::as_str)
                    .unwrap_or("unknown error")
            ));
        }
        let returned_id = response
            .get(RPC_ID_KEY)
            .and_then(Value::as_str)
            .unwrap_or("<missing>");
        if returned_id != id {
            return Err(format!(
                "herdr returned response id {returned_id} for request {id}"
            ));
        }
        let started = response
            .pointer("/result/type")
            .and_then(Value::as_str)
            .unwrap_or("");
        if started != "subscription_started" {
            return Err(format!(
                "herdr events.subscribe ack was not subscription_started: {response}"
            ));
        }
        Ok(HerdrSubscription {
            reader,
            line_buffer: Vec::new(),
        })
    })
    .await
    .map_err(|_| "herdr subscribe connect timed out".to_owned())?
}

impl HerdrSubscription {
    pub async fn next_event(&mut self) -> Result<Value, String> {
        let read = self
            .reader
            .read_until(b'\n', &mut self.line_buffer)
            .await
            .map_err(|error| error.to_string())?;
        if read == 0 || !self.line_buffer.ends_with(b"\n") {
            return Err("herdr subscribe stream closed".to_owned());
        }
        let line = String::from_utf8(std::mem::take(&mut self.line_buffer))
            .map_err(|error| error.to_string())?;
        let value: Value = serde_json::from_str(&line).map_err(|error| error.to_string())?;
        if let Some(error) = value.get(ERROR_KEY) {
            return Err(format!(
                "herdr subscribe event error: {} {}",
                error.get(ERROR_CODE_KEY).unwrap_or(&Value::Null),
                error
                    .get(ERROR_MESSAGE_KEY)
                    .and_then(Value::as_str)
                    .unwrap_or("unknown error")
            ));
        }
        if value.get(EVENT_KEY).and_then(Value::as_str).is_none() {
            return Err(format!("herdr subscribe line was not an event: {value}"));
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::{Value, json};
    use tokio::io::AsyncWriteExt;

    use super::{
        AgentSession, AgentSnapshot, HerdrSubscription, HerdrTab, NAME_WORDS,
        acknowledge_prompt_result, generated_tab_name, rename_failure_to_report,
        tabs_needing_names,
    };

    #[tokio::test]
    async fn next_event_survives_cancellation_across_a_split_write() {
        let (mut server, client) = tokio::net::UnixStream::pair().expect("unix socket pair");
        let mut subscription = HerdrSubscription {
            reader: tokio::io::BufReader::new(client),
            line_buffer: Vec::new(),
        };
        let line = format!(
            "{}\n",
            json!({"event": "pane.agent_status_changed", "data": {"pane_id": "p1"}})
        );
        let split_at = line.len() / 2;
        let (first_half, second_half) = line.split_at(split_at);
        server.write_all(first_half.as_bytes()).await.unwrap();
        server.flush().await.unwrap();

        let second_half = second_half.to_owned();
        let writer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            server.write_all(second_half.as_bytes()).await.unwrap();
            server.flush().await.unwrap();
        });

        let mut competing_branch_ticks = 0;
        let event = loop {
            tokio::select! {
                result = subscription.next_event() => break result,
                () = tokio::time::sleep(Duration::from_millis(50)) => { competing_branch_ticks += 1; }
            }
        };
        writer.await.unwrap();

        assert!(
            competing_branch_ticks > 0,
            "the competing branch must actually have fired to exercise cancellation"
        );
        let event = event.expect("the event parses intact despite repeated cancellation");
        assert_eq!(
            event.get("event").and_then(Value::as_str),
            Some("pane.agent_status_changed")
        );
    }

    #[test]
    fn prompt_stalls_are_acknowledged_but_real_errors_are_preserved() {
        let cases = [
            (
                Err("herdr agent.prompt failed: agent_prompt_stalled state was not observed"),
                Ok("prompt submitted; Herdr state unconfirmed"),
            ),
            (
                Err("herdr RPC connect failed: no socket"),
                Err("herdr RPC connect failed: no socket"),
            ),
            (
                Err("herdr agent.prompt failed: agent_not_found agent_prompt_stalled"),
                Err("herdr agent.prompt failed: agent_not_found agent_prompt_stalled"),
            ),
            (Ok("{\"state\":\"working\"}"), Ok("{\"state\":\"working\"}")),
        ];
        for (result, expected) in cases {
            assert_eq!(
                acknowledge_prompt_result(result.map(str::to_owned).map_err(str::to_owned)),
                expected.map(str::to_owned).map_err(str::to_owned)
            );
        }
    }

    #[test]
    fn generated_tab_names_are_deterministic_three_word_names_from_the_word_list() {
        for tab_id in ["w-1:1", "w-1:2", "w-9:14", "testrun-tab"] {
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
        for siblings in [
            ["w-1:1", "w-1:2", "w-1:3"],
            ["w25:t35", "w25:t36", "w25:t37"],
            ["w1W:t1", "w1W:t2", "w1W:t4"],
        ] {
            let first_words: std::collections::HashSet<String> = siblings
                .iter()
                .map(|id| generated_tab_name(id).split('-').next().unwrap().to_owned())
                .collect();
            assert_eq!(
                first_words.len(),
                siblings.len(),
                "sibling ids {siblings:?} differ in their first word"
            );
        }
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
            terminal_id: format!("{tab_id}:terminal").into(),
            agent_status: "idle".to_owned(),
            tab_id: tab_id.into(),
            space_id: "w-1".into(),
            pane_id: format!("{tab_id}:pane"),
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
            space_id: "w-1".into(),
            label: label.to_owned(),
        }
    }

    #[test]
    fn only_numeric_labelled_tabs_with_a_reported_session_are_named() {
        let generated = generated_tab_name("w-1:5");
        let agents = [
            agent_in_tab("w-1:1", true),
            agent_in_tab("w-1:2", true),
            agent_in_tab("w-1:3", false),
            agent_in_tab("w-1:5", true),
        ];
        let tabs = [
            tab("w-1:1", "3"),
            tab("w-1:2", "build"),
            tab("w-1:3", "4"),
            tab("w-1:4", "5"),
            tab("w-1:5", &generated),
        ];
        assert_eq!(
            tabs_needing_names(&agents, &tabs),
            [(0, generated_tab_name("w-1:1"))],
            "owner labels, session-less tabs, agentless tabs, and generated names are left alone"
        );
    }

    #[test]
    fn a_failing_rename_is_reported_once_per_tab_until_it_succeeds() {
        let mut reported = std::collections::HashSet::new();
        let failure = || Err("socket gone".to_owned());
        let steps: [(&str, Result<(), String>, Option<&str>); 6] = [
            ("w-1:1", failure(), Some("socket gone")),
            ("w-1:1", failure(), None),
            ("w-1:2", failure(), Some("socket gone")),
            ("w-1:1", Ok(()), None),
            ("w-1:1", failure(), Some("socket gone")),
            ("w-1:2", failure(), None),
        ];
        for (tab_id, outcome, expected) in steps {
            assert_eq!(
                rename_failure_to_report(tab_id, outcome, &mut reported).as_deref(),
                expected
                    .map(|text| format!("herdr tab.rename {tab_id} failed: {text}"))
                    .as_deref(),
                "{tab_id}"
            );
        }
    }
}
