use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use herdr_connect_rs::{
    ActivityFrame, Bridge, Chat, ChatScope, Closed, Component, Host, PermissionResponder, Renamed,
    Rex, Slack, SlackArchive, SlackRoute, bridge, handle_component, handle_owner_message,
    slack_channel_name,
};
use serde_json::{Value, json};
use serial_test::serial;
use slack_morphism::prelude::*;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use super::hc_bridge::start_space;
use super::{activity_binary_path, claude_testrun_dir};
use crate::{
    BridgeState, ChatConnection, doorbell_snapshot, handle_activity_event, handle_live_event,
    run_permission_broker, scope_topology, sync_startup_topology,
};

const STEP: Duration = Duration::from_secs(180);
const ALLOWED: &str = "Bash(python3 -c *)";
const PERMISSION_FILE: &str = "testrun-rex-permission";

#[derive(Clone, Copy, Debug)]
enum Kind {
    Hc,
    Rex,
}

struct Tab {
    space: String,
    window: String,
    terminal: String,
}

fn rex(args: &[&str]) -> Result<Value, String> {
    serde_json::from_slice(&rex_output(args)?).or(Ok(Value::Null))
}

fn rex_output(args: &[&str]) -> Result<Vec<u8>, String> {
    let output = Command::new("rex")
        .args(args)
        .env_remove("REX_SESSION")
        .env_remove("REX_BLOCK")
        .output()
        .map_err(|error| format!("rex {}: {error}", args.join(" ")))?;
    if !output.status.success() {
        return Err(format!(
            "rex {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(output.stdout)
}

fn claude_argv(socket: &Path) -> Result<Vec<String>, String> {
    let binary = activity_binary_path()?.display().to_string();
    let command = |args: String| json!({"type": "command", "command": format!("{binary} {args}")});
    let socket = socket.display();
    let settings = json!({"permissions": {"allow": [ALLOWED]}, "hooks": {
        "SessionStart": [{"hooks": [command("session --vendor claude".to_owned())]}],
        "PermissionRequest": [{"hooks": [command(format!("hook --vendor claude --socket {socket}"))]}],
        "PreToolUse": [{"matcher": "", "hooks": [command(format!("activity --vendor claude --socket {socket}"))]}],
    }});
    Ok(vec![
        "claude".to_owned(),
        "--model".to_owned(),
        "haiku".to_owned(),
        "--setting-sources".to_owned(),
        "project".to_owned(),
        "--permission-mode".to_owned(),
        "manual".to_owned(),
        "--settings".to_owned(),
        settings.to_string(),
    ])
}

fn start(kind: Kind, label: &str, cwd: &Path, argv: &[String]) -> Result<Tab, String> {
    match kind {
        Kind::Hc => {
            let fixture = start_space(label, label, cwd, &json!(argv))?;
            Ok(Tab {
                space: fixture.space,
                window: fixture.tab,
                terminal: fixture.terminal,
            })
        }
        Kind::Rex => {
            let cwd = cwd.display().to_string();
            let mut words = vec![
                "--autostart=false",
                "new",
                label,
                "-c",
                &cwd,
                "--window",
                label,
                "--json",
                "--",
            ];
            words.extend(argv.iter().map(String::as_str));
            let created = rex(&words)?;
            let text = |pointer: &str| {
                created
                    .pointer(pointer)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| format!("rex new returned no {pointer}: {created}"))
            };
            Ok(Tab {
                space: text("/session_id")?,
                window: text("/initial_windows/0/window_id")?,
                terminal: text("/initial_windows/0/block_ids/0")?,
            })
        }
    }
}

struct Driver {
    connection: ChatConnection<Slack<Bridge>>,
    state: BridgeState<Slack<Bridge>>,
    events: <Bridge as Host>::Subscription,
    terminals: UnboundedReceiver<String>,
    activity_tx: UnboundedSender<ActivityFrame>,
    activity: UnboundedReceiver<ActivityFrame>,
}

impl Driver {
    async fn start(chat: &Arc<Slack<Bridge>>, socket: &Path) -> Result<Self, String> {
        let (live_tx, terminals) = unbounded_channel();
        let (activity_tx, activity) = unbounded_channel();
        let responder = Arc::new(PermissionResponder::new(Arc::clone(chat)));
        let broker_responder = Arc::clone(&responder);
        let broker_activity = activity_tx.clone();
        let path = socket.to_path_buf();
        tokio::spawn(async move {
            run_permission_broker(&path, broker_responder, broker_activity).await
        });
        let mut live = Self {
            connection: (Arc::clone(chat), responder, chat.owner_identity().clone()),
            state: BridgeState {
                live_tx: Some(live_tx),
                ..BridgeState::default()
            },
            events: bridge().subscribe().await?,
            terminals,
            activity_tx,
            activity,
        };
        doorbell_snapshot(&live.connection, &mut live.state).await;
        Ok(live)
    }

    async fn pump<F, Fut>(&mut self, goal: &str, mut reached: F) -> Result<(), String>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<bool, String>>,
    {
        let deadline = Instant::now() + STEP;
        loop {
            if reached().await? {
                println!("observed: {goal}");
                return Ok(());
            }
            if Instant::now() > deadline {
                return Err(format!("timed out waiting for {goal}"));
            }
            tokio::select! {
                result = Bridge::next_doorbell(&mut self.events) => {
                    result?;
                    doorbell_snapshot(&self.connection, &mut self.state).await;
                }
                Some(terminal) = self.terminals.recv() => {
                    handle_live_event(&self.connection, &terminal, &mut self.state).await;
                }
                Some(frame) = self.activity.recv() => {
                    handle_activity_event(&self.connection, frame, &mut self.state).await;
                }
                () = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    }

    fn chat(&self) -> &Slack<Bridge> {
        &self.connection.0
    }

    async fn owner_post(&self, channel: &SlackChannelId, text: &str) -> Result<(), String> {
        let ts = self
            .chat()
            .send(
                &SlackRoute {
                    channel: channel.clone(),
                },
                text,
            )
            .await
            .map_err(String::from)?;
        let posted: SlackMessageEvent = serde_json::from_value(json!({
            "ts": ts, "channel": channel, "user": self.chat().owner_id(), "text": text,
        }))
        .map_err(|error| error.to_string())?;
        handle_owner_message(&self.connection.1, posted, &self.activity_tx).await
    }

    async fn tap(
        &self,
        channel: &SlackChannelId,
        ts: &str,
        custom_id: String,
    ) -> Result<(), String> {
        let interaction = serde_json::from_value(json!({
            "team": {"id": "T0"}, "user": {"id": self.chat().owner_id()}, "api_app_id": "A0",
            "container": {"type": "message", "message_ts": ts, "channel_id": channel},
            "trigger_id": "synthetic", "channel": {"id": channel},
            "actions": [{"type": "button", "action_id": custom_id}],
        }))
        .map_err(|error| error.to_string())?;
        Box::pin(handle_component(
            Arc::clone(&self.connection.1),
            Component {
                interaction,
                route: SlackRoute {
                    channel: channel.clone(),
                },
                custom_id,
                values: Vec::new(),
                authorized: true,
            },
        ))
        .await;
        Ok(())
    }
}

async fn tab_channel(chat: &Slack<Bridge>, tab: &Tab) -> Result<Option<SlackChannelInfo>, String> {
    let topic = format!("herdr workspace [{}] tab [{}]", tab.space, tab.window);
    Ok(chat
        .channels()
        .await
        .map_err(String::from)?
        .into_iter()
        .find(|channel| {
            channel
                .topic
                .as_ref()
                .is_some_and(|value| value.value == topic)
        }))
}

async fn messages(
    chat: &Slack<Bridge>,
    channel: &SlackChannelId,
) -> Result<Vec<(String, String)>, String> {
    chat.history(channel)
        .await
        .map_err(String::from)?
        .iter()
        .map(|message| {
            serde_json::to_string(&message.content)
                .map(|json| (message.origin.ts.to_string(), json))
                .map_err(|error| error.to_string())
        })
        .collect()
}

fn find_action(messages: &[(String, String)], prefix: &str) -> Option<(String, String)> {
    messages.iter().find_map(|(ts, json)| {
        let (_, rest) = json.split_once(prefix)?;
        Some((ts.clone(), rest.split('"').next()?.to_owned()))
    })
}

fn agent_status(terminal: &str) -> Result<Option<String>, String> {
    Ok(bridge()
        .topology()?
        .0
        .into_iter()
        .find(|agent| agent.terminal_id == terminal)
        .map(|agent| agent.agent_status))
}

async fn mirror_and_prompt(
    live: &mut Driver,
    tab: &Tab,
    label: &str,
) -> Result<SlackChannelId, String> {
    let chat = Arc::clone(&live.connection.0);
    live.pump(
        "a Slack channel for the tab with a reported session",
        || async { Ok(tab_channel(&chat, tab).await?.is_some()) },
    )
    .await?;
    let channel = tab_channel(&chat, tab).await?.ok_or("channel vanished")?;
    let expected =
        slack_channel_name(label, &tab.space, label, &tab.window).map_err(String::from)?;
    println!(
        "observed: channel name {:?}, expected {expected}",
        channel.name
    );
    if channel.name.as_deref() != Some(expected.as_str()) {
        return Err(format!("channel name {:?} is not {expected}", channel.name));
    }
    live.owner_post(
        &channel.id,
        "Reply with exactly the single word alpha and nothing else.",
    )
    .await?;
    live.pump("the reply alpha mirrored to Slack", || async {
        Ok(messages(&chat, &channel.id)
            .await?
            .iter()
            .any(|(_, json)| json.contains("\"alpha\"") || json.contains("\"Alpha\"")))
    })
    .await?;
    Ok(channel.id)
}

fn timestamps(messages: &[(String, String)], needle: &str) -> Result<Vec<f64>, String> {
    messages
        .iter()
        .filter(|(_, json)| json.to_lowercase().contains(needle))
        .map(|(ts, _)| {
            ts.parse::<f64>()
                .map_err(|error| format!("ts {ts}: {error}"))
        })
        .collect()
}

async fn terminal_prompt(
    live: &mut Driver,
    channel: &SlackChannelId,
    tab: &Tab,
) -> Result<(), String> {
    let chat = Arc::clone(&live.connection.0);
    live.pump("the agent idle before the terminal prompt", || async {
        Ok(matches!(
            agent_status(&tab.terminal)?.as_deref(),
            Some("idle" | "done")
        ))
    })
    .await?;
    let reply = format!("bravo{}", std::process::id());
    let prompt = format!("reply with exactly the single word {reply} and nothing else.");
    let terminal = tab.terminal.clone();
    let sent_prompt = prompt.clone();
    tokio::task::spawn_blocking(move || bridge().send(&terminal, &sent_prompt, false))
        .await
        .map_err(|error| error.to_string())??;
    let quoted = format!("\"{reply}\"");
    live.pump("the terminal prompt and its reply in Slack", || async {
        let listed = messages(&chat, channel).await?;
        Ok(!timestamps(&listed, &prompt)?.is_empty() && !timestamps(&listed, &quoted)?.is_empty())
    })
    .await?;
    let listed = messages(&chat, channel).await?;
    let prompts = timestamps(&listed, &prompt)?;
    let replies = timestamps(&listed, &quoted)?;
    println!("observed: terminal prompt at {prompts:?}, reply at {replies:?}");
    match (prompts.as_slice(), replies.as_slice()) {
        ([asked], [answered]) if asked < answered => Ok(()),
        _ => Err(format!(
            "expected the terminal prompt once before one reply, got prompts {prompts:?} and replies {replies:?}"
        )),
    }
}

async fn restart(chat: &Slack<Bridge>, channel: &SlackChannelId, tab: &Tab) -> Result<(), String> {
    let restarted = live_chat().await?;
    let (agents, layout) = tokio::task::spawn_blocking(|| bridge().topology())
        .await
        .map_err(|error| error.to_string())??;
    let (agents, _, tabs) = scope_topology(agents, &layout, ChatScope::TestRuns, false);
    sync_startup_topology(restarted.as_ref(), &agents, &layout.spaces, &tabs).await;
    let kept = tab_channel(chat, tab).await?;
    println!(
        "observed: after a restart sweep the channel is {:?}, archived {:?}",
        kept.as_ref().map(|found| &found.id),
        kept.as_ref().and_then(|found| found.flags.is_archived)
    );
    if kept.as_ref().map(|found| &found.id) != Some(channel) {
        return Err("the restart sweep did not keep the tab channel".to_owned());
    }
    Ok(())
}

async fn permission(live: &mut Driver, channel: &SlackChannelId, cwd: &Path) -> Result<(), String> {
    let chat = Arc::clone(&live.connection.0);
    let _ = std::fs::remove_file(cwd.join(PERMISSION_FILE));
    live.owner_post(
        channel,
        &format!("Use the Bash tool to run exactly this command and nothing else: touch {PERMISSION_FILE}"),
    )
    .await?;
    live.pump("a pending permission card", || async {
        Ok(find_action(&messages(&chat, channel).await?, "herdr:allow:").is_some())
    })
    .await?;
    let (ts, token) =
        find_action(&messages(&chat, channel).await?, "herdr:allow:").ok_or("card vanished")?;
    live.tap(channel, &ts, format!("herdr:allow:{token}"))
        .await?;
    live.pump("the allowed command created its file", || async {
        Ok(cwd.join(PERMISSION_FILE).exists())
    })
    .await
}

async fn question(live: &mut Driver, channel: &SlackChannelId, tab: &Tab) -> Result<(), String> {
    let chat = Arc::clone(&live.connection.0);
    live.pump("the agent settled before the question", || async {
        Ok(matches!(
            agent_status(&tab.terminal)?.as_deref(),
            Some("idle" | "done")
        ))
    })
    .await?;
    live.owner_post(
        channel,
        "Use the AskUserQuestion tool to ask me one single-select question with header Color and exactly the options Red and Blue. After I answer, reply with only the color I chose.",
    )
    .await?;
    live.pump("a question card", || async {
        Ok(find_action(&messages(&chat, channel).await?, "herdrask:").is_some())
    })
    .await?;
    let (ts, rest) =
        find_action(&messages(&chat, channel).await?, "herdrask:").ok_or("card vanished")?;
    let token = rest
        .split(':')
        .next()
        .ok_or("question token missing")?
        .to_owned();
    live.tap(channel, &ts, format!("herdrask:{token}:1"))
        .await?;
    live.pump(
        "the answer Blue reached the agent and its reply was mirrored",
        || async {
            Ok(chat
                .history(channel)
                .await
                .map_err(String::from)?
                .iter()
                .any(|message| {
                    message.origin.ts.to_string().as_str() > ts.as_str()
                        && message
                            .content
                            .text
                            .as_deref()
                            .is_some_and(|text| text.trim().eq_ignore_ascii_case("Blue"))
                }))
        },
    )
    .await
}

async fn stop(live: &mut Driver, channel: &SlackChannelId, tab: &Tab) -> Result<(), String> {
    let chat = Arc::clone(&live.connection.0);
    live.pump("the agent settled before the stop", || async {
        Ok(matches!(
            agent_status(&tab.terminal)?.as_deref(),
            Some("idle" | "done")
        ))
    })
    .await?;
    live.owner_post(
        channel,
        "Use Bash to run exactly python3 -c 'import time; time.sleep(120)' in the foreground with timeout 180000. Use no other tools. Then reply with exactly STOP DONE.",
    )
    .await?;
    let stop_id = format!("herdrstop:{}", tab.terminal);
    live.pump("a working agent with a Stop button", || async {
        Ok(agent_status(&tab.terminal)?.as_deref() == Some("working")
            && find_action(&messages(&chat, channel).await?, "herdrstop:").is_some())
    })
    .await?;
    let (ts, _) =
        find_action(&messages(&chat, channel).await?, "herdrstop:").ok_or("button vanished")?;
    let tapped = Instant::now();
    live.tap(channel, &ts, stop_id).await?;
    live.pump("the agent left working after Stop", || async {
        Ok(agent_status(&tab.terminal)?.as_deref() != Some("working"))
    })
    .await?;
    if tapped.elapsed() > Duration::from_secs(60) {
        return Err("the agent kept working after Stop".to_owned());
    }
    Ok(())
}

async fn renames(
    live: &mut Driver,
    channel: &SlackChannelId,
    tab: &Tab,
    label: &str,
) -> Result<(), String> {
    let (client, token) = bot_client()?;
    let (space_label, tab_label) = (format!("{label}-space"), format!("{label}-moved"));
    let (space, tab_id, renamed_space, renamed_tab) = (
        tab.space.clone(),
        tab.window.clone(),
        space_label.clone(),
        tab_label.clone(),
    );
    tokio::task::spawn_blocking(move || {
        bridge().rename_space(&space, &renamed_space)?;
        bridge().rename_tab(&tab_id, &renamed_tab)
    })
    .await
    .map_err(|error| error.to_string())??;
    let expected = slack_channel_name(&space_label, &tab.space, &tab_label, &tab.window)
        .map_err(String::from)?;
    live.pump("the channel follows the host rename", || async {
        Ok(client
            .open_session(&token)
            .conversations_info(&SlackApiConversationsInfoRequest::new(channel.clone()))
            .await
            .map_err(|error| error.to_string())?
            .channel
            .name
            .as_deref()
            == Some(expected.as_str()))
    })
    .await?;
    let owner_name = format!("{label}-owner-{}", std::process::id());
    client
        .open_session(&token)
        .conversations_rename(&SlackApiConversationsRenameRequest::new(
            channel.clone(),
            owner_name.clone(),
        ))
        .await
        .map_err(|error| error.to_string())?;
    let renamed: SlackMessageEvent = serde_json::from_value(json!({
        "ts": "1.0", "channel": channel, "user": live.chat().owner_id(), "subtype": "channel_name",
    }))
    .map_err(|error| error.to_string())?;
    live.chat()
        .handle_rename(renamed, |renamed| match renamed {
            Renamed::Tab { tab_id, label } => bridge().rename_tab(&tab_id, &label),
            Renamed::Space { space_id, label } => bridge().rename_space(&space_id, &label),
        })
        .await
        .map_err(String::from)?;
    let tab_id = tab.window.clone();
    live.pump("the owner's channel rename renamed the tab", || async {
        let tab_id = tab_id.clone();
        let owner_name = owner_name.clone();
        Ok(tokio::task::spawn_blocking(move || bridge().layout())
            .await
            .map_err(|error| error.to_string())??
            .tabs
            .iter()
            .any(|listed| listed.tab_id == tab_id.as_str() && listed.label == owner_name))
    })
    .await
}

async fn close(live: &mut Driver, channel: &SlackChannelId, tab: &Tab) -> Result<(), String> {
    let (client, token) = bot_client()?;
    client
        .open_session(&token)
        .conversations_archive(&SlackApiConversationsArchiveRequest::new(channel.clone()))
        .await
        .map_err(|error| error.to_string())?;
    let archived: SlackChannelArchiveEvent = serde_json::from_value(json!({
        "channel": channel, "user": live.chat().owner_id(),
    }))
    .map_err(|error| error.to_string())?;
    live.chat()
        .handle_deletion(SlackArchive(archived), |closed| match closed {
            Closed::Tab(tab_id) => bridge().close_tab(&tab_id),
            Closed::Space(space_id) => bridge().close_space(&space_id),
        })
        .await
        .map_err(String::from)?;
    let tab_id = tab.window.clone();
    live.pump("the owner's archive closed the tab", || async {
        let tab_id = tab_id.clone();
        Ok(!tokio::task::spawn_blocking(move || bridge().layout())
            .await
            .map_err(|error| error.to_string())??
            .tabs
            .iter()
            .any(|listed| listed.tab_id == tab_id.as_str()))
    })
    .await
}

async fn exercise(
    kind: Kind,
    chat: &Arc<Slack<Bridge>>,
    label: &str,
    cwd: &Path,
) -> Result<Tab, String> {
    let socket = std::env::temp_dir().join(format!("{label}-{}.sock", std::process::id()));
    let mut live = Driver::start(chat, &socket).await?;
    let tab = start(kind, label, cwd, &claude_argv(&socket)?)?;
    println!(
        "observed: {kind:?} tab {} terminal {}",
        tab.window, tab.terminal
    );
    let result = async {
        let channel = mirror_and_prompt(&mut live, &tab, label).await?;
        terminal_prompt(&mut live, &channel, &tab).await?;
        restart(chat, &channel, &tab).await?;
        permission(&mut live, &channel, cwd).await?;
        question(&mut live, &channel, &tab).await?;
        stop(&mut live, &channel, &tab).await?;
        renames(&mut live, &channel, &tab, label).await?;
        close(&mut live, &channel, &tab).await
    }
    .await;
    let _ = std::fs::remove_file(&socket);
    let closed = remove(kind, &tab).await;
    result.and(closed).map(|()| tab)
}

async fn remove(kind: Kind, tab: &Tab) -> Result<(), String> {
    match kind {
        Kind::Hc => {
            super::hc_bridge::close_fixture(&super::hc_bridge::Fixture {
                space: tab.space.clone(),
                tab: tab.window.clone(),
                terminal: tab.terminal.clone(),
            })
            .await
        }
        Kind::Rex => {
            let session = tab.space.clone();
            tokio::task::spawn_blocking(move || {
                if bridge()
                    .layout()?
                    .spaces
                    .iter()
                    .any(|space| space.space_id == session.as_str())
                {
                    bridge().close_space(&session)?;
                }
                Ok::<_, String>(())
            })
            .await
            .map_err(|error| error.to_string())?
        }
    }
}

async fn live_chat() -> Result<Arc<Slack<Bridge>>, String> {
    Ok(Arc::new(
        Slack::new(
            std::env::var("SLACK_TEST_BOT_TOKEN").map_err(|_| "SLACK_TEST_BOT_TOKEN is unset")?,
            std::env::var("SLACK_TEST_OWNER_ID").map_err(|_| "SLACK_TEST_OWNER_ID is unset")?,
        )
        .await
        .map_err(String::from)?
        .with_host(bridge()),
    ))
}

fn bot_client() -> Result<(SlackHyperClient, SlackApiToken), String> {
    let token = SlackApiToken::new(
        std::env::var("SLACK_TEST_BOT_TOKEN")
            .map_err(|_| "SLACK_TEST_BOT_TOKEN is unset")?
            .into(),
    );
    let client =
        SlackClient::new(SlackClientHyperConnector::new().map_err(|error| error.to_string())?);
    Ok((client, token))
}

async fn archive_left(chat: &Slack<Bridge>, label: &str) -> Result<usize, String> {
    let left = |channels: Vec<SlackChannelInfo>| -> Vec<SlackChannelId> {
        channels
            .into_iter()
            .filter(|channel| {
                channel
                    .name
                    .as_deref()
                    .is_some_and(|name| name.starts_with(label))
            })
            .map(|channel| channel.id)
            .collect()
    };
    let (client, token) = bot_client()?;
    for channel in left(chat.channels().await.map_err(String::from)?) {
        client
            .open_session(&token)
            .conversations_archive(&SlackApiConversationsArchiveRequest::new(channel))
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(left(chat.channels().await.map_err(String::from)?).len())
}

async fn run(kind: Kind, label: &str) -> Result<(), String> {
    let home = std::env::var("HOME").map_err(|_| "HOME is unset".to_owned())?;
    let cwd: PathBuf = claude_testrun_dir(Path::new(&home));
    std::fs::create_dir_all(&cwd).map_err(|error| error.to_string())?;
    let chat = live_chat().await?;
    let result = Box::pin(exercise(kind, &chat, label, &cwd)).await.map(drop);
    let _ = std::fs::remove_file(cwd.join(PERMISSION_FILE));
    let channels_left = archive_left(&chat, label).await;
    let prefix = label.to_owned();
    let spaces_left = tokio::task::spawn_blocking(move || {
        bridge().layout().map(|layout| {
            layout
                .spaces
                .iter()
                .filter(|space| space.label.starts_with(&prefix))
                .count()
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    result?;
    assert_eq!(
        channels_left?, 0,
        "named zero-leftover check: unarchived {label} Slack channels"
    );
    assert_eq!(
        spaces_left?, 0,
        "named zero-leftover check: {label} spaces and Rex sessions"
    );
    Ok(())
}

#[tokio::test]
#[serial]
async fn rex_tab_mirrors_prompts_cards_stops_renames_and_closes_through_slack() -> Result<(), String>
{
    Box::pin(run(Kind::Rex, "testrun-rex-live")).await
}

#[tokio::test]
#[serial]
async fn hc_tab_behaves_the_same_through_the_router() -> Result<(), String> {
    Box::pin(run(Kind::Hc, "testrun-hc-live")).await
}

#[test]
#[serial]
fn rex_worker_matches_capture_with_scrollback_and_recovers_after_close() -> Result<(), String> {
    let label = "testrun-rex-worker-read";
    let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
    let tab = start(
        Kind::Rex,
        label,
        &cwd,
        &[
            "sh".to_owned(),
            "-c".to_owned(),
            "i=0; while [ \"$i\" -lt 128 ]; do printf 'rex worker row %s\\n' \"$i\"; i=$((i + 1)); done; printf 'rex worker ready\\n'; exec cat".to_owned(),
        ],
    )?;
    let result = check_rex_worker_screen(&tab);
    Rex.close_space(&tab.space)?;
    result?;
    let error = Rex
        .read_screen(&tab.terminal)
        .expect_err("closed Rex terminal must fail");
    assert!(error.contains("not_found"), "{error}");
    assert!(
        Rex.layout()?
            .spaces
            .iter()
            .all(|space| space.space_id != tab.space),
        "named zero-leftover check: {label} Rex session"
    );
    Ok(())
}

#[test]
#[serial]
fn rex_read_fails_in_time_when_its_worker_hangs_and_the_next_read_works() -> Result<(), String> {
    Rex.layout()?;
    let reads = std::thread::spawn(|| {
        loop {
            let started = Instant::now();
            if let Err(error) = Rex.layout() {
                return (error, started.elapsed());
            }
        }
    });
    std::thread::sleep(Duration::from_millis(500));
    let stopped = Command::new("pkill")
        .args(["-STOP", "-x", "rex", "-P", &std::process::id().to_string()])
        .status()
        .map_err(|error| error.to_string())?;
    assert!(stopped.success(), "no Rex worker to stop");
    let (error, waited) = reads
        .join()
        .map_err(|_| "the reading thread panicked".to_owned())?;
    assert!(error.contains("no answer within"), "{error}");
    assert!(waited < Duration::from_secs(11), "{waited:?}");
    Rex.layout()?;
    Ok(())
}

fn check_rex_worker_screen(tab: &Tab) -> Result<(), String> {
    let target = ["-s", &tab.space, "-b", &tab.terminal];
    let size = rex(&[
        "--autostart=false",
        "block",
        "call",
        "-s",
        &tab.space,
        "-b",
        &tab.terminal,
        "size",
    ])?;
    let rows = serde_json::from_value::<usize>(size["rows"].clone())
        .map_err(|error| format!("Rex terminal size: {error}"))?;
    let capture = [&["--autostart=false", "capture"][..], &target].concat();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let output = rex_output(&capture)?;
        let output = String::from_utf8_lossy(&output);
        if output.contains("rex worker ready") {
            let lines: Vec<_> = output.lines().collect();
            if lines.len() <= rows {
                return Err("Rex test terminal has no scrollback".to_owned());
            }
            let expected = lines[lines.len() - rows..].join("\n");
            let actual = Rex.read_screen(&tab.terminal)?;
            if actual != expected {
                return Err("Rex worker screen differs from rex capture".to_owned());
            }
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err("Rex test terminal did not finish writing its screen".to_owned());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}
