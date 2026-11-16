use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use herdr_connect_rs::{
    ActivityFrame, Chat, Discord, HerdrSubscription, PermissionResponder, Slack,
    format_thread_name, generated_tab_name, layout, list_agents, slack_channel_name,
    subscribe_herdr_events,
};
use serde_json::{Value, json};
use serial_test::serial;
use slack_morphism::prelude::*;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::AbortHandle;

use super::{
    BlockedCaptureGuild, active_threads_for_guild, activity_binary_path, blocked_capture_cleanup,
    blocked_capture_guild, channel_with_topic_is_absent, claude_testrun_dir, codex_testrun_dir,
    discord_tuple, guild_channel_with_topic, thread_messages,
};
use crate::{
    BridgeState, ChatConnection, doorbell_snapshot, handle_activity_event, handle_live_event,
    resolve_session_path, run_permission_broker,
};

const SPACE: &str = "testrun-hc-bridge";
const TAB: &str = "testrun-hc-claude";
const RENAMED_TAB: &str = "testrun-hc-renamed";
const RENAMED_SPACE: &str = "testrun-hc-bridged";
const CODEX_SPACE: &str = "testrun-hc-codex";
const CODEX_TAB: &str = "testrun-hc-codex";
pub(super) const INPUT_SPACE: &str = "testrun-hc-input";
const UNNAMED_SPACE: &str = "testrun-hc-unnamed";
pub(super) const PERMISSION_SPACE: &str = "testrun-hc-permission";
pub(super) const ACTIVITY_SPACE: &str = "testrun-hc-activity";
const SPACES: [&str; 7] = [
    SPACE,
    RENAMED_SPACE,
    CODEX_SPACE,
    INPUT_SPACE,
    UNNAMED_SPACE,
    PERMISSION_SPACE,
    ACTIVITY_SPACE,
];
const PROMPT: &str = "Reply with exactly the single word alpha and nothing else.";
const STEP: Duration = Duration::from_secs(180);

pub(super) struct Fixture {
    pub(super) space: String,
    pub(super) tab: String,
    pub(super) terminal: String,
}

pub(super) struct Mirror<C: Chat> {
    pub(super) connection: ChatConnection<C>,
    state: BridgeState<C>,
    live: UnboundedReceiver<String>,
    activity_tx: UnboundedSender<ActivityFrame>,
    activity: UnboundedReceiver<ActivityFrame>,
}

impl<C: Chat> Mirror<C> {
    fn new(connection: ChatConnection<C>) -> Self {
        let (live_tx, live) = unbounded_channel();
        let (activity_tx, activity) = unbounded_channel();
        Self {
            connection,
            state: BridgeState {
                live_tx: Some(live_tx),
                ..BridgeState::default()
            },
            live,
            activity_tx,
            activity,
        }
    }

    async fn listen(&self, socket: &Path) -> Result<AbortHandle, String> {
        let responder = Arc::clone(&self.connection.1);
        let activity_tx = self.activity_tx.clone();
        let path = socket.to_path_buf();
        let broker =
            tokio::spawn(async move { run_permission_broker(&path, responder, activity_tx).await });
        let deadline = Instant::now() + Duration::from_secs(2);
        while !socket.exists() {
            if Instant::now() > deadline || broker.is_finished() {
                broker.abort();
                return Err(format!("broker did not bind {}", socket.display()));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(broker.abort_handle())
    }
}

pub(super) struct Brokers {
    sockets: Vec<PathBuf>,
    tasks: Vec<AbortHandle>,
}

impl Drop for Brokers {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        for socket in &self.sockets {
            let _ = std::fs::remove_file(socket);
        }
    }
}

pub(super) fn herdr_app(command: &str, params: &Value) -> Result<Value, String> {
    if std::env::var_os("HERDR_APP_HOME").is_none() {
        return Err(
            "HERDR_APP_HOME is unset: point it at the home of a running herdr-app window".into(),
        );
    }
    herdr_connect_rs::herdr_app(command, params)
}

pub(super) fn hc(args: &[&str]) -> Result<Value, String> {
    let (command, rest) = args.split_first().ok_or("hc needs a command")?;
    let output = Command::new("hc")
        .arg(command)
        .arg("--json")
        .args(rest)
        .output()
        .map_err(|error| format!("hc {}: {error}", args.join(" ")))?;
    if !output.status.success() {
        return Err(format!(
            "hc {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    serde_json::from_slice(&output.stdout).map_err(|error| error.to_string())
}

fn id(created: &Value, key: &str) -> Result<String, String> {
    created
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("herdr-app space.new returned no {key}: {created}"))
}

pub(super) fn start_space(
    space: &str,
    tab: &str,
    cwd: &Path,
    argv: &Value,
) -> Result<Fixture, String> {
    let created = herdr_app(
        "space.new",
        &json!({
            "name": space,
            "folder": cwd,
            "tab": tab,
            "argv": argv,
            "focus": false,
        }),
    )?;
    Ok(Fixture {
        space: id(&created, "space")?,
        tab: id(&created, "tab")?,
        terminal: id(&created, "terminal")?,
    })
}

pub(super) fn start_claude(space: &str, tab: &str, cwd: &Path) -> Result<Fixture, String> {
    let home = std::env::var("HOME").map_err(|_| "HOME is unset".to_owned())?;
    let hook = format!(
        "{} session --vendor claude",
        activity_binary_path()?.display()
    );
    let settings =
        json!({"hooks": {"SessionStart": [{"hooks": [{"type": "command", "command": hook}]}]}});
    start_space(
        space,
        tab,
        cwd,
        &json!([
            Path::new(&home).join(".local/bin/claude"),
            "--model",
            "haiku",
            "--settings",
            settings.to_string(),
        ]),
    )
}

pub(super) fn leftover_spaces() -> Result<usize, String> {
    Ok(layout()?
        .spaces
        .iter()
        .filter(|space| SPACES.contains(&space.label.as_str()))
        .count())
}

pub(super) fn leftover_terminal(terminal: &str) -> Result<bool, String> {
    Ok(hc(&["ls", "--all"])?
        .get("terminals")
        .and_then(Value::as_array)
        .ok_or("hc ls returned no terminals")?
        .iter()
        .any(|listed| listed.get("address").and_then(Value::as_str) == Some(terminal)))
}

pub(super) async fn close_fixture(fixture: &Fixture) -> Result<(), String> {
    if layout()?
        .spaces
        .iter()
        .any(|space| space.space_id == fixture.space.as_str())
    {
        herdr_app(
            "space.close",
            &json!({"id": fixture.space, "confirmed": true}),
        )?;
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let terminal = hc(&["ls", "--all"])?
            .get("terminals")
            .and_then(Value::as_array)
            .and_then(|terminals| {
                terminals
                    .iter()
                    .find(|listed| {
                        listed.get("address").and_then(Value::as_str)
                            == Some(fixture.terminal.as_str())
                    })
                    .cloned()
            });
        match terminal {
            None => return Ok(()),
            Some(listed) if listed.get("state").and_then(Value::as_str) == Some("finished") => {
                hc(&["rm", &fixture.terminal])?;
                return Ok(());
            }
            Some(_) if Instant::now() > deadline => {
                return Err(format!("hc terminal {} did not finish", fixture.terminal));
            }
            Some(_) => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
}

async fn testrun_slack_channels(slack: &Slack) -> Result<Vec<SlackChannelInfo>, String> {
    Ok(slack
        .channels()
        .await
        .map_err(String::from)?
        .into_iter()
        .filter(|channel| {
            channel.name.as_deref().is_some_and(|name| {
                SPACES
                    .iter()
                    .any(|space| name.starts_with(&format!("{space}-")))
            })
        })
        .collect())
}

async fn archive_slack_channels(slack: &Slack) -> Result<usize, String> {
    let token = SlackApiToken::new(
        std::env::var("SLACK_TEST_BOT_TOKEN")
            .map_err(|_| "SLACK_TEST_BOT_TOKEN is unset".to_owned())?
            .into(),
    );
    let client =
        SlackClient::new(SlackClientHyperConnector::new().map_err(|error| error.to_string())?);
    for channel in testrun_slack_channels(slack).await? {
        client
            .open_session(&token)
            .conversations_archive(&SlackApiConversationsArchiveRequest::new(channel.id))
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(testrun_slack_channels(slack).await?.len())
}

pub(super) async fn slack_channel(
    slack: &Slack,
    fixture: &Fixture,
) -> Result<Option<SlackChannelInfo>, String> {
    let topic = format!("herdr workspace [{}] tab [{}]", fixture.space, fixture.tab);
    Ok(slack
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

pub(super) async fn discord_thread(
    guild: &BlockedCaptureGuild,
    fixture: &Fixture,
) -> Result<Option<twilight_model::channel::Channel>, String> {
    let Ok(channel) =
        guild_channel_with_topic(guild, &format!("herdr workspace [{}]", fixture.space)).await
    else {
        return Ok(None);
    };
    let suffix = format!(" [{}]", fixture.tab);
    Ok(active_threads_for_guild(guild)
        .await?
        .into_iter()
        .find(|thread| {
            thread.parent_id == Some(channel.id)
                && thread
                    .name
                    .as_deref()
                    .is_some_and(|name| name.ends_with(&suffix))
        }))
}

pub(super) struct Bridge {
    events: HerdrSubscription,
    pub(super) discord: Mirror<Discord>,
    pub(super) slack: Mirror<Slack>,
}

impl Bridge {
    pub(super) async fn start(
        guild: &BlockedCaptureGuild,
        slack_chat: &Arc<Slack>,
    ) -> Result<Self, String> {
        let mut bridge = Self {
            events: subscribe_herdr_events().await?,
            discord: Mirror::new(discord_tuple(guild)),
            slack: Mirror::new((
                Arc::clone(slack_chat),
                Arc::new(PermissionResponder::new(Arc::clone(slack_chat))),
                slack_chat.owner_identity().clone(),
            )),
        };
        bridge.snapshot().await;
        Ok(bridge)
    }

    async fn snapshot(&mut self) {
        doorbell_snapshot(&self.discord.connection, &mut self.discord.state).await;
        doorbell_snapshot(&self.slack.connection, &mut self.slack.state).await;
    }

    pub(super) async fn listen(
        &self,
        discord_socket: &Path,
        slack_socket: &Path,
    ) -> Result<Brokers, String> {
        let mut brokers = Brokers {
            sockets: vec![discord_socket.to_path_buf(), slack_socket.to_path_buf()],
            tasks: Vec::new(),
        };
        brokers
            .tasks
            .push(self.discord.listen(discord_socket).await?);
        brokers.tasks.push(self.slack.listen(slack_socket).await?);
        Ok(brokers)
    }

    pub(super) async fn pump<F, Fut>(&mut self, goal: &str, mut reached: F) -> Result<(), String>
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
                result = self.events.next_doorbell() => {
                    result?;
                    self.snapshot().await;
                }
                Some(terminal) = self.discord.live.recv() => {
                    handle_live_event(&self.discord.connection, &terminal, &mut self.discord.state).await;
                }
                Some(terminal) = self.slack.live.recv() => {
                    handle_live_event(&self.slack.connection, &terminal, &mut self.slack.state).await;
                }
                Some(frame) = self.discord.activity.recv() => {
                    handle_activity_event(&self.discord.connection, frame, &mut self.discord.state).await;
                }
                Some(frame) = self.slack.activity.recv() => {
                    handle_activity_event(&self.slack.connection, frame, &mut self.slack.state).await;
                }
                () = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    }
}

fn mentions_alpha(texts: &[String]) -> bool {
    texts
        .iter()
        .any(|text| text.to_lowercase().contains("alpha"))
}

async fn reply_mirrored(
    guild: &BlockedCaptureGuild,
    slack_chat: &Slack,
    fixture: &Fixture,
) -> Result<bool, String> {
    let Some(thread) = discord_thread(guild, fixture).await? else {
        return Ok(false);
    };
    let Some(channel) = slack_channel(slack_chat, fixture).await? else {
        return Ok(false);
    };
    let discord_texts: Vec<String> = thread_messages(guild, thread.id)
        .await?
        .into_iter()
        .map(|(content, _, _)| content)
        .collect();
    let slack_texts: Vec<String> = slack_chat
        .history(&channel.id)
        .await
        .map_err(String::from)?
        .into_iter()
        .filter_map(|message| message.content.text)
        .collect();
    Ok(mentions_alpha(&discord_texts) && mentions_alpha(&slack_texts))
}

async fn names_renamed(
    guild: &BlockedCaptureGuild,
    slack_chat: &Slack,
    fixture: &Fixture,
) -> Result<bool, String> {
    let thread_renamed = discord_thread(guild, fixture)
        .await?
        .and_then(|thread| thread.name)
        .is_some_and(|name| name.starts_with(RENAMED_TAB));
    let channel_renamed = slack_channel(slack_chat, fixture)
        .await?
        .and_then(|channel| channel.name)
        .is_some_and(|name| {
            name.starts_with(&format!("{RENAMED_SPACE}-")) && name.contains(RENAMED_TAB)
        });
    Ok(thread_renamed && channel_renamed)
}

async fn exercise(
    guild: &BlockedCaptureGuild,
    slack_chat: &Arc<Slack>,
    fixture: &Fixture,
) -> Result<(), String> {
    let mut bridge = Bridge::start(guild, slack_chat).await?;
    bridge
        .pump(
            "Discord thread and Slack channel for the hc tab",
            || async {
                Ok(discord_thread(guild, fixture).await?.is_some()
                    && slack_channel(slack_chat, fixture).await?.is_some())
            },
        )
        .await?;

    let terminal = fixture.terminal.clone();
    let prompt = tokio::task::spawn_blocking(move || hc(&["send", &terminal, PROMPT]));
    bridge
        .pump("the reply alpha mirrored to Discord and Slack", || {
            reply_mirrored(guild, slack_chat, fixture)
        })
        .await?;
    prompt.await.map_err(|error| error.to_string())??;

    herdr_app(
        "tab.rename",
        &json!({"id": fixture.tab, "name": RENAMED_TAB}),
    )?;
    herdr_app(
        "space.rename",
        &json!({"id": fixture.space, "name": RENAMED_SPACE}),
    )?;
    bridge
        .pump("renamed Discord thread and Slack channel", || {
            names_renamed(guild, slack_chat, fixture)
        })
        .await?;

    close_and_observe(&mut bridge, guild, slack_chat, fixture).await
}

async fn close_and_observe(
    bridge: &mut Bridge,
    guild: &BlockedCaptureGuild,
    slack_chat: &Slack,
    fixture: &Fixture,
) -> Result<(), String> {
    herdr_app(
        "space.close",
        &json!({"id": fixture.space, "confirmed": true}),
    )?;
    let topic = format!("herdr workspace [{}]", fixture.space);
    bridge
        .pump(
            "deleted Discord channel and archived Slack channel",
            || async {
                Ok(channel_with_topic_is_absent(guild, &topic).await?
                    && slack_channel(slack_chat, fixture).await?.is_none())
            },
        )
        .await
}

async fn generated_names_shown(
    guild: &BlockedCaptureGuild,
    slack_chat: &Slack,
    fixture: &Fixture,
    expected: &(String, String, String),
) -> Result<bool, String> {
    let (name, thread_name, channel_name) = expected;
    let labeled = layout()?
        .tabs
        .iter()
        .any(|tab| tab.tab_id == fixture.tab.as_str() && tab.label == *name);
    let thread = discord_thread(guild, fixture)
        .await?
        .and_then(|thread| thread.name);
    let channel = slack_channel(slack_chat, fixture)
        .await?
        .and_then(|channel| channel.name);
    Ok(labeled && thread.as_ref() == Some(thread_name) && channel.as_ref() == Some(channel_name))
}

async fn exercise_unnamed(
    guild: &BlockedCaptureGuild,
    slack_chat: &Arc<Slack>,
    fixture: &Fixture,
) -> Result<(), String> {
    let name = generated_tab_name(&fixture.tab);
    let expected = (
        name.clone(),
        format_thread_name(&name, &fixture.tab)?,
        slack_channel_name(UNNAMED_SPACE, &fixture.space, &name, &fixture.tab)
            .map_err(String::from)?,
    );
    let mut bridge = Bridge::start(guild, slack_chat).await?;
    bridge
        .pump(
            &format!("generated name {name} on the Herdr tab, Discord thread and Slack channel"),
            || generated_names_shown(guild, slack_chat, fixture, &expected),
        )
        .await?;
    close_and_observe(&mut bridge, guild, slack_chat, fixture).await
}

pub(super) async fn codex_ready(terminal: &str) -> Result<(), String> {
    let deadline = Instant::now() + STEP;
    loop {
        let screen = hc(&["read", terminal])?;
        let text = screen
            .get("text")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("hc read returned no text: {screen}"))?;
        if text.contains("Update available") {
            return Err(format!("Codex in {terminal} shows its update dialog"));
        }
        if text.contains("Ask Codex to do anything") {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!(
                "Codex in {terminal} did not reach its prompt: {text}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn codex_session_log(fixture: &Fixture) -> Result<String, String> {
    let home = std::env::var("HOME").map_err(|_| "HOME is unset".to_owned())?;
    let agents = list_agents()?;
    let snapshot = agents
        .iter()
        .find(|agent| agent.terminal_id == fixture.terminal)
        .ok_or_else(|| format!("hc reported no agent in {}", fixture.terminal))?;
    let session = snapshot
        .session
        .as_ref()
        .ok_or("the Codex terminal reported no session")?;
    let log = resolve_session_path(Path::new(&home), snapshot, session)
        .map_err(|error| error.to_string())?;
    let name = log
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| format!("{} has no file name", log.display()))?;
    if name.starts_with("rollout-") && name.ends_with(&format!("-{}.jsonl", session.value)) {
        Ok(name.to_owned())
    } else {
        Err(format!("session {} resolved to {name}", session.value))
    }
}

async fn exercise_codex(
    guild: &BlockedCaptureGuild,
    slack_chat: &Arc<Slack>,
    fixture: &Fixture,
) -> Result<(), String> {
    codex_ready(&fixture.terminal).await?;
    let mut bridge = Bridge::start(guild, slack_chat).await?;
    let terminal = fixture.terminal.clone();
    let prompt = tokio::task::spawn_blocking(move || hc(&["send", &terminal, PROMPT]));
    bridge
        .pump(
            "the Codex reply alpha mirrored to a new Discord thread and Slack channel",
            || reply_mirrored(guild, slack_chat, fixture),
        )
        .await?;
    prompt.await.map_err(|error| error.to_string())??;
    println!(
        "observed: Codex session log {}",
        codex_session_log(fixture)?
    );
    close_and_observe(&mut bridge, guild, slack_chat, fixture).await
}

pub(super) async fn chats_without_leftovers() -> Result<(BlockedCaptureGuild, Arc<Slack>), String> {
    let guild = blocked_capture_guild()
        .ok_or("DISCORD_TOKEN, DISCORD_GUILD_ID and DISCORD_OWNER_ID must be set")?;
    let slack_chat = Arc::new(
        Slack::new(
            std::env::var("SLACK_TEST_BOT_TOKEN")
                .map_err(|_| "SLACK_TEST_BOT_TOKEN is unset".to_owned())?,
            std::env::var("SLACK_TEST_OWNER_ID")
                .map_err(|_| "SLACK_TEST_OWNER_ID is unset".to_owned())?,
        )
        .await
        .map_err(String::from)?,
    );
    assert_eq!(
        leftover_spaces()?,
        0,
        "named zero-leftover check: testrun-hc spaces before the run"
    );
    assert_eq!(
        blocked_capture_cleanup(&guild).await?,
        0,
        "named zero-leftover check: Discord testrun- channels before the run"
    );
    assert_eq!(
        archive_slack_channels(&slack_chat).await?,
        0,
        "named zero-leftover check: testrun-hc Slack channels before the run"
    );
    Ok((guild, slack_chat))
}

pub(super) async fn clean_up(
    guild: &BlockedCaptureGuild,
    slack_chat: &Slack,
    fixture: &Fixture,
    result: Result<(), String>,
) -> Result<(), String> {
    let closed = close_fixture(fixture).await;
    let discord_left = blocked_capture_cleanup(guild).await;
    let slack_left = archive_slack_channels(slack_chat).await;
    let spaces_left = leftover_spaces();
    let terminal_left = leftover_terminal(&fixture.terminal);
    result?;
    closed?;
    assert_eq!(
        spaces_left?, 0,
        "named zero-leftover check: testrun-hc spaces"
    );
    assert!(
        !terminal_left?,
        "named zero-leftover check: the fixture hc terminal"
    );
    assert_eq!(
        discord_left?, 0,
        "named zero-leftover check: Discord testrun- channels"
    );
    assert_eq!(
        slack_left?, 0,
        "named zero-leftover check: testrun-hc Slack channels"
    );
    Ok(())
}

#[tokio::test]
#[serial]
async fn hc_space_is_mirrored_renamed_and_closed_in_discord_and_slack() -> Result<(), String> {
    let (guild, slack_chat) = chats_without_leftovers().await?;
    let home = std::env::var("HOME").map_err(|_| "HOME is unset".to_owned())?;
    let cwd = claude_testrun_dir(Path::new(&home));
    std::fs::create_dir_all(&cwd).map_err(|error| error.to_string())?;
    let fixture = start_claude(SPACE, TAB, &cwd)?;
    let result = exercise(&guild, &slack_chat, &fixture).await;
    clean_up(&guild, &slack_chat, &fixture, result).await
}

#[tokio::test]
#[serial]
async fn hc_codex_session_is_found_from_its_rollout_and_mirrored_after_the_first_prompt()
-> Result<(), String> {
    let (guild, slack_chat) = chats_without_leftovers().await?;
    let home = std::env::var("HOME").map_err(|_| "HOME is unset".to_owned())?;
    let cwd = codex_testrun_dir(Path::new(&home));
    std::fs::create_dir_all(&cwd).map_err(|error| error.to_string())?;
    let fixture = start_space(
        CODEX_SPACE,
        CODEX_TAB,
        &cwd,
        &json!([
            "codex",
            "--no-daemon",
            "-c",
            "check_for_update_on_startup=false"
        ]),
    )?;
    let result = exercise_codex(&guild, &slack_chat, &fixture).await;
    clean_up(&guild, &slack_chat, &fixture, result).await
}

#[tokio::test]
#[serial]
async fn unnamed_hc_tab_with_a_claude_session_gets_a_generated_name_in_herdr_discord_and_slack()
-> Result<(), String> {
    let (guild, slack_chat) = chats_without_leftovers().await?;
    let home = std::env::var("HOME").map_err(|_| "HOME is unset".to_owned())?;
    let cwd = claude_testrun_dir(Path::new(&home));
    std::fs::create_dir_all(&cwd).map_err(|error| error.to_string())?;
    let fixture = start_claude(UNNAMED_SPACE, "", &cwd)?;
    let result = exercise_unnamed(&guild, &slack_chat, &fixture).await;
    clean_up(&guild, &slack_chat, &fixture, result).await
}
