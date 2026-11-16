use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use herdr_connect_rs::{Chat, Component, PermissionResponder, Slack, SlackRoute, handle_component};
use serde_json::json;
use serial_test::serial;
use slack_morphism::prelude::*;
use twilight_model::id::Id;
use twilight_model::id::marker::ChannelMarker;

use super::hc_bridge::{
    Bridge, Fixture, PERMISSION_SPACE, chats_without_leftovers, clean_up, discord_thread, hc,
    slack_channel, start_space,
};
use super::hc_input::{claude_cwd, click, wait_state};
use super::{BlockedCaptureGuild, activity_binary_path};

const PENDING: &str = "herdr:allow:";
const EXPIRED: &str = "expired: hook disconnected";
const ALLOWED: &str = "Bash(sleep 15)";
const SETTLE: Duration = Duration::from_secs(180);

#[derive(Clone, Copy, Debug)]
enum Via {
    Discord,
    Slack,
}

struct Row {
    file: &'static str,
    via: Via,
    action: &'static str,
    resolved: &'static str,
    created: bool,
    screen: &'static str,
}

const ROWS: [Row; 2] = [
    Row {
        file: "testrun-permission-allowed",
        via: Via::Discord,
        action: "allow",
        resolved: "resolved: allowed",
        created: true,
        screen: "Allowed by PermissionRequest hook",
    },
    Row {
        file: "testrun-permission-denied",
        via: Via::Slack,
        action: "deny",
        resolved: "resolved: denied",
        created: false,
        screen: "Denied by PermissionRequest hook",
    },
];

struct Outcome {
    decided_card: String,
    other_card: String,
    created: bool,
    screen: String,
}

pub(super) fn sockets(space: &str) -> [PathBuf; 3] {
    ["missing", "discord", "slack"].map(|name| {
        std::env::temp_dir().join(format!("{space}-{}-{name}.sock", std::process::id()))
    })
}

pub(super) fn start_claude_with_hooks(
    space: &str,
    cwd: &Path,
    sockets: &[PathBuf; 3],
) -> Result<Fixture, String> {
    let home = std::env::var("HOME").map_err(|_| "HOME is unset".to_owned())?;
    let binary = activity_binary_path()?.display().to_string();
    let command = |args: &str| json!({"type": "command", "command": format!("{binary} {args}")});
    let hook = sockets
        .iter()
        .fold("hook --vendor claude".to_owned(), |hook, socket| {
            format!("{hook} --socket {}", socket.display())
        });
    let activity = |socket: &Path| {
        json!({
            "type": "command",
            "command": format!("{binary} activity --vendor claude --socket {}", socket.display()),
            "async": true,
        })
    };
    let settings = json!({"permissions": {"allow": [ALLOWED]}, "hooks": {
        "SessionStart": [{"hooks": [command("session --vendor claude")]}],
        "PermissionRequest": [{"hooks": [command(&hook)]}],
        "PreToolUse": [{"matcher": "", "hooks": [activity(&sockets[1]), activity(&sockets[2])]}],
    }});
    start_space(
        space,
        space,
        cwd,
        &json!([
            Path::new(&home).join(".local/bin/claude"),
            "--model",
            "haiku",
            "--setting-sources",
            "project",
            "--permission-mode",
            "manual",
            "--settings",
            settings.to_string(),
        ]),
    )
}

pub(super) async fn discord_cards(
    guild: &BlockedCaptureGuild,
    thread: Id<ChannelMarker>,
) -> Result<Vec<(String, String)>, String> {
    guild
        .client
        .channel_messages(thread)
        .await
        .map_err(|error| error.to_string())?
        .model()
        .await
        .map_err(|error| error.to_string())?
        .iter()
        .map(|message| {
            serde_json::to_string(message)
                .map(|json| (message.id.to_string(), json))
                .map_err(|error| error.to_string())
        })
        .collect()
}

pub(super) async fn slack_cards(
    slack: &Slack,
    channel: &SlackChannelId,
) -> Result<Vec<(String, String)>, String> {
    slack
        .history(channel)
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

fn open(json: &str) -> bool {
    json.contains(PENDING) && !json.contains("resolved: ") && !json.contains("expired: ")
}

fn pending(cards: &[(String, String)]) -> Option<(String, String)> {
    cards
        .iter()
        .find(|(_, json)| open(json))
        .and_then(|(id, json)| {
            let (_, rest) = json.split_once(PENDING)?;
            let token = rest.split('"').next()?;
            Some((id.clone(), token.to_owned()))
        })
}

fn card(cards: &[(String, String)], id: &str) -> String {
    cards
        .iter()
        .find(|(card, _)| card == id)
        .map(|(_, json)| json.clone())
        .unwrap_or_default()
}

async fn tap_slack(
    responder: &Arc<PermissionResponder<Slack>>,
    channel: &SlackChannelId,
    ts: &str,
    custom_id: String,
) -> Result<(), String> {
    let interaction = serde_json::from_value(json!({
        "team": {"id": "T0"},
        "user": {"id": responder.chat().owner_id()},
        "api_app_id": "A0",
        "container": {"type": "message", "message_ts": ts, "channel_id": channel},
        "trigger_id": "synthetic",
        "channel": {"id": channel},
        "actions": [{"type": "button", "action_id": custom_id}],
    }))
    .map_err(|error| error.to_string())?;
    Box::pin(handle_component(
        Arc::clone(responder),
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

fn screen(terminal: &str) -> Result<String, String> {
    hc(&["read", terminal])?
        .get("text")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("hc read returned no text for {terminal}"))
}

async fn decide(
    bridge: &mut Bridge,
    guild: &BlockedCaptureGuild,
    slack_chat: &Slack,
    fixture: &Fixture,
    cwd: &Path,
    row: &Row,
) -> Result<Outcome, String> {
    let thread = discord_thread(guild, fixture)
        .await?
        .ok_or("the Claude tab has no Discord thread")?
        .id;
    let channel = slack_channel(slack_chat, fixture)
        .await?
        .ok_or("the Claude tab has no Slack channel")?
        .id;
    let terminal = fixture.terminal.clone();
    let prompt = format!(
        "Use the Bash tool to run exactly this command and nothing else: touch {}",
        row.file
    );
    let sent = tokio::task::spawn_blocking(move || hc(&["send", &terminal, &prompt]));
    bridge
        .pump(
            &format!("a pending permission card for {} in both chats", row.file),
            || async {
                Ok(pending(&discord_cards(guild, thread).await?).is_some()
                    && pending(&slack_cards(slack_chat, &channel).await?).is_some())
            },
        )
        .await?;
    sent.await.map_err(|error| error.to_string())??;
    let (discord_id, discord_token) =
        pending(&discord_cards(guild, thread).await?).ok_or("the Discord card disappeared")?;
    let (slack_ts, slack_token) =
        pending(&slack_cards(slack_chat, &channel).await?).ok_or("the Slack card disappeared")?;
    match row.via {
        Via::Discord => {
            click(
                guild,
                &bridge.discord.connection.1,
                thread,
                format!("herdr:{}:{discord_token}", row.action),
                &[],
            )
            .await?;
        }
        Via::Slack => {
            tap_slack(
                &bridge.slack.connection.1,
                &channel,
                &slack_ts,
                format!("herdr:{}:{slack_token}", row.action),
            )
            .await?;
        }
    }
    bridge
        .pump(
            &format!(
                "both {} cards closed after the {:?} decision",
                row.file, row.via
            ),
            || async {
                let discord = card(&discord_cards(guild, thread).await?, &discord_id);
                let slack = card(&slack_cards(slack_chat, &channel).await?, &slack_ts);
                Ok(!open(&discord) && !open(&slack))
            },
        )
        .await?;
    wait_state(&fixture.terminal, "Claude settled", SETTLE, |status, _| {
        matches!(status, "idle" | "done")
    })
    .await?;
    let discord_card = card(&discord_cards(guild, thread).await?, &discord_id);
    let slack_card = card(&slack_cards(slack_chat, &channel).await?, &slack_ts);
    let (decided_card, other_card) = match row.via {
        Via::Discord => (discord_card, slack_card),
        Via::Slack => (slack_card, discord_card),
    };
    Ok(Outcome {
        decided_card,
        other_card,
        created: cwd.join(row.file).exists(),
        screen: screen(&fixture.terminal)?,
    })
}

async fn exercise(
    guild: &BlockedCaptureGuild,
    slack_chat: &Arc<Slack>,
    fixture: &Fixture,
    sockets: &[PathBuf; 3],
    cwd: &Path,
) -> Result<Vec<Outcome>, String> {
    let mut bridge = Bridge::start(guild, slack_chat).await?;
    let _brokers = bridge.listen(&sockets[1], &sockets[2]).await?;
    bridge
        .pump(
            "Discord thread and Slack channel for the Claude tab",
            || async {
                Ok(discord_thread(guild, fixture).await?.is_some()
                    && slack_channel(slack_chat, fixture).await?.is_some())
            },
        )
        .await?;
    let mut outcomes = Vec::new();
    for row in &ROWS {
        outcomes.push(decide(&mut bridge, guild, slack_chat, fixture, cwd, row).await?);
    }
    Ok(outcomes)
}

fn remove_files(cwd: &Path) {
    for row in &ROWS {
        let _ = std::fs::remove_file(cwd.join(row.file));
    }
}

#[tokio::test]
#[serial]
async fn hc_claude_permission_prompt_is_decided_from_either_chat() -> Result<(), String> {
    let (guild, slack_chat) = chats_without_leftovers().await?;
    let cwd = claude_cwd()?;
    remove_files(&cwd);
    let sockets = sockets(PERMISSION_SPACE);
    let fixture = start_claude_with_hooks(PERMISSION_SPACE, &cwd, &sockets)?;
    let result = exercise(&guild, &slack_chat, &fixture, &sockets, &cwd).await;
    remove_files(&cwd);
    let outcomes = match result {
        Ok(outcomes) => {
            clean_up(&guild, &slack_chat, &fixture, Ok(())).await?;
            outcomes
        }
        Err(error) => return clean_up(&guild, &slack_chat, &fixture, Err(error)).await,
    };
    for (row, outcome) in ROWS.iter().zip(&outcomes) {
        assert!(
            outcome.decided_card.contains(row.resolved),
            "{:?} {} card: {}",
            row.via,
            row.action,
            outcome.decided_card
        );
        assert!(
            outcome.other_card.contains(EXPIRED),
            "card in the other chat after the {:?} {}: {}",
            row.via,
            row.action,
            outcome.other_card
        );
        assert_eq!(
            outcome.created, row.created,
            "{} exists after the {:?} {}",
            row.file, row.via, row.action
        );
        assert!(
            outcome.screen.contains(row.screen),
            "Claude screen after the {:?} {}: {}",
            row.via,
            row.action,
            outcome.screen
        );
    }
    Ok(())
}
