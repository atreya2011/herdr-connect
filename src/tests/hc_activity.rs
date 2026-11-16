use std::path::PathBuf;
use std::sync::Arc;

use herdr_connect_rs::Slack;
use serial_test::serial;

use super::BlockedCaptureGuild;
use super::hc_bridge::{
    ACTIVITY_SPACE, Bridge, Fixture, chats_without_leftovers, clean_up, discord_thread, hc,
    slack_channel,
};
use super::hc_input::claude_cwd;
use super::hc_permission::{discord_cards, slack_cards, sockets, start_claude_with_hooks};

const PROMPT: &str = "Use the Bash tool to run exactly this command and nothing else: sleep 15";
const TOOL_CALL: &str = "Bash: sleep 15";

struct Row {
    chat: &'static str,
    activity: &'static str,
}

const ROWS: [Row; 2] = [
    Row {
        chat: "Discord",
        activity: "⚙️ 1 · Bash: sleep 15",
    },
    Row {
        chat: "Slack",
        activity: ":gear: 1 · Bash: sleep 15",
    },
];

fn texts(cards: Vec<(String, String)>) -> Vec<String> {
    cards.into_iter().map(|(_, json)| json).collect()
}

async fn exercise(
    guild: &BlockedCaptureGuild,
    slack_chat: &Arc<Slack>,
    fixture: &Fixture,
    sockets: &[PathBuf; 3],
) -> Result<[Vec<String>; 2], String> {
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
    let thread = discord_thread(guild, fixture)
        .await?
        .ok_or("the Claude tab has no Discord thread")?
        .id;
    let channel = slack_channel(slack_chat, fixture)
        .await?
        .ok_or("the Claude tab has no Slack channel")?
        .id;
    let terminal = fixture.terminal.clone();
    let sent = tokio::task::spawn_blocking(move || hc(&["send", &terminal, PROMPT]));
    let shown = bridge
        .pump("an activity message in both chats", || async {
            let shows = |cards: Vec<(String, String)>| {
                cards.iter().any(|(_, json)| json.contains(TOOL_CALL))
            };
            Ok(shows(discord_cards(guild, thread).await?)
                && shows(slack_cards(slack_chat, &channel).await?))
        })
        .await;
    sent.await.map_err(|error| error.to_string())??;
    shown?;
    Ok([
        texts(discord_cards(guild, thread).await?),
        texts(slack_cards(slack_chat, &channel).await?),
    ])
}

#[tokio::test]
#[serial]
async fn hc_claude_tool_call_appears_as_activity_in_both_chats() -> Result<(), String> {
    let (guild, slack_chat) = chats_without_leftovers().await?;
    let cwd = claude_cwd()?;
    let sockets = sockets(ACTIVITY_SPACE);
    let fixture = start_claude_with_hooks(ACTIVITY_SPACE, &cwd, &sockets)?;
    let result = exercise(&guild, &slack_chat, &fixture, &sockets).await;
    let messages = match result {
        Ok(messages) => {
            clean_up(&guild, &slack_chat, &fixture, Ok(())).await?;
            messages
        }
        Err(error) => return clean_up(&guild, &slack_chat, &fixture, Err(error)).await,
    };
    for (row, messages) in ROWS.iter().zip(&messages) {
        assert!(
            messages
                .iter()
                .any(|message| message.contains(row.activity)),
            "{} activity {:?} in {messages:?}",
            row.chat,
            row.activity
        );
    }
    Ok(())
}
