use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use herdr_connect_rs::{
    ActivityFrame, Discord, PermissionResponder, Slack, SlackRoute, handle_owner_message, hc_call,
    stop_agent, submit_owner_prompt,
};
use serde_json::{Value, json};
use serial_test::serial;
use slack_morphism::prelude::*;
use tokio::sync::mpsc::unbounded_channel;
use twilight_model::id::Id;
use twilight_model::id::marker::{ChannelMarker, UserMarker};

use super::hc_bridge::{
    Bridge, Fixture, INPUT_SPACE, chats_without_leftovers, clean_up, close_fixture, discord_thread,
    leftover_spaces, leftover_terminal, slack_channel, start_claude,
};
use super::{BlockedCaptureGuild, claude_testrun_dir, thread_messages};

const INPUT_TAB: &str = "testrun-hc-input";
const ACCEPTED_REPLY: &str = "accepted: prompt submitted; Herdr state may be unconfirmed";
const STORY_PROMPT: &str = "Use no tools. End your reply with a line that contains only the word alpha, after a 400-word story about a lighthouse keeper.";
const BETA_PROMPT: &str = "Reply with exactly the single word beta and nothing else.";
const ESSAY_PROMPT: &str = "Write a 3000-word essay about rivers. Use no tools.";
const LONG_SENTENCE: &str = "Reply with exactly the word acknowledged and nothing else. ";
const LONG_SENTENCE_REPEATS: usize = 60;

fn home() -> Result<PathBuf, String> {
    std::env::var("HOME")
        .map(PathBuf::from)
        .map_err(|_| "HOME is unset".to_owned())
}

fn claude_cwd() -> Result<PathBuf, String> {
    let cwd = claude_testrun_dir(&home()?);
    std::fs::create_dir_all(&cwd).map_err(|error| error.to_string())?;
    Ok(cwd)
}

fn terminal_state(terminal: &str) -> Result<(String, u64), String> {
    let got = hc_call("terminal.get", &json!({"terminal": terminal}))?;
    Ok((
        got.pointer("/status/state")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        got.get("turn").and_then(Value::as_u64).unwrap_or_default(),
    ))
}

async fn wait_state(
    terminal: &str,
    goal: &str,
    bound: Duration,
    reached: impl Fn(&str, u64) -> bool,
) -> Result<(String, u64), String> {
    let deadline = Instant::now() + bound;
    loop {
        let (status, turn) = terminal_state(terminal)?;
        if reached(&status, turn) {
            println!("observed: {goal} (status {status}, turn {turn})");
            return Ok((status, turn));
        }
        if Instant::now() > deadline {
            return Err(format!(
                "timed out waiting for {goal}: status {status}, turn {turn}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn hc_only_clean_up(fixture: &Fixture, result: Result<(), String>) -> Result<(), String> {
    let closed = close_fixture(fixture).await;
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
    Ok(())
}

fn last_words(texts: &[String]) -> Vec<&str> {
    texts
        .iter()
        .filter_map(|text| text.split_whitespace().last())
        .map(|word| word.trim_matches(|c: char| !c.is_alphanumeric()))
        .collect()
}

fn ends_with_word(texts: &[String], word: &str) -> bool {
    last_words(texts)
        .iter()
        .any(|last| last.eq_ignore_ascii_case(word))
}

async fn discord_texts(
    guild: &BlockedCaptureGuild,
    thread: Id<ChannelMarker>,
) -> Result<Vec<String>, String> {
    Ok(thread_messages(guild, thread)
        .await?
        .into_iter()
        .map(|(content, _, _)| content)
        .collect())
}

async fn slack_texts(slack: &Slack, channel: &SlackChannelId) -> Result<Vec<String>, String> {
    Ok(slack
        .history(channel)
        .await
        .map_err(String::from)?
        .into_iter()
        .filter_map(|message| message.content.text)
        .collect())
}

async fn mirrored_in_both(
    guild: &BlockedCaptureGuild,
    thread: Id<ChannelMarker>,
    slack: &Slack,
    channel: &SlackChannelId,
    word: &str,
) -> Result<bool, String> {
    Ok(ends_with_word(&discord_texts(guild, thread).await?, word)
        && ends_with_word(&slack_texts(slack, channel).await?, word))
}

async fn discord_owner_post(
    guild: &BlockedCaptureGuild,
    responder: &Arc<PermissionResponder<Discord>>,
    thread: Id<ChannelMarker>,
    text: &str,
) -> Result<(), String> {
    let mut message = guild
        .client
        .create_message(thread)
        .content(text)
        .await
        .map_err(|error| error.to_string())?
        .model()
        .await
        .map_err(|error| error.to_string())?;
    message.author.id = Id::<UserMarker>::new(
        guild
            .owner_id
            .parse::<u64>()
            .map_err(|error| error.to_string())?,
    );
    message.author.bot = false;
    message.guild_id = Some(guild.id);
    let (activity, _frames) = unbounded_channel();
    handle_owner_message(responder, message, &activity).await
}

async fn slack_owner_post(
    slack: &Slack,
    responder: &PermissionResponder<Slack>,
    channel: &SlackChannelId,
    text: &str,
) -> Result<Vec<ActivityFrame>, String> {
    let ts = slack
        .send(
            &SlackRoute {
                channel: channel.clone(),
            },
            text,
        )
        .await
        .map_err(String::from)?;
    let owner = std::env::var("SLACK_TEST_OWNER_ID")
        .map_err(|_| "SLACK_TEST_OWNER_ID is unset".to_owned())?;
    let posted: SlackMessageEvent = serde_json::from_value(json!({
        "ts": ts,
        "channel": channel,
        "user": owner,
        "text": text,
    }))
    .map_err(|error| error.to_string())?;
    let (activity, mut frames) = unbounded_channel();
    handle_owner_message(responder, posted, &activity).await?;
    let mut sent = Vec::new();
    while let Ok(frame) = frames.try_recv() {
        sent.push(frame);
    }
    Ok(sent)
}

async fn mirrored_routes(
    bridge: &mut Bridge,
    guild: &BlockedCaptureGuild,
    slack: &Slack,
    fixture: &Fixture,
) -> Result<(Id<ChannelMarker>, SlackChannelId), String> {
    bridge
        .pump(
            "Discord thread and Slack channel for the hc input tab",
            || async {
                Ok(discord_thread(guild, fixture).await?.is_some()
                    && slack_channel(slack, fixture).await?.is_some())
            },
        )
        .await?;
    let thread = discord_thread(guild, fixture)
        .await?
        .ok_or("the Discord thread vanished")?
        .id;
    let channel = slack_channel(slack, fixture)
        .await?
        .ok_or("the Slack channel vanished")?
        .id;
    Ok((thread, channel))
}

async fn exercise_owner_prompts(
    guild: &BlockedCaptureGuild,
    slack: &Arc<Slack>,
    fixture: &Fixture,
) -> Result<(), String> {
    let mut bridge = Bridge::start(guild, slack).await?;
    let (thread, channel) = mirrored_routes(&mut bridge, guild, slack, fixture).await?;
    wait_state(
        &fixture.terminal,
        "Claude idle before the first owner prompt",
        Duration::from_secs(60),
        |status, _| status == "idle",
    )
    .await?;

    let discord_responder = Arc::clone(&bridge.discord.connection.1);
    discord_owner_post(guild, &discord_responder, thread, STORY_PROMPT).await?;
    let (status, _) = terminal_state(&fixture.terminal)?;
    println!("observed: status {status} when the Slack prompt is posted");
    assert_eq!(
        status, "working",
        "the Discord prompt is still running when the Slack prompt is queued"
    );
    let slack_responder = Arc::clone(&bridge.slack.connection.1);
    let frames = slack_owner_post(slack, &slack_responder, &channel, BETA_PROMPT).await?;
    assert!(
        frames
            .iter()
            .any(|frame| frame.prompt && frame.pane_id == fixture.terminal),
        "the Slack owner prompt sent a prompt activity frame: {frames:?}"
    );
    assert!(
        discord_texts(guild, thread)
            .await?
            .iter()
            .any(|text| text == ACCEPTED_REPLY),
        "the Discord owner prompt was acknowledged in its thread"
    );

    let mirrored = bridge
        .pump(
            "the Discord prompt reply alpha and the queued Slack prompt reply beta in both chats",
            || async {
                Ok(
                    mirrored_in_both(guild, thread, slack, &channel, "alpha").await?
                        && mirrored_in_both(guild, thread, slack, &channel, "beta").await?,
                )
            },
        )
        .await;
    match mirrored {
        Ok(()) => Ok(()),
        Err(error) => Err(format!(
            "{error}; terminal {:?}; Discord {:?}; Slack {:?}",
            terminal_state(&fixture.terminal)?,
            last_words(&discord_texts(guild, thread).await?),
            last_words(&slack_texts(slack, &channel).await?)
        )),
    }
}

#[tokio::test]
#[serial]
async fn owner_prompts_from_discord_and_slack_reach_the_hc_terminal_and_a_mid_turn_one_is_queued()
-> Result<(), String> {
    let (guild, slack) = chats_without_leftovers().await?;
    let fixture = start_claude(INPUT_SPACE, INPUT_TAB, &claude_cwd()?)?;
    let result = Box::pin(exercise_owner_prompts(&guild, &slack, &fixture)).await;
    clean_up(&guild, &slack, &fixture, result).await
}

async fn exercise_stop(fixture: &Fixture) -> Result<(), String> {
    let (_, idle_turn) = wait_state(
        &fixture.terminal,
        "Claude idle before the stop",
        Duration::from_secs(60),
        |status, _| status == "idle",
    )
    .await?;
    let terminal = fixture.terminal.clone();
    tokio::task::spawn_blocking(move || stop_agent(&terminal))
        .await
        .map_err(|error| error.to_string())??;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        terminal_state(&fixture.terminal)?,
        ("idle".to_owned(), idle_turn),
        "Stop on an idle terminal presses nothing"
    );

    let terminal = fixture.terminal.clone();
    tokio::task::spawn_blocking(move || submit_owner_prompt(&terminal, ESSAY_PROMPT))
        .await
        .map_err(|error| error.to_string())??;
    let (_, working_turn) = wait_state(
        &fixture.terminal,
        "Claude working on the essay",
        Duration::from_secs(30),
        |status, _| status == "working",
    )
    .await?;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let terminal = fixture.terminal.clone();
    let stopped = Instant::now();
    tokio::task::spawn_blocking(move || stop_agent(&terminal))
        .await
        .map_err(|error| error.to_string())??;
    wait_state(
        &fixture.terminal,
        "Claude left working after the stop",
        Duration::from_secs(10),
        |status, turn| status != "working" && turn > working_turn,
    )
    .await?;
    println!("observed: stop took {:?}", stopped.elapsed());
    Ok(())
}

#[tokio::test]
#[serial]
async fn stop_interrupts_a_working_hc_terminal_and_leaves_an_idle_one_alone() -> Result<(), String>
{
    assert_eq!(
        leftover_spaces()?,
        0,
        "named zero-leftover check: testrun-hc spaces before the run"
    );
    let fixture = start_claude(INPUT_SPACE, INPUT_TAB, &claude_cwd()?)?;
    let result = exercise_stop(&fixture).await;
    hc_only_clean_up(&fixture, result).await
}

async fn exercise_long_prompt(fixture: &Fixture) -> Result<(), String> {
    let (_, turn) = wait_state(
        &fixture.terminal,
        "Claude idle before the long prompt",
        Duration::from_secs(60),
        |status, _| status == "idle",
    )
    .await?;
    let terminal = fixture.terminal.clone();
    tokio::task::spawn_blocking(move || {
        submit_owner_prompt(&terminal, &LONG_SENTENCE.repeat(LONG_SENTENCE_REPEATS))
    })
    .await
    .map_err(|error| error.to_string())??;
    wait_state(
        &fixture.terminal,
        "the long prompt started a turn",
        Duration::from_secs(20),
        |status, now| status == "working" || now > turn,
    )
    .await
    .map(drop)
}

#[tokio::test]
#[serial]
async fn long_owner_prompt_to_an_idle_hc_terminal_starts_its_turn() -> Result<(), String> {
    assert_eq!(
        leftover_spaces()?,
        0,
        "named zero-leftover check: testrun-hc spaces before the run"
    );
    let fixture = start_claude(INPUT_SPACE, INPUT_TAB, &claude_cwd()?)?;
    let result = exercise_long_prompt(&fixture).await;
    hc_only_clean_up(&fixture, result).await
}
