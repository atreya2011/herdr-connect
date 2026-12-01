use std::io::Write;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use herdr_connect_rs::Hc;
use herdr_connect_rs::{
    ActivityFrame, Discord, PermissionResponder, Slack, SlackRoute, handle_owner_message, hc_call,
    list_agents, stop_agent, submit_owner_prompt,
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
use super::{
    BlockedCaptureGuild, QUESTION_FORCE_PROMPT, card_message_ids, claude_testrun_dir,
    click_component, synthetic_component_interaction, thread_messages, transcript_question_answer,
};

const INPUT_TAB: &str = "testrun-hc-input";
const ACCEPTED_REPLY: &str = "accepted: prompt submitted; Herdr state may be unconfirmed";
const STORY_PROMPT: &str = "Use no tools. End your reply with a line that contains only the word alpha, after a 400-word story about a lighthouse keeper.";
const BETA_PROMPT: &str = "Reply with exactly the single word beta and nothing else.";
const ESSAY_PROMPT: &str = "Write a 3000-word essay about rivers. Use no tools.";
const LONG_SENTENCE: &str = "Reply with exactly the word acknowledged and nothing else. ";
const LONG_SENTENCE_REPEATS: usize = 60;
const DRAFT_HOLD: Duration = Duration::from_secs(60);
const LOCAL_COMMAND: &str = "/cost";
const ONE_SEND_BOUND: Duration = Duration::from_secs(10);
const DETACH_KEY: &[u8] = b"\x1c";

fn home() -> Result<PathBuf, String> {
    std::env::var("HOME")
        .map(PathBuf::from)
        .map_err(|_| "HOME is unset".to_owned())
}

pub(super) fn claude_cwd() -> Result<PathBuf, String> {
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

pub(super) async fn wait_state(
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
            .any(|frame| frame.prompt && frame.terminal_id.as_str() == fixture.terminal),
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
    tokio::task::spawn_blocking(move || stop_agent(&Hc, &terminal))
        .await
        .map_err(|error| error.to_string())??;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        terminal_state(&fixture.terminal)?,
        ("idle".to_owned(), idle_turn),
        "Stop on an idle terminal presses nothing"
    );

    let terminal = fixture.terminal.clone();
    tokio::task::spawn_blocking(move || submit_owner_prompt(&Hc, &terminal, ESSAY_PROMPT))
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
    tokio::task::spawn_blocking(move || stop_agent(&Hc, &terminal))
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
        submit_owner_prompt(&Hc, &terminal, &LONG_SENTENCE.repeat(LONG_SENTENCE_REPEATS))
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

async fn exercise_local_command(
    guild: &BlockedCaptureGuild,
    slack: &Arc<Slack>,
    fixture: &Fixture,
) -> Result<(), String> {
    let mut bridge = Bridge::start(guild, slack).await?;
    let (thread, _) = mirrored_routes(&mut bridge, guild, slack, fixture).await?;
    let (_, turn) = wait_state(
        &fixture.terminal,
        "Claude idle before the local command",
        Duration::from_secs(60),
        |status, _| status == "idle",
    )
    .await?;
    let responder = Arc::clone(&bridge.discord.connection.1);
    let posted = Instant::now();
    discord_owner_post(guild, &responder, thread, LOCAL_COMMAND).await?;
    let elapsed = posted.elapsed();
    let after = terminal_state(&fixture.terminal)?;
    println!("observed: {LOCAL_COMMAND} handled in {elapsed:?}, terminal {after:?}");
    if after != ("idle".to_owned(), turn) {
        return Err(format!("the local command started a turn: {after:?}"));
    }
    if elapsed >= ONE_SEND_BOUND {
        return Err(format!(
            "the bridge ran the stall ladder on the local command: {elapsed:?}"
        ));
    }
    if !discord_texts(guild, thread)
        .await?
        .iter()
        .any(|text| text == ACCEPTED_REPLY)
    {
        return Err("the local command was not acknowledged in its thread".to_owned());
    }
    Ok(())
}

#[tokio::test]
#[serial]
async fn owner_local_slash_command_that_starts_no_turn_is_sent_once() -> Result<(), String> {
    let (guild, slack) = chats_without_leftovers().await?;
    let fixture = start_claude(INPUT_SPACE, INPUT_TAB, &claude_cwd()?)?;
    let result = Box::pin(exercise_local_command(&guild, &slack, &fixture)).await;
    clean_up(&guild, &slack, &fixture, result).await
}

fn attach_client(terminal: &str) -> Result<Child, String> {
    Command::new("script")
        .args(["-qfc", &format!("hc attach {terminal}"), "/dev/null"])
        .env("TERM", "xterm-256color")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|error| format!("script hc attach {terminal}: {error}"))
}

fn type_into(client: &mut Child, keys: &[u8]) -> Result<(), String> {
    client
        .stdin
        .as_mut()
        .ok_or("the attach client has no stdin")?
        .write_all(keys)
        .map_err(|error| format!("type into the attach client: {error}"))
}

fn detach(mut client: Child) -> Result<(), String> {
    let detached = type_into(&mut client, DETACH_KEY);
    let killed = client
        .kill()
        .map_err(|error| format!("kill the attach client: {error}"));
    let waited = client
        .wait()
        .map(drop)
        .map_err(|error| format!("wait for the attach client: {error}"));
    detached.and(killed).and(waited)
}

async fn exercise_draft_hold(fixture: &Fixture, client: &mut Child) -> Result<(), String> {
    let (_, turn) = wait_state(
        &fixture.terminal,
        "Claude idle before the draft",
        Duration::from_secs(60),
        |status, _| status == "idle",
    )
    .await?;
    tokio::time::sleep(Duration::from_secs(3)).await;
    type_into(client, b"draft")?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let terminal = fixture.terminal.clone();
    let started = Instant::now();
    let send =
        tokio::task::spawn_blocking(move || submit_owner_prompt(&Hc, &terminal, BETA_PROMPT));
    tokio::time::sleep(Duration::from_secs(2)).await;
    type_into(client, b" ")?;
    send.await.map_err(|error| error.to_string())??;
    let held = started.elapsed();
    println!("observed: the send behind the draft returned after {held:?}");
    if held <= DRAFT_HOLD {
        return Err(format!(
            "hc returned the send behind the draft after {held:?}, within the draft hold"
        ));
    }
    wait_state(
        &fixture.terminal,
        "the prompt behind the draft started a turn",
        Duration::from_secs(20),
        |status, now| status == "working" || now > turn,
    )
    .await
    .map(drop)
}

#[tokio::test]
#[serial]
async fn owner_prompt_behind_a_terminal_draft_outlasts_the_draft_hold_and_starts_its_turn()
-> Result<(), String> {
    assert_eq!(
        leftover_spaces()?,
        0,
        "named zero-leftover check: testrun-hc spaces before the run"
    );
    let fixture = start_claude(INPUT_SPACE, INPUT_TAB, &claude_cwd()?)?;
    let result = match attach_client(&fixture.terminal) {
        Ok(mut client) => {
            let result = exercise_draft_hold(&fixture, &mut client).await;
            let detached = detach(client);
            result.and(detached)
        }
        Err(error) => Err(error),
    };
    hc_only_clean_up(&fixture, result).await
}

enum QuestionAction {
    Button(usize),
    Select(&'static [&'static str]),
    Text(&'static str),
    TwoQuestions(&'static QuestionAction),
    TerminalThenButton,
}

struct QuestionOutcome {
    card: Option<String>,
    answered: Vec<Option<String>>,
    messages: Vec<String>,
}

pub(super) async fn click(
    guild: &BlockedCaptureGuild,
    responder: &Arc<PermissionResponder<Discord>>,
    thread: Id<ChannelMarker>,
    custom_id: String,
    values: &[&str],
) -> Result<(), String> {
    let channel = guild
        .client
        .channel(thread)
        .await
        .map_err(|error| error.to_string())?
        .model()
        .await
        .map_err(|error| error.to_string())?;
    let interaction =
        synthetic_component_interaction(guild.id, &guild.owner_id, &channel, &custom_id, values)?;
    click_component(responder, interaction).await
}

async fn answer(
    guild: &BlockedCaptureGuild,
    responder: &Arc<PermissionResponder<Discord>>,
    thread: Id<ChannelMarker>,
    token: &str,
    action: &QuestionAction,
    terminal: &str,
) -> Result<(), String> {
    match action {
        QuestionAction::Button(index) => {
            click(
                guild,
                responder,
                thread,
                format!("herdrask:{token}:{index}"),
                &[],
            )
            .await
        }
        QuestionAction::Select(values) => {
            click(
                guild,
                responder,
                thread,
                format!("herdrask-multi:{token}"),
                values,
            )
            .await
        }
        QuestionAction::Text(text) => discord_owner_post(guild, responder, thread, text).await,
        QuestionAction::TwoQuestions(second) => {
            let card_before = card_message_ids(guild, thread).await?;
            click(guild, responder, thread, format!("herdrask:{token}:1"), &[]).await?;
            let second_token = responder
                .pending_question_token(&thread)
                .filter(|next| next != token)
                .ok_or("the card never moved to the second question")?;
            if card_message_ids(guild, thread).await? != card_before {
                return Err("the second question was not edited into the same card".to_owned());
            }
            Box::pin(answer(
                guild,
                responder,
                thread,
                &second_token,
                second,
                terminal,
            ))
            .await
        }
        QuestionAction::TerminalThenButton => {
            hc_call(
                "terminal.keys",
                &json!({"terminal": terminal, "keys": ["1"]}),
            )?;
            wait_state(
                terminal,
                "the question answered in the terminal",
                Duration::from_secs(30),
                |status, _| status != "blocked",
            )
            .await?;
            click(guild, responder, thread, format!("herdrask:{token}:1"), &[]).await
        }
    }
}

async fn exercise_question(
    guild: &BlockedCaptureGuild,
    slack: &Arc<Slack>,
    fixture: &Fixture,
    prompt: &str,
    questions: &[&str],
    action: &QuestionAction,
) -> Result<QuestionOutcome, String> {
    let mut bridge = Bridge::start(guild, slack).await?;
    let (thread, _) = mirrored_routes(&mut bridge, guild, slack, fixture).await?;
    wait_state(
        &fixture.terminal,
        "Claude idle before the question prompt",
        Duration::from_secs(60),
        |status, _| status == "idle",
    )
    .await?;
    let terminal = fixture.terminal.clone();
    let prompt = prompt.to_owned();
    tokio::task::spawn_blocking(move || submit_owner_prompt(&Hc, &terminal, &prompt))
        .await
        .map_err(|error| error.to_string())??;
    let responder = Arc::clone(&bridge.discord.connection.1);
    let carded = bridge
        .pump("the question card in the Discord thread", || async {
            Ok(responder.pending_question_token(&thread).is_some())
        })
        .await;
    if let Err(error) = carded {
        return Err(format!(
            "{error}; terminal {:?} {:?}; Discord {:?}",
            terminal_state(&fixture.terminal)?,
            hc_call("terminal.get", &json!({"terminal": fixture.terminal}))?.get("status"),
            discord_texts(guild, thread).await?
        ));
    }
    let token = responder
        .pending_question_token(&thread)
        .ok_or("the question card token vanished")?;
    assert_eq!(terminal_state(&fixture.terminal)?.0, "blocked");
    answer(guild, &responder, thread, &token, action, &fixture.terminal).await?;
    bridge
        .pump("the question card resolved after the answer", || async {
            Ok(discord_texts(guild, thread)
                .await?
                .iter()
                .any(|text| text.starts_with("resolved:"))
                && matches!(
                    terminal_state(&fixture.terminal)?.0.as_str(),
                    "idle" | "done"
                ))
        })
        .await?;
    let snapshot = list_agents()?
        .into_iter()
        .find(|agent| agent.terminal_id == fixture.terminal)
        .ok_or("the answered terminal has no agent")?;
    let home = home()?;
    let answered = questions
        .iter()
        .map(|question| transcript_question_answer(&home, &snapshot, question))
        .collect::<Result<_, _>>()?;
    let messages = discord_texts(guild, thread).await?;
    Ok(QuestionOutcome {
        card: messages
            .iter()
            .find(|text| text.starts_with("resolved:"))
            .cloned(),
        answered,
        messages,
    })
}

async fn run_question(
    prompt: &str,
    questions: &[&str],
    action: QuestionAction,
) -> Result<QuestionOutcome, String> {
    let (guild, slack) = chats_without_leftovers().await?;
    let fixture = start_claude(INPUT_SPACE, INPUT_TAB, &claude_cwd()?)?;
    let outcome = Box::pin(exercise_question(
        &guild, &slack, &fixture, prompt, questions, &action,
    ))
    .await;
    let (result, outcome) = match outcome {
        Ok(outcome) => (Ok(()), Some(outcome)),
        Err(error) => (Err(error), None),
    };
    clean_up(&guild, &slack, &fixture, result).await?;
    outcome.ok_or_else(|| "the question exercise returned no outcome".to_owned())
}

#[tokio::test]
#[serial]
async fn hc_question_card_tap_types_the_option_into_the_open_dialog() -> Result<(), String> {
    let outcome = run_question(
        super::WRAPPED_QUESTION_FORCE_PROMPT,
        &[super::WRAPPED_QUESTION],
        QuestionAction::Button(1),
    )
    .await?;
    assert_eq!(outcome.answered, [Some("Do not run".to_owned())]);
    assert_eq!(
        outcome.card.as_deref(),
        Some("resolved: agent terminal left blocked")
    );
    Ok(())
}

#[tokio::test]
#[serial]
async fn hc_question_card_answered_in_the_terminal_is_retired_without_typing() -> Result<(), String>
{
    let outcome = run_question(
        QUESTION_FORCE_PROMPT,
        &["Which color?"],
        QuestionAction::TerminalThenButton,
    )
    .await?;
    assert_eq!(outcome.answered, [Some("Red".to_owned())]);
    assert_eq!(
        outcome.card.as_deref(),
        Some("resolved: answered in the terminal")
    );
    Ok(())
}

#[tokio::test]
#[serial]
async fn hc_multi_select_question_card_submits_every_picked_option() -> Result<(), String> {
    let outcome = run_question(
        super::MULTI_QUESTION_FORCE_PROMPT,
        &["Which toppings?"],
        QuestionAction::Select(&["0", "2"]),
    )
    .await?;
    assert_eq!(outcome.answered, [Some("Cheese, Mushrooms".to_owned())]);
    assert_eq!(
        outcome.card.as_deref(),
        Some("resolved: agent terminal left blocked")
    );
    Ok(())
}

#[tokio::test]
#[serial]
async fn hc_question_card_free_text_reply_is_typed_into_the_dialog() -> Result<(), String> {
    let outcome = run_question(
        QUESTION_FORCE_PROMPT,
        &["Which color?"],
        QuestionAction::Text("purple"),
    )
    .await?;
    assert!(
        outcome.answered[0]
            .as_deref()
            .is_some_and(|answer| answer.contains("purple")),
        "transcript answer was {:?}",
        outcome.answered
    );
    assert!(
        outcome
            .messages
            .iter()
            .any(|content| content == "accepted: answer typed into the dialog"),
        "thread has {:?}",
        outcome.messages
    );
    assert_eq!(
        outcome.card.as_deref(),
        Some("resolved: agent terminal left blocked")
    );
    Ok(())
}

#[tokio::test]
#[serial]
async fn hc_two_single_select_question_call_is_answered_from_discord_and_submitted()
-> Result<(), String> {
    let outcome = run_question(
        super::TWO_SINGLE_QUESTION_FORCE_PROMPT,
        &["Which color?", "Which size?"],
        QuestionAction::TwoQuestions(&QuestionAction::Button(1)),
    )
    .await?;
    assert_eq!(
        outcome.answered,
        [Some("Blue".to_owned()), Some("Large".to_owned())]
    );
    assert_eq!(
        outcome.card.as_deref(),
        Some("resolved: agent terminal left blocked")
    );
    Ok(())
}

#[tokio::test]
#[serial]
async fn hc_two_question_call_is_answered_from_discord_on_one_card() -> Result<(), String> {
    let outcome = run_question(
        super::TWO_QUESTION_FORCE_PROMPT,
        &["Which color?", "Which toppings?"],
        QuestionAction::TwoQuestions(&QuestionAction::Select(&["0", "2"])),
    )
    .await?;
    assert_eq!(
        outcome.answered,
        [
            Some("Blue".to_owned()),
            Some("Cheese, Mushrooms".to_owned())
        ]
    );
    assert_eq!(
        outcome.card.as_deref(),
        Some("resolved: agent terminal left blocked")
    );
    Ok(())
}
