use std::collections::HashSet;
use std::future::Future;
use std::hash::BuildHasher;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::mpsc::UnboundedSender;

use crate::activity::{ACTIVITY_KIND, ActivityFrame};
use crate::broker::{PermissionResponder, QuestionOutcome};
use crate::herdr::{STATUS_BLOCKED, STATUS_DONE, STATUS_IDLE, STATUS_WORKING, Sent};
use crate::host::{Host, agents};
use crate::question::Answer;
use crate::{AgentSnapshot, Chat, OwnerMessage};

const PROMPT_ACCEPTED_REPLY: &str = "accepted: prompt submitted; Herdr state may be unconfirmed";
const TYPING_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(8);
const STALL_RECOVERY_POLL_BOUND: Duration = Duration::from_secs(5);
const STALL_RECOVERY_POLL_INTERVAL: Duration = Duration::from_millis(250);

type OwnerPromptSuppression = (String, String);

static OWNER_PROMPT_SUPPRESSIONS: LazyLock<Mutex<Vec<OwnerPromptSuppression>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

pub async fn handle_owner_message<C: Chat>(
    responder: &PermissionResponder<C>,
    posted: C::Posted,
    activity: &UnboundedSender<ActivityFrame>,
) -> Result<(), String> {
    let chat = responder.chat();
    let Some(OwnerMessage {
        route,
        message,
        content,
        tab_id,
        space_id,
    }) = chat.owner_message(posted).await?
    else {
        return Ok(());
    };
    if !has_prompt_content(&content) {
        chat.reply(&route, &message, "refused: prompt content is empty")
            .await?;
        return Ok(());
    }
    let host = chat.host().clone();
    let agents = match tokio::task::spawn_blocking(move || agents(&host)).await {
        Ok(Ok(agents)) => agents,
        Ok(Err(error)) => {
            let response = terminal_list_failure_reply(&error);
            chat.reply(&route, &message, &response).await?;
            return Err(format!("terminal.list failed: {error}"));
        }
        Err(error) => {
            let error = format!("hc terminal.list task failed: {error}");
            let response = terminal_list_failure_reply(&error);
            chat.reply(&route, &message, &response).await?;
            return Err(error);
        }
    };
    let agent = match matching_agent(&tab_id, &space_id, &agents) {
        Ok(agent) => agent,
        Err(reason) => {
            chat.reply(&route, &message, &reason).await?;
            return Ok(());
        }
    };
    if let Some(response) = answer_pending_question(responder, &route, &content).await {
        if response.starts_with("accepted:") {
            accepted_status(chat.as_ref(), &route, &message).await;
        }
        chat.reply(&route, &message, &response).await?;
        return Ok(());
    }
    let pane_id = match resolve_prompt_pane(agent) {
        Ok(target) => target,
        Err(reason) => {
            chat.reply(&route, &message, &reason).await?;
            return Ok(());
        }
    };
    tokio::spawn(keep_typing_while_working(
        Arc::clone(chat),
        route.clone(),
        pane_id.clone(),
    ));
    let (host, prompt_pane) = (chat.host().clone(), pane_id.clone());
    let result =
        tokio::task::spawn_blocking(move || submit_owner_prompt(&host, &prompt_pane, &content))
            .await
            .map_err(|error| format!("terminal.send task failed: {error}"))?;
    match result {
        Ok(()) if C::PROMPT_ACTIVITY => {
            accepted_status(chat.as_ref(), &route, &message).await;
            activity
                .send(ActivityFrame {
                    kind: ACTIVITY_KIND.to_owned(),
                    vendor: agent.agent.clone().unwrap_or_default(),
                    terminal_id: agent.terminal_id.clone(),
                    session_id: agent
                        .session
                        .as_ref()
                        .map(|session| session.value.clone())
                        .unwrap_or_default(),
                    tool: String::new(),
                    summary: String::new(),
                    turn_end: false,
                    prompt: true,
                })
                .map_err(|_| "prompt activity queue closed".to_owned())
        }
        Ok(()) => {
            accepted_status(chat.as_ref(), &route, &message).await;
            Ok(chat.reply(&route, &message, PROMPT_ACCEPTED_REPLY).await?)
        }
        Err(error) => {
            let response = format!("refused: prompt submission failed: {error}");
            chat.reply(&route, &message, &response).await?;
            Err(format!("terminal.send failed: {error}"))
        }
    }
}

async fn accepted_status<C: Chat>(chat: &C, route: &C::Route, message: &C::Message) {
    if let Err(error) = chat.owner_message_accepted(route, message).await {
        crate::bridge_eprintln!("chat accepted-message status error: {error}");
    }
}

async fn answer_pending_question<C: Chat>(
    responder: &PermissionResponder<C>,
    route: &C::Route,
    content: &str,
) -> Option<String> {
    let token = responder.pending_question_token(route)?;
    let answer = Answer::Text(content.to_owned());
    Some(match responder.answer_question(&token, &answer).await {
        Ok(QuestionOutcome::Sent) => "accepted: answer typed into the dialog".to_owned(),
        Ok(QuestionOutcome::AnsweredInTerminal) => {
            "refused: the question was already answered in the terminal".to_owned()
        }
        Ok(QuestionOutcome::SentNotAdvanced) => {
            "accepted: answer typed, but the next question did not appear".to_owned()
        }
        Ok(QuestionOutcome::Unknown) => "refused: the question card is no longer open".to_owned(),
        Err(error) => format!("refused: typing the answer failed: {error}"),
    })
}

#[must_use]
fn has_prompt_content(content: &str) -> bool {
    !content.trim().is_empty()
}

#[must_use]
pub fn should_handle_owner_message(author_id: &str, is_bot: bool, owner_id: &str) -> bool {
    !is_bot && author_id == owner_id
}

fn matching_agent<'agents>(
    tab_id: &str,
    space_id: &str,
    agents: &'agents [AgentSnapshot],
) -> Result<&'agents AgentSnapshot, String> {
    let matches: Vec<&AgentSnapshot> = agents
        .iter()
        .filter(|agent| agent.tab_id == tab_id)
        .filter(|agent| agent.space_id == space_id)
        .collect();
    match matches.as_slice() {
        [] => Err("refused: unmapped pane".to_owned()),
        [_first, _second, ..] => Err("refused: ambiguous pane mapping".to_owned()),
        [agent] => Ok(agent),
    }
}

fn resolve_prompt_pane(agent: &AgentSnapshot) -> Result<String, String> {
    let pane_id = agent.terminal_id.as_str();
    match agent.agent_status.trim() {
        STATUS_IDLE | STATUS_DONE | STATUS_WORKING => Ok(pane_id.to_owned()),
        STATUS_BLOCKED => Err("refused: agent state is blocked".to_owned()),
        "" => Err("refused: agent state is unknown".to_owned()),
        state => Err(format!("refused: agent state is {state}")),
    }
}

pub fn submit_owner_prompt(host: &impl Host, target: &str, text: &str) -> Result<(), String> {
    record_owner_prompt_submission(target, text);
    let sent = host
        .send(target, text, false)
        .inspect_err(|_| forget_owner_prompt_submission(target, text))?;
    if !stall_recovery_applies(text, &sent) {
        return Ok(());
    }
    host.keys(target, &["enter"])?;
    if terminal_started(host, target, sent.turn, STALL_RECOVERY_POLL_BOUND)? {
        return Ok(());
    }
    host.keys(target, &["ctrl+u"])?;
    host.send(target, text, false).map(drop)
}

fn stall_recovery_applies(text: &str, sent: &Sent) -> bool {
    !text.starts_with('/')
        && sent.started != Some(true)
        && matches!(sent.status.as_deref(), Some(STATUS_IDLE | STATUS_DONE))
}

fn record_owner_prompt_submission(pane_id: &str, text: &str) {
    let mut suppressions = OWNER_PROMPT_SUPPRESSIONS
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    suppressions.push((pane_id.to_owned(), text.to_owned()));
}

pub fn forget_departed_owner_prompt_suppressions(
    current_panes: &HashSet<String, impl BuildHasher>,
) {
    let mut suppressions = OWNER_PROMPT_SUPPRESSIONS
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    retain_present_panes(&mut suppressions, current_panes);
}

fn retain_present_panes(
    suppressions: &mut Vec<OwnerPromptSuppression>,
    current_panes: &HashSet<String, impl BuildHasher>,
) {
    suppressions.retain(|(pane, _)| current_panes.contains(pane));
}

fn forget_owner_prompt_submission(pane_id: &str, text: &str) {
    let mut suppressions = OWNER_PROMPT_SUPPRESSIONS
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(index) = suppressions
        .iter()
        .position(|(pane, expected)| pane == pane_id && expected == text)
    {
        suppressions.swap_remove(index);
    }
}

#[must_use]
pub fn take_owner_prompt_suppression(pane_id: &str, text: &str) -> bool {
    let mut suppressions = OWNER_PROMPT_SUPPRESSIONS
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let Some(index) = suppressions
        .iter()
        .position(|(pane, expected)| pane == pane_id && expected.trim() == text.trim())
    else {
        return false;
    };
    suppressions.swap_remove(index);
    true
}

fn terminal_started(
    host: &impl Host,
    target: &str,
    turn: u64,
    bound: Duration,
) -> Result<bool, String> {
    let start = Instant::now();
    loop {
        let (status, now) = host.turn(target)?;
        if status.as_deref() == Some(STATUS_WORKING) || now > turn {
            return Ok(true);
        }
        if start.elapsed() >= bound {
            return Ok(false);
        }
        std::thread::sleep(STALL_RECOVERY_POLL_INTERVAL);
    }
}

pub async fn maintain_typing_until_settled<C, F, Fut>(
    chat: &C,
    route: &C::Route,
    interval: Duration,
    mut still_working: F,
) where
    C: Chat,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, String>>,
{
    loop {
        if chat.typing(route).await.is_err() {
            return;
        }
        tokio::time::sleep(interval).await;
        if !matches!(still_working().await, Ok(true)) {
            return;
        }
    }
}

async fn keep_typing_while_working<C: Chat>(chat: Arc<C>, route: C::Route, pane_id: String) {
    let host = chat.host().clone();
    maintain_typing_until_settled(
        chat.as_ref(),
        &route,
        TYPING_KEEPALIVE_INTERVAL,
        move || {
            let (host, pane_id) = (host.clone(), pane_id.clone());
            async move { pane_still_working(host, &pane_id).await }
        },
    )
    .await;
}

async fn pane_still_working(host: impl Host, pane_id: &str) -> Result<bool, String> {
    let agents = tokio::task::spawn_blocking(move || agents(&host))
        .await
        .map_err(|error| format!("hc terminal.list task failed: {error}"))?
        .map_err(|error| format!("terminal.list failed: {error}"))?;
    Ok(pane_status_is_working(&agents, pane_id))
}

#[must_use]
fn pane_status_is_working(agents: &[AgentSnapshot], pane_id: &str) -> bool {
    agents
        .iter()
        .any(|agent| agent.terminal_id == pane_id && agent.agent_status.trim() == STATUS_WORKING)
}

fn terminal_list_failure_reply(error: &str) -> String {
    format!("refused: terminal.list failed: {error}")
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{
        OWNER_PROMPT_SUPPRESSIONS, Sent, has_prompt_content, retain_present_panes,
        stall_recovery_applies, take_owner_prompt_suppression, terminal_list_failure_reply,
    };

    #[test]
    fn empty_prompt_content_is_refused_before_herdr() {
        let cases = [("", false), ("   \n\t", false), ("prompt", true)];
        for (content, expected) in cases {
            assert_eq!(has_prompt_content(content), expected, "content={content:?}");
        }
    }

    #[test]
    fn terminal_list_failure_is_refused_in_a_qualifying_thread() {
        let cases = [(
            "connect to missing.sock failed: No such file or directory (os error 2)",
            "refused: terminal.list failed: connect to missing.sock failed: No such file or directory (os error 2)",
        )];
        for (error, expected) in cases {
            assert_eq!(terminal_list_failure_reply(error), expected);
        }
    }

    #[test]
    fn stall_recovery_runs_only_for_an_unstarted_prompt_to_an_idle_or_done_terminal() {
        let cases = [
            ("beta", Some(false), Some("idle"), true),
            ("beta", Some(false), Some("done"), true),
            ("beta", Some(false), Some("working"), false),
            ("beta", Some(false), Some("blocked"), false),
            ("beta", Some(true), Some("idle"), false),
            ("beta", Some(true), Some("working"), false),
            ("/cost", Some(false), Some("idle"), false),
        ];
        for (text, started, status, expected) in cases {
            let sent = Sent {
                started,
                status: status.map(str::to_owned),
                turn: 0,
            };
            assert_eq!(
                stall_recovery_applies(text, &sent),
                expected,
                "{text:?} {sent:?}"
            );
        }
    }

    #[test]
    fn owner_prompt_suppression_is_consumed_exactly_once() {
        let pane_id = "test-pane-suppression-once";
        let text = "typed once";
        OWNER_PROMPT_SUPPRESSIONS
            .lock()
            .expect("lock owner prompt suppression markers")
            .push((pane_id.to_owned(), text.to_owned()));
        assert!(take_owner_prompt_suppression(pane_id, text));
        assert!(!take_owner_prompt_suppression(pane_id, text));
    }

    #[test]
    fn owner_prompt_suppression_is_dropped_when_its_pane_departs() {
        let text = "queued behind a long turn";
        let mut suppressions = vec![
            ("departed".to_owned(), text.to_owned()),
            ("present".to_owned(), text.to_owned()),
        ];
        retain_present_panes(&mut suppressions, &HashSet::from(["present".to_owned()]));
        assert_eq!(suppressions, [("present".to_owned(), text.to_owned())]);
    }

    #[test]
    fn owner_prompt_suppression_ignores_a_different_pane_or_text() {
        let pane_id = "test-pane-suppression-mismatch";
        let text = "typed for this pane";
        OWNER_PROMPT_SUPPRESSIONS
            .lock()
            .expect("lock owner prompt suppression markers")
            .push((pane_id.to_owned(), text.to_owned()));
        assert!(!take_owner_prompt_suppression("other-pane", text));
        assert!(!take_owner_prompt_suppression(pane_id, "different text"));
        assert!(take_owner_prompt_suppression(pane_id, text));
    }
}
