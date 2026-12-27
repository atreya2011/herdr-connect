use std::collections::HashMap;

use pulldown_cmark::{Event, Parser, Tag};
use slack_morphism::errors::SlackClientError;
use slack_morphism::prelude::*;
use tokio::sync::Mutex;

use super::{Slack, SlackRoute, SlackSocketEvent, SlackState, error};
use crate::{ActivityPlan, ChatError};

const WORKING_STATUS: &str = "is working…";
const WORKING_LOADING_TEXT: &str = "Working…";
const MAX_LOADING_TEXT_CHARS: usize = 50;

#[derive(serde::Serialize)]
struct WorkingStatus<'a> {
    channel_id: &'a SlackChannelId,
    thread_ts: &'a SlackTs,
    status: &'a str,
    loading_messages: [&'a str; 1],
}

async fn loading_text(
    loading: &Mutex<HashMap<SlackChannelId, String>>,
    channel: &SlackChannelId,
) -> String {
    let text = loading
        .lock()
        .await
        .get(channel)
        .cloned()
        .unwrap_or_else(|| WORKING_LOADING_TEXT.to_owned());
    crate::delivery::truncate_with_ellipsis(&text, MAX_LOADING_TEXT_CHARS)
}

async fn show_working(
    client: &SlackHyperClient,
    token: &SlackApiToken,
    loading: &Mutex<HashMap<SlackChannelId, String>>,
    channel: &SlackChannelId,
    thread: &SlackTs,
) -> Result<(), SlackClientError> {
    let text = loading_text(loading, channel).await;
    client
        .open_session(token)
        .http_session_api
        .http_post::<_, SlackApiAssistantThreadsSetStatusResponse>(
            "assistant.threads.setStatus",
            &WorkingStatus {
                channel_id: channel,
                thread_ts: thread,
                status: WORKING_STATUS,
                loading_messages: [&text],
            },
            Some(&ASSISTANT_THREAD_SET_STATUS_SPECIAL_LIMIT_RATE_CTL),
        )
        .await?;
    Ok(())
}

pub(super) fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn escape_markdown(text: &str) -> String {
    let mut escaped = String::new();
    let mut end = 0;
    for (event, range) in Parser::new(text).into_offset_iter() {
        if matches!(event, Event::Code(_) | Event::Start(Tag::CodeBlock(_))) {
            escaped.push_str(&escape(&text[end..range.start]));
            escaped.push_str(&text[range.clone()]);
            end = range.end;
        }
    }
    escaped.push_str(&escape(&text[end..]));
    escaped
}

pub(super) fn markdown(text: &str) -> SlackMessageContent {
    SlackMessageContent::new()
        .with_text(escape(text))
        .with_blocks(vec![SlackMarkdownBlock::new(escape_markdown(text)).into()])
}

pub(super) fn activity_content(
    text: &str,
    plan: &ActivityPlan,
    pane_id: &str,
    block_id: Option<String>,
) -> SlackMessageContent {
    let tasks = plan
        .tasks
        .iter()
        .enumerate()
        .map(|(index, task)| SlackTaskCardBlock {
            task_id: SlackTaskId(task.id.clone()),
            title: task.title.clone(),
            block_id: None,
            status: Some(if index + 1 == plan.tasks.len() {
                SlackTaskCardStatus::InProgress
            } else {
                SlackTaskCardStatus::Complete
            }),
            icon: None,
            hide_title: None,
            details: None,
            output: None,
            sources: None,
        })
        .collect();
    let title = match plan.count {
        0 => crate::PROMPT_TASK_TITLE.to_owned(),
        1 => "1 tool call".to_owned(),
        count => format!("{count} tool calls"),
    };
    let plan = SlackPlanBlock {
        title,
        tasks,
        block_id: block_id.map(SlackBlockId),
    };
    let stop = SlackActionsBlock::new(vec![
        SlackBlockButtonElement::new("Stop".into())
            .with_action_id(SlackActionId(format!("herdrstop:{pane_id}")))
            .into(),
    ]);
    SlackMessageContent::new()
        .with_text(escape(text))
        .with_blocks(vec![plan.into(), stop.into()])
}

impl<H: crate::Host> Slack<H> {
    pub async fn send(&self, route: &SlackRoute, text: &str) -> Result<SlackTs, ChatError> {
        self.send_content(route, SlackMessageContent::new().with_text(escape(text)))
            .await
    }

    pub(super) async fn send_ephemeral(
        &self,
        channel: &SlackChannelId,
        user: &SlackUserId,
        text: &str,
    ) -> Result<(), ChatError> {
        self.state
            .client
            .open_session(&self.state.token)
            .chat_post_ephemeral(&SlackApiChatPostEphemeralRequest::new(
                channel.clone(),
                user.clone(),
                SlackMessageContent::new().with_text(escape(text)),
            ))
            .await
            .map(drop)
            .map_err(error)
    }

    pub(super) async fn send_content(
        &self,
        route: &SlackRoute,
        content: SlackMessageContent,
    ) -> Result<SlackTs, ChatError> {
        self.require_route(route).await?;
        let request = SlackApiChatPostMessageRequest::new(route.channel.clone(), content)
            .with_parse("none".into())
            .with_unfurl_links(false)
            .with_unfurl_media(false);
        let result = self
            .state
            .client
            .open_session(&self.state.token)
            .chat_post_message(&request)
            .await;
        match result {
            Ok(response) => {
                self.refresh_working(route, "post").await;
                Ok(response.ts)
            }
            Err(failure) => {
                self.invalidate_if_gone(&failure).await;
                Err(error(failure))
            }
        }
    }

    pub async fn update(
        &self,
        route: &SlackRoute,
        message: &SlackTs,
        text: &str,
    ) -> Result<(), ChatError> {
        self.update_content(
            route,
            message,
            SlackMessageContent::new()
                .with_text(escape(text))
                .with_blocks(Vec::new()),
        )
        .await
    }

    pub(super) async fn update_content(
        &self,
        route: &SlackRoute,
        message: &SlackTs,
        content: SlackMessageContent,
    ) -> Result<(), ChatError> {
        self.require_route(route).await?;
        self.state
            .client
            .open_session(&self.state.token)
            .chat_update(
                &SlackApiChatUpdateRequest::new(route.channel.clone(), content, message.clone())
                    .with_parse("none".into()),
            )
            .await
            .map_err(error)?;
        Ok(())
    }

    pub(super) async fn follow_plan(&self, route: &SlackRoute, plan: &ActivityPlan) {
        if let Some(task) = plan.tasks.last() {
            self.state
                .loading
                .lock()
                .await
                .insert(route.channel.clone(), task.title.clone());
        }
    }

    pub(super) async fn forget_plan(&self, route: &SlackRoute) {
        self.state.loading.lock().await.remove(&route.channel);
    }

    pub(super) async fn refresh_working(&self, route: &SlackRoute, after: &str) {
        let working = self
            .state
            .working
            .lock()
            .await
            .get(route)
            .is_some_and(Option::is_some);
        if working && let Err(failure) = self.set_working(route, true).await {
            crate::bridge_eprintln!("Slack status refresh error after {after}: {failure}");
        }
    }

    pub async fn loading_text(&self, route: &SlackRoute) -> String {
        loading_text(&self.state.loading, &route.channel).await
    }

    async fn invalidate_if_gone(&self, failure: &SlackClientError) {
        if let SlackClientError::ApiError(api) = failure
            && matches!(
                api.code.as_str(),
                "channel_not_found" | "is_archived" | "thread_not_found"
            )
        {
            let mut topology = self.state.topology.lock().await;
            topology.loaded = false;
            topology.tabs.clear();
        }
    }

    pub async fn mirror_prompt(&self, route: &SlackRoute, text: &str) -> Result<(), ChatError> {
        self.require_route(route).await?;
        let request = SlackApiChatPostMessageRequest::new(route.channel.clone(), markdown(text))
            .with_username(self.owner_identity.display_name.clone())
            .opt_icon_url(self.owner_identity.avatar_url.clone())
            .with_parse("none".into())
            .with_unfurl_links(false)
            .with_unfurl_media(false);
        let result = self
            .state
            .client
            .open_session(&self.state.token)
            .chat_post_message(&request)
            .await;
        if let Err(failure) = result {
            self.invalidate_if_gone(&failure).await;
            return Err(error(failure));
        }
        Ok(())
    }

    pub(super) async fn use_status_message(&self, route: &SlackRoute, message: &SlackTs) {
        let mut tasks = self.state.working.lock().await;
        let previous = self
            .state
            .status_messages
            .lock()
            .await
            .insert(route.channel.clone(), message.clone());
        if previous
            .as_ref()
            .is_some_and(|previous| previous != message)
        {
            let task = tasks.remove(route);
            if let Some(Some(task)) = task {
                task.abort();
            }
            drop(tasks);
            if let Some(previous) = previous
                && let Err(failure) = self.state.clear_status(route, previous).await
            {
                crate::bridge_eprintln!("Slack previous-message status clear error: {failure}");
            }
        }
    }

    pub async fn set_working(&self, route: &SlackRoute, working: bool) -> Result<(), ChatError> {
        self.require_route(route).await?;
        self.state.set_working(route, working).await
    }
    pub async fn track_working(&self, route: &SlackRoute, working: bool) -> Result<(), ChatError> {
        self.require_route(route).await?;
        self.state.track_working(route, working).await
    }
}

impl Drop for SlackState {
    fn drop(&mut self) {
        for task in self.working.get_mut().values().flatten() {
            task.abort();
        }
        for (_, task) in self.renames.get_mut().values() {
            task.abort();
        }
    }
}

impl SlackState {
    pub async fn set_working(&self, route: &SlackRoute, working: bool) -> Result<(), ChatError> {
        let thread = self
            .status_messages
            .lock()
            .await
            .get(&route.channel)
            .cloned()
            .ok_or_else(|| error("working status needs an owner message"))?;
        if working {
            return show_working(
                &self.client,
                &self.token,
                &self.loading,
                &route.channel,
                &thread,
            )
            .await
            .map_err(error);
        }
        self.clear_status(route, thread).await
    }

    async fn clear_status(&self, route: &SlackRoute, thread: SlackTs) -> Result<(), ChatError> {
        self.client
            .open_session(&self.token)
            .assistant_threads_set_status(&SlackApiAssistantThreadsSetStatusRequest::new(
                route.channel.clone(),
                String::new(),
                thread,
            ))
            .await
            .map(drop)
            .map_err(error)
    }

    pub async fn track_working(&self, route: &SlackRoute, working: bool) -> Result<(), ChatError> {
        let mut tasks = self.working.lock().await;
        if !self
            .status_messages
            .lock()
            .await
            .contains_key(&route.channel)
        {
            return Ok(());
        }
        if tasks.get(route).is_some_and(|task| {
            task.as_ref()
                .map_or(!working, |task| working && !task.is_finished())
        }) {
            return Ok(());
        }
        if let Some(Some(task)) = tasks.remove(route) {
            task.abort();
        }
        self.set_working(route, working).await?;
        if working {
            let (client, token, loading, route, events) = (
                self.client.clone(),
                self.token.clone(),
                self.loading.clone(),
                route.clone(),
                self.events_tx.clone(),
            );
            let thread = self
                .status_messages
                .lock()
                .await
                .get(&route.channel)
                .cloned()
                .ok_or_else(|| error("working status needs an owner message"))?;
            let key = route.clone();
            tasks.insert(
                key,
                Some(tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                        if let Err(failure) =
                            show_working(&client, &token, &loading, &route.channel, &thread).await
                        {
                            let _ = events.send(SlackSocketEvent::Failure(error(failure)));
                            return;
                        }
                    }
                })),
            );
        } else {
            tasks.insert(route.clone(), None);
        }
        drop(tasks);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use slack_morphism::prelude::SlackMarkdownBlock;

    use super::markdown;

    #[test]
    fn markdown_preserves_code_characters_and_escapes_plain_text_and_fallback() {
        let cases = [
            (
                "inline",
                "Inline: `<pasted_content> & < >`",
                "Inline: `<pasted_content> & < >`",
                "Inline: `&lt;pasted_content&gt; &amp; &lt; &gt;`",
            ),
            (
                "fenced",
                "```\n<pasted_content> & < >\n```",
                "```\n<pasted_content> & < >\n```",
                "```\n&lt;pasted_content&gt; &amp; &lt; &gt;\n```",
            ),
            (
                "plain",
                "Plain: <pasted_content> & < > <!here> <https://example.com|probe>",
                "Plain: &lt;pasted_content&gt; &amp; &lt; &gt; &lt;!here&gt; &lt;https://example.com|probe&gt;",
                "Plain: &lt;pasted_content&gt; &amp; &lt; &gt; &lt;!here&gt; &lt;https://example.com|probe&gt;",
            ),
            (
                "combined",
                "Inline: `<pasted_content> & < >`\n\n```\n<pasted_content> & < >\n```\n\nPlain: <pasted_content> & < > <!here> <https://example.com|probe>",
                "Inline: `<pasted_content> & < >`\n\n```\n<pasted_content> & < >\n```\n\nPlain: &lt;pasted_content&gt; &amp; &lt; &gt; &lt;!here&gt; &lt;https://example.com|probe&gt;",
                "Inline: `&lt;pasted_content&gt; &amp; &lt; &gt;`\n\n```\n&lt;pasted_content&gt; &amp; &lt; &gt;\n```\n\nPlain: &lt;pasted_content&gt; &amp; &lt; &gt; &lt;!here&gt; &lt;https://example.com|probe&gt;",
            ),
        ];
        for (name, input, block, fallback) in cases {
            let content = markdown(input);
            assert_eq!(content.text.as_deref(), Some(fallback), "{name}");
            assert_eq!(
                content.blocks,
                Some(vec![SlackMarkdownBlock::new(block.to_owned()).into()]),
                "{name}"
            );
        }
    }
}
