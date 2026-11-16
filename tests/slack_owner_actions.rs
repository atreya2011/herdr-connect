#[cfg(unix)]
#[path = "support/herdr.rs"]
mod fixture;

#[cfg(unix)]
mod real_slack {
    use std::error::Error;
    use std::time::Duration;

    use herdr_connect_rs::{
        Chat, Closed, Inbound, Renamed, Slack, SlackArchive, SlackRoute, TopologyRoute,
        slack_channel_name, tab_close, tab_rename,
    };
    use serde_json::json;
    use slack_morphism::prelude::*;

    use super::fixture::{
        Fixture, add_tab, create_fixture, herdr_app, nonce, remove_fixture, wait_for_layout,
    };

    type Checks = Vec<(&'static str, bool)>;

    struct Owner {
        slack: Slack,
        creator: Slack,
        client: SlackHyperClient,
        token: SlackApiToken,
    }

    fn test_env(name: &str) -> Result<String, String> {
        std::env::var(name).map_err(|error| format!("{name}: {error}"))
    }

    fn route(fixture: &Fixture, index: usize, tab_id: &str, label: &str) -> TopologyRoute {
        TopologyRoute {
            space_id: fixture.space_id.clone(),
            tab_id: tab_id.to_owned(),
            pane_id: fixture.terminals[index].clone(),
            channel_name: label.to_owned(),
            thread_name: format!("{label} [{tab_id}]"),
        }
    }

    fn rename_tab(tab: &str) -> impl FnOnce(Renamed) -> Result<(), String> + Send + 'static {
        let tab = tab.to_owned();
        move |renamed| match renamed {
            Renamed::Tab { tab_id, label } if tab_id == tab => tab_rename(&tab_id, &label),
            other => Err(format!(
                "refused Herdr rename outside the test tab: {other:?}"
            )),
        }
    }

    fn close_tab(tab: &str) -> impl FnOnce(Closed) -> Result<(), String> + Send + 'static {
        let tab = tab.to_owned();
        move |closed| match closed {
            Closed::Tab(tab_id) if tab_id == tab => tab_close(&tab_id),
            other => Err(format!(
                "refused Herdr close outside the test tab: {other:?}"
            )),
        }
    }

    async fn next_inbound<T>(
        slack: &Slack,
        what: &str,
        mut wanted: impl FnMut(Inbound<Slack>) -> Option<T>,
    ) -> Result<T, String> {
        tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                match slack.next_event().await {
                    Some(Ok(event)) => {
                        if let Some(found) = wanted(event) {
                            return Ok(found);
                        }
                    }
                    Some(Err(error)) => return Err(error.to_string()),
                    None => return Err("Slack events stopped".to_owned()),
                }
            }
        })
        .await
        .map_err(|_| format!("no {what} within 90 seconds"))?
    }

    async fn rename_as_owner(
        owner: &Owner,
        channel: &SlackChannelId,
        name: &str,
    ) -> Result<SlackMessageEvent, Box<dyn Error>> {
        owner
            .client
            .open_session(&owner.token)
            .conversations_rename(&SlackApiConversationsRenameRequest::new(
                channel.clone(),
                name.to_owned(),
            ))
            .await?;
        Ok(
            next_inbound(&owner.slack, "channel rename event", |event| match event {
                Inbound::Renamed(renamed) if renamed.origin.channel.as_ref() == Some(channel) => {
                    Some(renamed)
                }
                _ => None,
            })
            .await?,
        )
    }

    async fn archive_as_owner(
        owner: &Owner,
        channel: &SlackChannelId,
    ) -> Result<SlackArchive, Box<dyn Error>> {
        owner
            .client
            .open_session(&owner.token)
            .conversations_archive(&SlackApiConversationsArchiveRequest::new(channel.clone()))
            .await?;
        Ok(
            next_inbound(&owner.slack, "channel archive event", |event| match event {
                Inbound::Deleted(archive) if &archive.0.channel == channel => Some(archive),
                _ => None,
            })
            .await?,
        )
    }

    async fn tab_label(tab_id: &str, label: &str) -> Result<String, String> {
        wait_for_layout(&format!("tab {tab_id} named {label:?}"), |layout| {
            layout
                .tabs
                .iter()
                .any(|tab| tab.tab_id == tab_id && tab.label == label)
        })
        .await
        .map(|_| label.to_owned())
    }

    async fn wait_for_channel_name(
        slack: &Slack,
        channel: &SlackChannelId,
        expected: &str,
    ) -> Result<bool, Box<dyn Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let matched = slack
                .channels()
                .await?
                .iter()
                .any(|entry| &entry.id == channel && entry.name.as_deref() == Some(expected));
            if matched || tokio::time::Instant::now() >= deadline {
                return Ok(matched);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn renames(
        owner: &Owner,
        fixture: &Fixture,
        label: &str,
        found: &SlackRoute,
    ) -> Result<Checks, Box<dyn Error>> {
        let kept = format!("{label}-deploy");
        let whole = format!("{label}-whole");
        let cases = [
            (
                "bridge prefix and suffix kept",
                slack_channel_name(label, &fixture.space_id, &kept, &fixture.tab_id)?,
                kept.clone(),
            ),
            ("whole name", whole.clone(), whole.clone()),
        ];
        let mut checks = Vec::new();
        for (name, renamed_to, expected) in cases {
            let renamed = rename_as_owner(owner, &found.channel, &renamed_to).await?;
            owner
                .slack
                .handle_rename(renamed, rename_tab(&fixture.tab_id))
                .await?;
            let herdr_label = tab_label(&fixture.tab_id, &expected).await;
            owner.slack.topology_changed().await?;
            let bridge = slack_channel_name(label, &fixture.space_id, &expected, &fixture.tab_id)?;
            let reconciled = wait_for_channel_name(&owner.slack, &found.channel, &bridge).await?;
            println!(
                "real slack rename {name}: renamed_to={renamed_to} herdr_label={herdr_label:?} channel_reconciled={reconciled}"
            );
            checks.push((name, herdr_label.is_ok() && reconciled));
        }
        let echo = next_inbound(&owner.slack, "bridge rename echo", |event| match event {
            Inbound::Renamed(renamed)
                if renamed.origin.channel.as_ref() == Some(&found.channel) =>
            {
                Some(renamed)
            }
            _ => None,
        })
        .await?;
        let echoed = owner
            .slack
            .handle_rename(echo, |renamed| {
                Err(format!("the bridge rename reached Herdr: {renamed:?}"))
            })
            .await;
        println!("real slack rename bridge echo: {echoed:?}");
        checks.push((
            "bridge rename back leaves the herdr label alone",
            echoed.is_ok() && tab_label(&fixture.tab_id, &whole).await.is_ok(),
        ));
        Ok(checks)
    }

    async fn archive(
        owner: &Owner,
        fixture: &Fixture,
        tab_id: &str,
        found: &SlackRoute,
    ) -> Result<Checks, Box<dyn Error>> {
        let archived = archive_as_owner(owner, &found.channel).await?;
        owner
            .slack
            .handle_deletion(archived, close_tab(tab_id))
            .await?;
        let closed = wait_for_layout("the archived channel's tab closed", |layout| {
            layout.tabs.iter().all(|tab| tab.tab_id != tab_id)
                && layout
                    .tabs
                    .iter()
                    .any(|tab| tab.tab_id == fixture.tab_id.as_str())
        })
        .await;
        println!(
            "real slack archive: {closed:?}",
            closed = closed.as_ref().map(drop)
        );
        Ok(vec![("owner archive closes the herdr tab", closed.is_ok())])
    }

    async fn gone(
        owner: &Owner,
        label: &str,
        tab_id: &str,
        found: &SlackRoute,
    ) -> Result<Checks, Box<dyn Error>> {
        herdr_app("tab.close", &json!({"id": tab_id, "confirmed": true}))?;
        wait_for_layout("the tab closed in Herdr", |layout| {
            layout.tabs.iter().all(|tab| tab.tab_id != tab_id)
        })
        .await?;
        let renamed = rename_as_owner(owner, &found.channel, &format!("{label}-gone")).await?;
        let refused = owner
            .slack
            .handle_rename(renamed, rename_tab(tab_id))
            .await
            .map_err(|error| error.to_string());
        let replied = owner
            .slack
            .history(&found.channel)
            .await?
            .iter()
            .any(|message| {
                message.content.text.as_deref() == Some("refused: Herdr tab disappeared")
            });
        println!("real slack rename of a closed tab: error={refused:?} replied={replied}");
        Ok(vec![(
            "rename of a closed tab replies with the refusal",
            refused == Err("Herdr tab disappeared".to_owned()) && replied,
        )])
    }

    async fn channel(owner: &Owner, route: &TopologyRoute) -> Result<SlackRoute, Box<dyn Error>> {
        owner.creator.sync(route, false).await?;
        Ok(owner.slack.sync(route, true).await?)
    }

    async fn exercise(
        owner: &Owner,
        label: &str,
        fixture: &mut Fixture,
    ) -> Result<Checks, Box<dyn Error>> {
        let renamed = channel(owner, &route(fixture, 0, &fixture.tab_id, label)).await?;
        let archived_tab = add_tab(fixture, &format!("{label}-archived")).await?;
        let archived = channel(owner, &route(fixture, 1, &archived_tab, label)).await?;
        let gone_tab = add_tab(fixture, &format!("{label}-closed")).await?;
        let closed = channel(owner, &route(fixture, 2, &gone_tab, label)).await?;
        owner
            .slack
            .connect_socket(test_env("SLACK_TEST_APP_TOKEN")?)
            .await?;
        let mut checks = renames(owner, fixture, label, &renamed).await?;
        checks.extend(archive(owner, fixture, &archived_tab, &archived).await?);
        checks.extend(gone(owner, label, &gone_tab, &closed).await?);
        Ok(checks)
    }

    async fn archive_channels(owner: &Owner, label: &str) -> Result<usize, Box<dyn Error>> {
        for channel in owner.slack.channels().await? {
            if channel
                .name
                .as_deref()
                .is_some_and(|name| name.starts_with(label))
            {
                owner
                    .client
                    .open_session(&owner.token)
                    .conversations_archive(&SlackApiConversationsArchiveRequest::new(channel.id))
                    .await?;
            }
        }
        Ok(owner
            .slack
            .channels()
            .await?
            .iter()
            .filter(|channel| {
                channel
                    .name
                    .as_deref()
                    .is_some_and(|name| name.starts_with("testrun-"))
            })
            .count())
    }

    async fn owner() -> Result<Owner, Box<dyn Error>> {
        let token = test_env("SLACK_TEST_BOT_TOKEN")?;
        let client = SlackClient::new(SlackClientHyperConnector::new()?);
        let api_token = SlackApiToken::new(token.clone().into());
        let bot = client.open_session(&api_token).auth_test().await?.user_id;
        Ok(Owner {
            slack: Slack::new(token.clone(), bot.to_string()).await?,
            creator: Slack::new(token, test_env("SLACK_TEST_OWNER_ID")?).await?,
            client,
            token: api_token,
        })
    }

    async fn foreign_archive(
        owner: &Owner,
        label: &str,
        home: &Fixture,
        foreign: &Fixture,
    ) -> Result<Checks, Box<dyn Error>> {
        let session = owner.client.open_session(&owner.token);
        let channel = session
            .conversations_create(
                &SlackApiConversationsCreateRequest::new(format!("{label}-foreign"))
                    .with_is_private(false),
            )
            .await?
            .channel;
        session
            .conversations_set_topic(&SlackApiConversationsSetTopicRequest::new(
                channel.id.clone(),
                format!(
                    "herdr workspace [{}] tab [{}]",
                    home.space_id, foreign.tab_id
                ),
            ))
            .await?;
        owner
            .slack
            .connect_socket(test_env("SLACK_TEST_APP_TOKEN")?)
            .await?;
        let archived = archive_as_owner(owner, &channel.id).await?;
        let handled = owner
            .slack
            .handle_deletion(archived, |closed| {
                Err(format!("closed a tab of another space: {closed:?}"))
            })
            .await
            .map_err(|error| error.to_string());
        let kept = herdr_connect_rs::tab_list_result()?
            .iter()
            .any(|tab| tab.tab_id == foreign.tab_id.as_str());
        println!("real slack foreign archive: handled={handled:?} tab_kept={kept}");
        Ok(vec![(
            "owner archive of a channel naming another space's tab leaves that tab open",
            handled.is_ok() && kept,
        )])
    }

    #[tokio::test]
    async fn owner_archive_of_a_channel_naming_another_spaces_tab_leaves_that_tab_alone()
    -> Result<(), Box<dyn Error>> {
        let owner = owner().await?;
        let label = format!("testrun-foreign-{}", nonce()?);
        let home = create_fixture(&format!("{label}-home"), &format!("{label}-home-tab")).await?;
        let foreign =
            match create_fixture(&format!("{label}-away"), &format!("{label}-away-tab")).await {
                Ok(foreign) => foreign,
                Err(error) => {
                    remove_fixture(&home).await?;
                    return Err(error.into());
                }
            };
        let result = Box::pin(foreign_archive(&owner, &label, &home, &foreign)).await;
        let shutdown = owner.slack.shutdown_socket().await;
        let leftovers = archive_channels(&owner, &label).await;
        let removed = remove_fixture(&home)
            .await
            .and(remove_fixture(&foreign).await);
        shutdown?;
        removed?;
        assert_eq!(
            leftovers?, 0,
            "named zero-leftover check: unarchived testrun- Slack channels"
        );
        for (name, passed) in result? {
            assert!(passed, "{name}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn owner_renames_and_archives_in_slack_reach_herdr() -> Result<(), Box<dyn Error>> {
        let owner = owner().await?;
        let label = format!("testrun-chat-{}", nonce()?);
        let mut fixture = create_fixture(&label, &format!("{label}-build")).await?;
        let result = Box::pin(exercise(&owner, &label, &mut fixture)).await;
        let shutdown = owner.slack.shutdown_socket().await;
        let leftovers = archive_channels(&owner, &label).await;
        let removed = remove_fixture(&fixture).await;
        shutdown?;
        removed?;
        assert_eq!(
            leftovers?, 0,
            "named zero-leftover check: unarchived testrun- Slack channels"
        );
        for (name, passed) in result? {
            assert!(passed, "{name}");
        }
        Ok(())
    }
}
