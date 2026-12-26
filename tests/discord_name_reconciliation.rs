#[cfg(unix)]
#[path = "support/discord.rs"]
mod support;

#[cfg(unix)]
#[path = "support/herdr.rs"]
mod fixture;

#[cfg(unix)]
mod real_guild {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use serde_json::json;
    use serial_test::serial;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use twilight_model::id::{
        Id,
        marker::{ChannelMarker, MessageMarker},
    };

    use super::fixture::{
        Fixture, add_tab, create_fixture, herdr_app, nonce, remove_fixture, wait_for_layout,
    };
    use super::support::{Guild, channel, cleanup, guild};
    use herdr_connect_rs::{
        CarryOver, Chat, ChatScope, Closed, Discord, GuildDeletion, GuildRename, Inbound, Renamed,
        TopologyCache, TopologyRoute, format_thread_name, layout, space_close, space_list_result,
        space_rename, tab_close, tab_list_result, tab_rename, workspace_channel_name,
    };

    async fn herdr_renamed(command: &str, id: &str, name: &str) -> Result<(), String> {
        herdr_app(command, &json!({"id": id, "name": name}))?;
        wait_for_layout(&format!("{id} named {name:?}"), |layout| {
            layout
                .spaces
                .iter()
                .any(|space| space.space_id == id && space.label == name)
                || layout
                    .tabs
                    .iter()
                    .any(|tab| tab.tab_id == id && tab.label == name)
        })
        .await
        .map(drop)
    }

    async fn herdr_labels(
        space_id: &str,
        tab_id: &str,
        wanted: &(String, String),
    ) -> Result<(String, String), String> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let layout = layout()?;
            let space = layout
                .spaces
                .iter()
                .find(|space| space.space_id == space_id)
                .ok_or("fixture space disappeared")?;
            let tab = layout
                .tabs
                .iter()
                .find(|tab| tab.tab_id == tab_id)
                .ok_or("fixture tab disappeared")?;
            let labels = (space.label.clone(), tab.label.clone());
            if &labels == wanted || Instant::now() > deadline {
                return Ok(labels);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn discord(guild: &Guild) -> Result<Discord, String> {
        Ok(Discord::new(
            Arc::clone(&guild.client),
            std::env::var("DISCORD_TOKEN").map_err(|error| error.to_string())?,
            guild.id,
            std::env::var("DISCORD_OWNER_ID").map_err(|error| error.to_string())?,
            Arc::new(tokio::sync::Mutex::new(None)),
        )
        .with_scope(ChatScope::TestRuns))
    }

    async fn names(guild: &Guild, thread: Id<ChannelMarker>) -> Result<(String, String), String> {
        let thread = guild
            .client
            .channel(thread)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?;
        let parent = guild
            .client
            .channel(thread.parent_id.ok_or("thread has no parent")?)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?;
        Ok((
            parent.name.unwrap_or_default(),
            thread.name.unwrap_or_default(),
        ))
    }

    async fn wait_for_names(
        guild: &Guild,
        thread: Id<ChannelMarker>,
        channel_name: &str,
        thread_name: &str,
    ) -> Result<(), String> {
        let started = Instant::now();
        loop {
            let seen = names(guild, thread).await?;
            if seen == (channel_name.to_owned(), thread_name.to_owned()) {
                return Ok(());
            }
            if started.elapsed() > Duration::from_secs(60) {
                return Err(format!(
                    "Discord names stayed {seen:?}, wanted {channel_name:?} and {thread_name:?}"
                ));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    fn route(fixture: &Fixture, label: &str, tab_label: &str) -> Result<TopologyRoute, String> {
        Ok(TopologyRoute {
            space_id: fixture.space_id.clone(),
            tab_id: fixture.tab_id.clone(),
            pane_id: fixture.terminals[0].clone(),
            channel_name: workspace_channel_name(&fixture.space_id, label)?,
            thread_name: format_thread_name(tab_label, &fixture.tab_id)?,
            carry_over: CarryOver::default(),
        })
    }

    async fn run<F, Fut>(exercise: F)
    where
        F: FnOnce(Guild) -> Fut,
        Fut: std::future::Future<Output = Result<(), String>>,
    {
        let guild = guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        let cleanup_guild = Guild {
            client: Arc::clone(&guild.client),
            id: guild.id,
        };
        let result = exercise(guild).await;
        let left = cleanup(&cleanup_guild).await.unwrap();
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(left, 0, "named zero-leftover check");
    }

    enum Seen {
        Posted(Id<MessageMarker>),
        Renamed(GuildRename),
        Deleted(GuildDeletion),
    }

    fn read_events(chat: Arc<Discord>) -> (UnboundedReceiver<Seen>, tokio::task::JoinHandle<()>) {
        let (sender, events) = unbounded_channel();
        let task = tokio::spawn(async move {
            while let Some(event) = chat.next_event().await {
                let seen = match event {
                    Ok(Inbound::Posted(message)) => Seen::Posted(message.id),
                    Ok(Inbound::Renamed(rename)) => Seen::Renamed(rename),
                    Ok(Inbound::Deleted(deletion)) => Seen::Deleted(deletion),
                    Ok(_) => continue,
                    Err(_) => return,
                };
                if sender.send(seen).is_err() {
                    return;
                }
            }
        });
        (events, task)
    }

    async fn gateway_ready(
        guild: &Guild,
        thread: Id<ChannelMarker>,
        events: &mut UnboundedReceiver<Seen>,
    ) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
        let mut sent = std::collections::HashSet::new();
        while tokio::time::Instant::now() < deadline {
            let message = guild
                .client
                .create_message(thread)
                .content("testrun rename gateway readiness")
                .await
                .map_err(|error| error.to_string())?
                .model()
                .await
                .map_err(|error| error.to_string())?;
            sent.insert(message.id);
            let tick = (tokio::time::Instant::now() + Duration::from_secs(2)).min(deadline);
            while let Ok(seen) = tokio::time::timeout_at(tick, events.recv()).await {
                if let Seen::Posted(id) = seen.ok_or("gateway reader stopped")?
                    && sent.contains(&id)
                {
                    return Ok(());
                }
            }
        }
        Err("Discord gateway did not deliver a readiness message".to_owned())
    }

    async fn next_rename(
        events: &mut UnboundedReceiver<Seen>,
        name: &str,
    ) -> Result<GuildRename, String> {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Seen::Renamed(rename) = events.recv().await.ok_or("gateway reader stopped")?
                    && matches!(&rename, GuildRename::Thread { name: seen, .. } | GuildRename::Channel { name: seen, .. } if seen == name)
                {
                    return Ok(rename);
                }
            }
        })
        .await
        .map_err(|_| format!("no rename event named {name:?} within 30 seconds"))?
    }

    async fn apply_owner_rename(
        chat: &Discord,
        space_id: &str,
        tab_id: &str,
        rename: GuildRename,
        wanted: &(String, String),
    ) -> Result<(String, String), String> {
        let (tab, workspace) = (tab_id.to_owned(), space_id.to_owned());
        chat.handle_rename(rename, move |renamed| match renamed {
            Renamed::Tab { tab_id, label } if tab_id == tab => tab_rename(&tab_id, &label),
            Renamed::Space { space_id, label } if space_id == workspace => {
                space_rename(&space_id, &label)
            }
            other => Err(format!(
                "refused Herdr rename outside the fixture: {other:?}"
            )),
        })
        .await
        .map_err(|error| error.to_string())?;
        herdr_labels(space_id, tab_id, wanted).await
    }

    async fn second_route(
        fixture: &mut Fixture,
        label: &str,
        tab_label: &str,
    ) -> Result<TopologyRoute, String> {
        let tab_id = add_tab(fixture, tab_label).await?;
        Ok(TopologyRoute {
            space_id: fixture.space_id.clone(),
            pane_id: fixture
                .terminals
                .last()
                .cloned()
                .ok_or("the added tab has no terminal")?,
            channel_name: workspace_channel_name(&fixture.space_id, label)?,
            thread_name: format_thread_name(tab_label, &tab_id)?,
            tab_id,
            carry_over: CarryOver::default(),
        })
    }

    async fn owner_as_bot(guild: &Guild, cache: TopologyCache) -> Result<Discord, String> {
        let bot = guild
            .client
            .current_user()
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .id;
        Ok(Discord::new(
            Arc::clone(&guild.client),
            std::env::var("DISCORD_TOKEN").map_err(|error| error.to_string())?,
            guild.id,
            bot.to_string(),
            cache,
        )
        .with_scope(ChatScope::TestRuns))
    }

    async fn rename_as_owner(
        guild: &Guild,
        target: Id<ChannelMarker>,
        thread: bool,
        name: &str,
    ) -> Result<(), String> {
        if thread {
            guild
                .client
                .update_thread(target)
                .name(name)
                .await
                .map(drop)
        } else {
            guild
                .client
                .update_channel(target)
                .name(name)
                .await
                .map(drop)
        }
        .map_err(|error| error.to_string())
    }

    struct Case {
        name: &'static str,
        target: Id<ChannelMarker>,
        thread: Id<ChannelMarker>,
        tab_id: String,
        renamed_to: String,
        labels: (String, String),
    }

    async fn check_case(
        guild: &Guild,
        creator: &Discord,
        owner: &Discord,
        events: &mut UnboundedReceiver<Seen>,
        space_id: &str,
        case: Case,
    ) -> Result<(), String> {
        rename_as_owner(
            guild,
            case.target,
            case.target == case.thread,
            &case.renamed_to,
        )
        .await?;
        let rename = next_rename(events, &case.renamed_to).await?;
        let labels =
            apply_owner_rename(owner, space_id, &case.tab_id, rename, &case.labels).await?;
        println!(
            "real discord rename {}: renamed_to={} herdr_labels={labels:?}",
            case.name, case.renamed_to
        );
        if labels != case.labels {
            return Err(format!(
                "{}: Herdr labels {labels:?}, wanted {:?}",
                case.name, case.labels
            ));
        }
        creator
            .topology_changed()
            .await
            .map_err(|error| error.to_string())?;
        let channel_name = workspace_channel_name(space_id, &labels.0)?;
        let thread_name = format_thread_name(&labels.1, &case.tab_id)?;
        wait_for_names(guild, case.thread, &channel_name, &thread_name).await?;
        println!(
            "real discord rename {}: chat names {channel_name:?} {thread_name:?}",
            case.name
        );
        let renamed_back = thread_name != case.renamed_to;
        if case.target == case.thread && renamed_back {
            let rename = next_rename(events, &thread_name).await?;
            let echoed = apply_owner_rename(owner, space_id, &case.tab_id, rename, &labels).await?;
            println!("real discord rename bridge echo: herdr_labels={echoed:?}");
            if echoed != labels {
                return Err(format!("bridge rename back changed Herdr to {echoed:?}"));
            }
        }
        Ok(())
    }

    async fn owner_renames(guild: Guild, n: String, fixture: &mut Fixture) -> Result<(), String> {
        let cache: TopologyCache = Arc::new(tokio::sync::Mutex::new(None));
        let creator = Discord::new(
            Arc::clone(&guild.client),
            std::env::var("DISCORD_TOKEN").map_err(|error| error.to_string())?,
            guild.id,
            std::env::var("DISCORD_OWNER_ID").map_err(|error| error.to_string())?,
            Arc::clone(&cache),
        )
        .with_scope(ChatScope::TestRuns);
        let label = format!("testrun-owner-{n}");
        let thread = creator
            .sync_route(&route(fixture, &label, &format!("testrun-tab-{n}"))?)
            .await
            .map_err(|error| error.to_string())?;
        let second = second_route(fixture, &label, &format!("testrun-second-{n}")).await?;
        let second_thread = creator
            .sync_route(&second)
            .await
            .map_err(|error| error.to_string())?;
        let parent = guild
            .client
            .channel(thread)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .parent_id
            .ok_or("thread has no parent")?;
        let owner = Arc::new(owner_as_bot(&guild, cache).await?);
        let (mut events, reader) = read_events(Arc::clone(&owner));
        let channel_label = format!("testrun-chan-{n}");
        let cases = [
            Case {
                name: "thread name keeps the tab suffix",
                target: second_thread,
                thread: second_thread,
                tab_id: second.tab_id.clone(),
                renamed_to: format!("testrun-kept-{n} [{}]", second.tab_id),
                labels: (label.clone(), format!("testrun-kept-{n}")),
            },
            Case {
                name: "thread name without the tab suffix",
                target: thread,
                thread,
                tab_id: fixture.tab_id.clone(),
                renamed_to: format!("testrun-whole-{n}"),
                labels: (label.clone(), format!("testrun-whole-{n}")),
            },
            Case {
                name: "workspace channel name",
                target: parent,
                thread,
                tab_id: fixture.tab_id.clone(),
                renamed_to: channel_label.clone(),
                labels: (channel_label, format!("testrun-whole-{n}")),
            },
        ];
        let result = async {
            gateway_ready(&guild, thread, &mut events).await?;
            for case in cases {
                check_case(
                    &guild,
                    &creator,
                    &owner,
                    &mut events,
                    &fixture.space_id,
                    case,
                )
                .await?;
            }
            Ok(())
        }
        .await;
        reader.abort();
        result
    }

    #[tokio::test]
    #[serial]
    async fn owner_renaming_a_thread_and_channel_renames_the_herdr_tab_and_workspace() {
        run(|guild| async move {
            let n = nonce()?;
            let mut fixture =
                create_fixture(&format!("testrun-owner-{n}"), &format!("testrun-tab-{n}")).await?;
            let result = Box::pin(owner_renames(guild, n, &mut fixture)).await;
            let removed = remove_fixture(&fixture).await;
            result.and(removed)
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn renaming_a_workspace_and_tab_in_herdr_renames_the_channel_and_thread() {
        run(|guild| async move {
            let n = nonce()?;
            let label = format!("testrun-names-{n}");
            let first_tab = format!("testrun-first-{n}");
            let fixture = create_fixture(&label, &first_tab).await?;
            let result = async {
                let chat = discord(&guild)?;
                let thread = chat
                    .sync_route(&route(&fixture, &label, &first_tab)?)
                    .await
                    .map_err(|error| error.to_string())?;
                let renamed_label = format!("testrun-Renamed Name {n}");
                let renamed_tab = format!("testrun-second-{n}");
                herdr_renamed("space.rename", &fixture.space_id, &renamed_label).await?;
                herdr_renamed("tab.rename", &fixture.tab_id, &renamed_tab).await?;
                chat.topology_changed()
                    .await
                    .map_err(|error| error.to_string())?;
                wait_for_names(
                    &guild,
                    thread,
                    &format!("testrun-renamed-name-{n}"),
                    &format!("{renamed_tab} [{}]", fixture.tab_id),
                )
                .await
            }
            .await;
            let removed = remove_fixture(&fixture).await;
            result.and(removed)
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn startup_renames_existing_names_that_differ_from_herdr() {
        run(|guild| async move {
            let n = nonce()?;
            let label = format!("testrun-startup-{n}");
            let tab = format!("testrun-tab-{n}");
            let fixture = create_fixture(&label, &tab).await?;
            let result = async {
                let stale = channel(&guild, &format!("testrun-stale-{n}")).await?;
                guild
                    .client
                    .update_channel(stale)
                    .topic(&format!("herdr workspace [{}]", fixture.space_id))
                    .await
                    .map_err(|error| error.to_string())?;
                let stale_route = TopologyRoute {
                    thread_name: format!("testrun-stale-thread-{n} [{}]", fixture.tab_id),
                    ..route(&fixture, &label, &tab)?
                };
                let thread = discord(&guild)?
                    .sync_route(&stale_route)
                    .await
                    .map_err(|error| error.to_string())?;
                let before = names(&guild, thread).await?;
                if before
                    != (
                        format!("testrun-stale-{n}"),
                        stale_route.thread_name.clone(),
                    )
                {
                    return Err(format!(
                        "unexpected names before startup reconciliation: {before:?}"
                    ));
                }
                let restarted = discord(&guild)?;
                restarted
                    .startup_sweep(vec![Ok(route(&fixture, &label, &tab)?)], || {
                        Ok((
                            space_list_result()?
                                .into_iter()
                                .map(|workspace| workspace.space_id.into())
                                .collect(),
                            tab_list_result()?
                                .into_iter()
                                .map(|listed| listed.tab_id.into())
                                .collect(),
                        ))
                    })
                    .await;
                wait_for_names(
                    &guild,
                    thread,
                    &label,
                    &format!("{tab} [{}]", fixture.tab_id),
                )
                .await
            }
            .await;
            let removed = remove_fixture(&fixture).await;
            result.and(removed)
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn a_rename_waiting_on_the_rate_limit_does_not_delay_messages() {
        run(|guild| async move {
            let n = nonce()?;
            let label = format!("testrun-limit-{n}");
            let first_tab = format!("testrun-one-{n}");
            let fixture = create_fixture(&label, &first_tab).await?;
            let result = async {
                let chat = discord(&guild)?;
                let thread = chat
                    .sync_route(&route(&fixture, &label, &first_tab)?)
                    .await
                    .map_err(|error| error.to_string())?;
                for step in ["two", "three"] {
                    let tab = format!("testrun-{step}-{n}");
                    herdr_renamed("tab.rename", &fixture.tab_id, &tab).await?;
                    chat.topology_changed()
                        .await
                        .map_err(|error| error.to_string())?;
                    wait_for_names(
                        &guild,
                        thread,
                        &label,
                        &format!("{tab} [{}]", fixture.tab_id),
                    )
                    .await?;
                }
                herdr_renamed("tab.rename", &fixture.tab_id, &format!("testrun-four-{n}")).await?;
                let started = Instant::now();
                chat.topology_changed()
                    .await
                    .map_err(|error| error.to_string())?;
                chat.post_live(&thread, "delivered while the rename waits", &n)
                    .await
                    .map_err(|error| error.to_string())?;
                if started.elapsed() >= Duration::from_secs(5) {
                    return Err("delivery waited".into());
                }
                let delivered = guild
                    .client
                    .channel_messages(thread)
                    .await
                    .map_err(|error| error.to_string())?
                    .models()
                    .await
                    .map_err(|error| error.to_string())?
                    .iter()
                    .any(|message| message.content == "delivered while the rename waits");
                if !delivered {
                    return Err("message did not arrive".into());
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
                let actual = names(&guild, thread).await?.1;
                if actual != format!("testrun-three-{n} [{}]", fixture.tab_id) {
                    return Err(format!("the pending rename ran early: {actual}"));
                }
                Ok(())
            }
            .await;
            let removed = remove_fixture(&fixture).await;
            result.and(removed)
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn renaming_a_tab_back_while_its_rename_waits_keeps_the_original_name() {
        run(|guild| async move {
            let n = nonce()?;
            let label = format!("testrun-back-{n}");
            let first_tab = format!("testrun-one-{n}");
            let fixture = create_fixture(&label, &first_tab).await?;
            let result = async {
                let chat = discord(&guild)?;
                let thread = chat
                    .sync_route(&route(&fixture, &label, &first_tab)?)
                    .await
                    .map_err(|error| error.to_string())?;
                for step in ["two", "three"] {
                    let tab = format!("testrun-{step}-{n}");
                    herdr_renamed("tab.rename", &fixture.tab_id, &tab).await?;
                    chat.topology_changed()
                        .await
                        .map_err(|error| error.to_string())?;
                    wait_for_names(
                        &guild,
                        thread,
                        &label,
                        &format!("{tab} [{}]", fixture.tab_id),
                    )
                    .await?;
                }
                let kept = format!("testrun-three-{n}");
                herdr_renamed("tab.rename", &fixture.tab_id, &format!("testrun-four-{n}")).await?;
                chat.topology_changed()
                    .await
                    .map_err(|error| error.to_string())?;
                tokio::time::sleep(Duration::from_secs(5)).await;
                herdr_renamed("tab.rename", &fixture.tab_id, &kept).await?;
                chat.topology_changed()
                    .await
                    .map_err(|error| error.to_string())?;
                tokio::time::sleep(Duration::from_secs(630)).await;
                let actual = names(&guild, thread).await?.1;
                if actual != format!("{kept} [{}]", fixture.tab_id) {
                    return Err(format!(
                        "the abandoned rename ran after the limit reset: {actual}"
                    ));
                }
                Ok(())
            }
            .await;
            let removed = remove_fixture(&fixture).await;
            result.and(removed)
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn a_thread_archived_before_its_tab_was_renamed_is_renamed_when_it_returns() {
        run(|guild| async move {
            let n = nonce()?;
            let label = format!("testrun-archived-{n}");
            let first_tab = format!("testrun-old-{n}");
            let fixture = create_fixture(&label, &first_tab).await?;
            let result = async {
                let thread = discord(&guild)?
                    .sync_route(&route(&fixture, &label, &first_tab)?)
                    .await
                    .map_err(|error| error.to_string())?;
                guild
                    .client
                    .update_thread(thread)
                    .archived(true)
                    .await
                    .map_err(|error| error.to_string())?;
                let renamed_tab = format!("testrun-new-{n}");
                herdr_renamed("tab.rename", &fixture.tab_id, &renamed_tab).await?;
                let restarted = discord(&guild)?;
                restarted
                    .sync_route(&route(&fixture, &label, &renamed_tab)?)
                    .await
                    .map_err(|error| error.to_string())?;
                wait_for_names(
                    &guild,
                    thread,
                    &label,
                    &format!("{renamed_tab} [{}]", fixture.tab_id),
                )
                .await
            }
            .await;
            let removed = remove_fixture(&fixture).await;
            result.and(removed)
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn a_rename_after_the_topology_cache_was_cleared_still_happens() {
        run(|guild| async move {
            let n = nonce()?;
            let label = format!("testrun-cleared-{n}");
            let first_tab = format!("testrun-before-{n}");
            let fixture = create_fixture(&label, &first_tab).await?;
            let result = async {
                let chat = discord(&guild)?;
                let thread = chat
                    .sync_route(&route(&fixture, &label, &first_tab)?)
                    .await
                    .map_err(|error| error.to_string())?;
                *chat.topology_cache().lock().await = None;
                let renamed_tab = format!("testrun-after-{n}");
                herdr_renamed("tab.rename", &fixture.tab_id, &renamed_tab).await?;
                chat.topology_changed()
                    .await
                    .map_err(|error| error.to_string())?;
                wait_for_names(
                    &guild,
                    thread,
                    &label,
                    &format!("{renamed_tab} [{}]", fixture.tab_id),
                )
                .await
            }
            .await;
            let removed = remove_fixture(&fixture).await;
            result.and(removed)
        })
        .await;
    }

    async fn next_deletion(
        events: &mut UnboundedReceiver<Seen>,
        target: Id<ChannelMarker>,
    ) -> Result<GuildDeletion, String> {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Seen::Deleted(deletion) =
                    events.recv().await.ok_or("gateway reader stopped")?
                    && match &deletion {
                        GuildDeletion::Thread { id } => *id == target,
                        GuildDeletion::Channel(channel) => channel.id == target,
                    }
                {
                    return Ok(deletion);
                }
            }
        })
        .await
        .map_err(|_| format!("no deletion event for {target} within 30 seconds"))?
    }

    fn close_fixture(
        fixture: &Fixture,
        tab: &str,
    ) -> impl FnOnce(Closed) -> Result<(), String> + Send + 'static {
        let (space, tab) = (fixture.space_id.clone(), tab.to_owned());
        move |closed| match closed {
            Closed::Tab(tab_id) if tab_id == tab => tab_close(&tab_id),
            Closed::Space(space_id) if space_id == space => space_close(&space_id),
            other => Err(format!(
                "refused Herdr close outside the fixture: {other:?}"
            )),
        }
    }

    async fn parent_of(
        guild: &Guild,
        thread: Id<ChannelMarker>,
    ) -> Result<Id<ChannelMarker>, String> {
        guild
            .client
            .channel(thread)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .parent_id
            .ok_or_else(|| "thread has no parent".to_owned())
    }

    async fn delete_as_owner(
        guild: &Guild,
        owner: &Discord,
        events: &mut UnboundedReceiver<Seen>,
        target: Id<ChannelMarker>,
        close: impl FnOnce(Closed) -> Result<(), String> + Send + 'static,
    ) -> Result<(), String> {
        guild
            .client
            .delete_channel(target)
            .await
            .map_err(|error| error.to_string())?;
        let deletion = next_deletion(events, target).await?;
        owner
            .handle_deletion(deletion, close)
            .await
            .map_err(|error| error.to_string())
    }

    async fn owner_closes(guild: &Guild, n: &str, fixture: &mut Fixture) -> Result<(), String> {
        let owner = Arc::new(owner_as_bot(guild, Arc::new(tokio::sync::Mutex::new(None))).await?);
        let label = format!("testrun-close-{n}");
        let kept = owner
            .sync_route(&route(fixture, &label, &format!("testrun-kept-{n}"))?)
            .await
            .map_err(|error| error.to_string())?;
        let closed = second_route(fixture, &label, &format!("testrun-closed-{n}")).await?;
        let thread = owner
            .sync_route(&closed)
            .await
            .map_err(|error| error.to_string())?;
        let parent = parent_of(guild, thread).await?;
        let (mut events, reader) = read_events(Arc::clone(&owner));
        let result = async {
            gateway_ready(guild, kept, &mut events).await?;
            let close = close_fixture(fixture, &closed.tab_id);
            delete_as_owner(guild, &owner, &mut events, thread, close).await?;
            wait_for_layout("only the kept tab", |layout| {
                layout
                    .tabs
                    .iter()
                    .any(|tab| tab.tab_id == fixture.tab_id.as_str())
                    && layout
                        .tabs
                        .iter()
                        .all(|tab| tab.tab_id != closed.tab_id.as_str())
            })
            .await?;
            println!("real discord close: thread deleted, Herdr tab closed");
            let close = close_fixture(fixture, &closed.tab_id);
            delete_as_owner(guild, &owner, &mut events, parent, close).await?;
            wait_for_layout("the fixture space closed", |layout| {
                layout
                    .spaces
                    .iter()
                    .all(|space| space.space_id != fixture.space_id.as_str())
            })
            .await?;
            println!("real discord close: channel deleted, Herdr space closed");
            Ok(())
        }
        .await;
        reader.abort();
        result
    }

    async fn refused_close(guild: &Guild, n: &str, fixture: &mut Fixture) -> Result<(), String> {
        let owner = Arc::new(owner_as_bot(guild, Arc::new(tokio::sync::Mutex::new(None))).await?);
        let gone = second_route(
            fixture,
            &format!("testrun-gone-{n}"),
            &format!("testrun-gone-tab-{n}"),
        )
        .await?;
        let thread = owner
            .sync_route(&gone)
            .await
            .map_err(|error| error.to_string())?;
        let parent = parent_of(guild, thread).await?;
        let (mut events, reader) = read_events(Arc::clone(&owner));
        let result = async {
            gateway_ready(guild, thread, &mut events).await?;
            herdr_app("tab.close", &json!({"id": gone.tab_id, "confirmed": true}))?;
            wait_for_layout("the tab closed in Herdr", |layout| {
                layout
                    .tabs
                    .iter()
                    .all(|tab| tab.tab_id != gone.tab_id.as_str())
            })
            .await?;
            let close = close_fixture(fixture, &gone.tab_id);
            let refused = delete_as_owner(guild, &owner, &mut events, thread, close).await;
            let expected = format!("herdr-app do tab.close failed: no tab \"{}\"", gone.tab_id);
            let replied = guild
                .client
                .channel_messages(parent)
                .await
                .map_err(|error| error.to_string())?
                .models()
                .await
                .map_err(|error| error.to_string())?
                .iter()
                .any(|message| message.content == format!("refused: {expected}"));
            println!("real discord close refusal: error={refused:?} replied={replied}");
            if refused != Err(expected.clone()) || replied {
                return Err(format!(
                    "wanted error {expected:?} and no reply, got {refused:?} replied={replied}"
                ));
            }
            Ok(())
        }
        .await;
        reader.abort();
        result
    }

    #[tokio::test]
    #[serial]
    async fn owner_deleting_a_thread_and_channel_closes_the_herdr_tab_and_space() {
        run(|guild| async move {
            let n = nonce()?;
            let mut fixture =
                create_fixture(&format!("testrun-close-{n}"), &format!("testrun-kept-{n}")).await?;
            let result = Box::pin(owner_closes(&guild, &n, &mut fixture)).await;
            let removed = remove_fixture(&fixture).await;
            result.and(removed)
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn deleting_the_thread_of_a_tab_already_closed_returns_the_herdr_error_without_a_reply() {
        run(|guild| async move {
            let n = nonce()?;
            let mut fixture =
                create_fixture(&format!("testrun-gone-{n}"), &format!("testrun-kept-{n}")).await?;
            let result = Box::pin(refused_close(&guild, &n, &mut fixture)).await;
            let removed = remove_fixture(&fixture).await;
            result.and(removed)
        })
        .await;
    }

    async fn foreign_thread(
        guild: &Guild,
        n: &str,
        home: &Fixture,
        foreign: &Fixture,
    ) -> Result<(), String> {
        let owner = Arc::new(owner_as_bot(guild, Arc::new(tokio::sync::Mutex::new(None))).await?);
        let home_thread = owner
            .sync_route(&route(
                home,
                &format!("testrun-home-{n}"),
                &format!("testrun-home-tab-{n}"),
            )?)
            .await
            .map_err(|error| error.to_string())?;
        let parent = parent_of(guild, home_thread).await?;
        let foreign_label = format!("testrun-foreign-tab-{n}");
        let (mut events, reader) = read_events(Arc::clone(&owner));
        let result = async {
            gateway_ready(guild, home_thread, &mut events).await?;
            let thread = guild
                .client
                .create_thread(
                    parent,
                    &format!("testrun-foreign-{n} [{}]", foreign.tab_id),
                    twilight_model::channel::ChannelType::PublicThread,
                )
                .await
                .map_err(|error| error.to_string())?
                .model()
                .await
                .map_err(|error| error.to_string())?
                .id;
            let renamed_to = format!("testrun-moved-{n} [{}]", foreign.tab_id);
            rename_as_owner(guild, thread, true, &renamed_to).await?;
            let rename = next_rename(&mut events, &renamed_to).await?;
            owner
                .handle_rename(rename, |renamed| {
                    Err(format!("renamed a tab of another space: {renamed:?}"))
                })
                .await
                .map_err(|error| error.to_string())?;
            let refuse = |closed| Err(format!("closed a tab of another space: {closed:?}"));
            delete_as_owner(guild, &owner, &mut events, thread, refuse).await?;
            let tab = tab_list_result()?
                .into_iter()
                .find(|tab| tab.tab_id == foreign.tab_id.as_str())
                .ok_or("the other space's tab closed")?;
            println!(
                "real discord foreign thread: rename and delete ignored, tab label {:?}",
                tab.label
            );
            if tab.label != foreign_label {
                return Err(format!("the other space's tab is now {:?}", tab.label));
            }
            Ok(())
        }
        .await;
        reader.abort();
        result
    }

    #[tokio::test]
    #[serial]
    async fn owner_actions_on_a_thread_naming_another_spaces_tab_leave_that_tab_alone() {
        run(|guild| async move {
            let n = nonce()?;
            let home = create_fixture(
                &format!("testrun-home-{n}"),
                &format!("testrun-home-tab-{n}"),
            )
            .await?;
            let foreign = match create_fixture(
                &format!("testrun-foreign-{n}"),
                &format!("testrun-foreign-tab-{n}"),
            )
            .await
            {
                Ok(foreign) => foreign,
                Err(error) => return remove_fixture(&home).await.and(Err(error)),
            };
            let result = Box::pin(foreign_thread(&guild, &n, &home, &foreign)).await;
            let removed = remove_fixture(&home)
                .await
                .and(remove_fixture(&foreign).await);
            result.and(removed)
        })
        .await;
    }
}
