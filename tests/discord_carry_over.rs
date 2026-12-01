#[cfg(unix)]
#[path = "support/discord.rs"]
mod support;

#[cfg(unix)]
#[path = "support/herdr.rs"]
mod fixture;

#[cfg(unix)]
mod real_guild {
    use std::collections::HashSet;
    use std::sync::Arc;

    use serial_test::serial;
    use twilight_model::channel::{Channel, ChannelType};
    use twilight_model::id::{Id, marker::ChannelMarker};

    use super::fixture::{Fixture, add_tab, create_fixture, nonce, remove_fixture};
    use super::support::{Guild, cleanup, guild};
    use herdr_connect_rs::Hc;
    use herdr_connect_rs::{
        AgentSnapshot, Chat, ChatScope, Discord, archived_threads, fetch_topology_lists,
        format_thread_name, herdr_names, route_topology, space_list_result, tab_list_result,
        topology, workspace_channel_name,
    };

    type Checks = Vec<(&'static str, bool)>;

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

    fn live() -> Result<(HashSet<String>, HashSet<String>), String> {
        Ok((
            space_list_result()?
                .into_iter()
                .map(|space| space.space_id.into())
                .collect(),
            tab_list_result()?
                .into_iter()
                .map(|tab| tab.tab_id.into())
                .collect(),
        ))
    }

    async fn fetched(guild: &Guild, id: Id<ChannelMarker>) -> Result<Channel, String> {
        guild
            .client
            .channel(id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())
    }

    async fn old_thread(
        guild: &Guild,
        parent: Id<ChannelMarker>,
        name: &str,
    ) -> Result<Id<ChannelMarker>, String> {
        Ok(guild
            .client
            .create_thread(parent, name, ChannelType::PublicThread)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .id)
    }

    fn archived(channel: &Channel) -> bool {
        channel
            .thread_metadata
            .as_ref()
            .is_some_and(|metadata| metadata.archived)
    }

    struct Old {
        channel: Id<ChannelMarker>,
        first: Id<ChannelMarker>,
        second: Id<ChannelMarker>,
        unmatched: Id<ChannelMarker>,
        unmatched_name: String,
        other: Id<ChannelMarker>,
        other_topic: String,
    }

    async fn old_topology(guild: &Guild, label: &str, channel_name: &str) -> Result<Old, String> {
        let old_space = format!("wTR{}", nonce()?);
        let first_label = format!("{label}-a");
        let second_label = format!("{label}-b");
        let channel = guild
            .client
            .create_guild_channel(guild.id, channel_name)
            .topic(&format!("herdr workspace [{old_space}]"))
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .id;
        let first = old_thread(
            guild,
            channel,
            &format_thread_name(&first_label, &format!("{old_space}:t1"))?,
        )
        .await?;
        let second = old_thread(
            guild,
            channel,
            &format_thread_name(&second_label, &format!("{old_space}:t2"))?,
        )
        .await?;
        guild
            .client
            .update_thread(second)
            .archived(true)
            .await
            .map_err(|error| error.to_string())?;
        let unmatched_name = format!("{label}-gone [{old_space}:t9]");
        let unmatched = old_thread(guild, channel, &unmatched_name).await?;
        let other = super::support::channel(guild, &format!("{label}-other")).await?;
        let other_topic = format!("herdr workspace [{old_space}x]");
        guild
            .client
            .update_channel(other)
            .topic(&other_topic)
            .await
            .map_err(|error| error.to_string())?;
        Ok(Old {
            channel,
            first,
            second,
            unmatched,
            unmatched_name,
            other,
            other_topic,
        })
    }

    fn agents(fixture: &Fixture, second_tab: &str) -> Vec<AgentSnapshot> {
        [fixture.tab_id.as_str(), second_tab]
            .into_iter()
            .zip(&fixture.terminals)
            .map(|(tab, terminal)| AgentSnapshot {
                agent: None,
                terminal_id: terminal.as_str().into(),
                agent_status: "idle".to_owned(),
                tab_id: tab.into(),
                space_id: fixture.space_id.as_str().into(),
                cwd: None,
                session: None,
            })
            .collect()
    }

    async fn exercise(
        guild: &Guild,
        label: &str,
        fixture: &Fixture,
        second_tab: &str,
    ) -> Result<Checks, String> {
        let chat = discord(guild)?;
        let channel_name = workspace_channel_name(&fixture.space_id, label)?;
        let Old {
            channel,
            first,
            second,
            unmatched,
            unmatched_name,
            other,
            other_topic,
        } = old_topology(guild, label, &channel_name).await?;
        let (_, layout) = topology()?;
        let agents = agents(fixture, second_tab);
        let first_route = route_topology(&Hc, &agents, &layout.tabs, &fixture.terminals[0])?;
        let second_route = route_topology(&Hc, &agents, &layout.tabs, &fixture.terminals[1])?;
        chat.startup_sweep(vec![Ok(first_route.clone())], live)
            .await;
        let after_startup = fetched(guild, channel).await?;
        let first_seen = fetched(guild, first).await?;
        let synced_second = chat
            .sync_route(&second_route)
            .await
            .map_err(|error| error.to_string())?;
        let second_seen = fetched(guild, second).await?;
        chat.startup_sweep(
            vec![Ok(first_route.clone()), Ok(second_route.clone())],
            live,
        )
        .await;
        let unmatched_seen = fetched(guild, unmatched).await?;
        let other_seen = fetched(guild, other).await?;
        let first_again = chat
            .sync_route(&first_route)
            .await
            .map_err(|error| error.to_string())?;

        let (channels, mut threads) = fetch_topology_lists(guild.client.as_ref(), guild.id).await?;
        threads.extend(archived_threads(guild.client.as_ref(), channel).await?);
        let named_channels = channels
            .iter()
            .filter(|listed| listed.name.as_deref() == Some(channel_name.as_str()))
            .count();
        let child_threads: HashSet<_> = threads
            .iter()
            .filter(|thread| thread.parent_id == Some(channel))
            .map(|thread| thread.id)
            .collect();
        let pending: Vec<_> = herdr_names(&channels, &threads, &layout.spaces, &layout.tabs)
            .into_iter()
            .filter(|name| [channel, first, second].contains(&name.id) && !name.current)
            .collect();
        println!(
            "carry-over: topic={:?} first={:?} second={:?} archived={} unmatched={:?} channels={named_channels} threads={} pending={}",
            after_startup.topic,
            first_seen.name,
            second_seen.name,
            archived(&second_seen),
            unmatched_seen.name,
            child_threads.len(),
            pending.len(),
        );
        Ok(vec![
            (
                "startup rewrites the old channel topic to the hc space id",
                after_startup.topic.as_deref()
                    == Some(format!("herdr workspace [{}]", fixture.space_id).as_str()),
            ),
            (
                "startup renames the matching old thread to the hc tab id",
                first_seen.name.as_deref() == Some(first_route.thread_name.as_str()),
            ),
            (
                "a later sync adopts and unarchives the matching archived old thread",
                synced_second == second
                    && second_seen.name.as_deref() == Some(second_route.thread_name.as_str())
                    && !archived(&second_seen),
            ),
            (
                "an old thread that matches no hc tab keeps its name",
                unmatched_seen.name.as_deref() == Some(unmatched_name.as_str()),
            ),
            (
                "an old channel that matches no hc space keeps its topic",
                other_seen.topic.as_deref() == Some(other_topic.as_str()),
            ),
            (
                "carry-over creates no channel or thread",
                first_again == first
                    && named_channels == 1
                    && child_threads == HashSet::from([first, second, unmatched]),
            ),
            (
                "name reconciliation has nothing left to rename",
                pending.is_empty(),
            ),
        ])
    }

    #[tokio::test]
    #[serial]
    async fn startup_and_later_syncs_carry_old_format_topology_over() {
        let Some(guild) = guild() else {
            eprintln!("skipped: Discord real-guild environment is not configured");
            return;
        };
        assert_eq!(
            cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        let label = format!("testrun-carry-{}", nonce().unwrap());
        let mut fixture = create_fixture(&label, &format!("{label}-a")).await.unwrap();
        let added = add_tab(&mut fixture, &format!("{label}-b")).await;
        let result = match added {
            Ok(second_tab) => exercise(&guild, &label, &fixture, &second_tab).await,
            Err(error) => Err(error),
        };
        let left = cleanup(&guild).await.unwrap();
        remove_fixture(&fixture).await.unwrap();
        assert_eq!(left, 0, "named zero-leftover check");
        for (name, passed) in result.unwrap() {
            assert!(passed, "{name}");
        }
    }
}
