use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use twilight_model::channel::Channel;
use twilight_model::guild::audit_log::{AuditLogChange, AuditLogEntry, AuditLogEventType};
use twilight_model::id::Id;
use twilight_model::id::marker::{AuditLogEntryMarker, ChannelMarker, GuildMarker, UserMarker};

use crate::{
    ChatScope, HerdrSpace, HerdrTab, Renamed, TEST_RUN_PREFIX, format_thread_name,
    resolve_owner_deleted_tab, resolve_owner_deleted_workspace, workspace_channel_name,
};

static APPLIED_RENAMES: LazyLock<Mutex<HashMap<Id<ChannelMarker>, u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuildRename {
    Thread {
        id: Id<ChannelMarker>,
        tab_id: String,
        space_id: String,
        name: String,
    },
    Channel {
        id: Id<ChannelMarker>,
        space_id: String,
        name: String,
    },
}

impl GuildRename {
    const fn id(&self) -> Id<ChannelMarker> {
        match self {
            Self::Thread { id, .. } | Self::Channel { id, .. } => *id,
        }
    }

    fn name(&self) -> &str {
        match self {
            Self::Thread { name, .. } | Self::Channel { name, .. } => name,
        }
    }

    const fn audit_log_event(&self) -> AuditLogEventType {
        match self {
            Self::Thread { .. } => AuditLogEventType::ThreadUpdate,
            Self::Channel { .. } => AuditLogEventType::ChannelUpdate,
        }
    }
}

#[must_use]
pub fn owned_rename(channel: Channel) -> Option<GuildRename> {
    if let Some(owned) = resolve_owner_deleted_tab(channel.id) {
        return Some(GuildRename::Thread {
            id: channel.id,
            tab_id: owned.tab_id,
            space_id: owned.space_id,
            name: channel.name?,
        });
    }
    let space_id = resolve_owner_deleted_workspace(&channel)?;
    Some(GuildRename::Channel {
        id: channel.id,
        space_id,
        name: channel.name?,
    })
}

#[must_use]
pub fn herdr_rename(
    rename: &GuildRename,
    workspaces: &[HerdrSpace],
    tabs: &[HerdrTab],
) -> Option<(Renamed, bool)> {
    match rename {
        GuildRename::Thread {
            tab_id,
            space_id,
            name,
            ..
        } => {
            let tab = tabs
                .iter()
                .find(|tab| &tab.tab_id == tab_id && &tab.space_id == space_id)?;
            let workspace = workspaces
                .iter()
                .find(|workspace| workspace.space_id == tab.space_id)?;
            if format_thread_name(&tab.label, tab_id).is_ok_and(|bridge| &bridge == name) {
                return None;
            }
            let label = name
                .strip_suffix(&format!(" [{tab_id}]"))
                .unwrap_or(name)
                .to_owned();
            Some((
                Renamed::Tab {
                    tab_id: tab_id.clone(),
                    label,
                },
                workspace.label.starts_with(TEST_RUN_PREFIX)
                    || tab.label.starts_with(TEST_RUN_PREFIX),
            ))
        }
        GuildRename::Channel { space_id, name, .. } => {
            let workspace = workspaces
                .iter()
                .find(|workspace| &workspace.space_id == space_id)?;
            if workspace_channel_name(space_id, &workspace.label)
                .is_ok_and(|bridge| &bridge == name)
            {
                return None;
            }
            Some((
                Renamed::Space {
                    space_id: space_id.clone(),
                    label: name.clone(),
                },
                workspace.label.starts_with(TEST_RUN_PREFIX),
            ))
        }
    }
}

#[must_use]
fn owner_rename_audit_id(
    rename: &GuildRename,
    entries: &[AuditLogEntry],
    owner: Id<UserMarker>,
) -> Option<Id<AuditLogEntryMarker>> {
    let target = rename.id().cast();
    entries
        .iter()
        .filter(|entry| {
            entry.action_type == rename.audit_log_event()
                && entry.target_id == Some(target)
                && entry.changes.iter().any(|change| matches!(change, AuditLogChange::Name { .. }))
        })
        .max_by_key(|entry| entry.id)
        .filter(|entry| {
            entry.user_id == Some(owner)
                && entry.changes.iter().any(|change| {
                    matches!(change, AuditLogChange::Name { new: Some(new), .. } if new == rename.name())
                })
        })
        .map(|entry| entry.id)
}

pub async fn handle_guild_rename<F>(
    host: impl crate::Host,
    client: &twilight_http::Client,
    guild: Id<GuildMarker>,
    owner_id: &str,
    scope: (ChatScope, bool),
    rename: GuildRename,
    apply: F,
) -> Result<(), String>
where
    F: FnOnce(Renamed) -> Result<(), String> + Send + 'static,
{
    let layout = tokio::task::spawn_blocking(move || host.layout())
        .await
        .map_err(|error| error.to_string())??;
    let Some((renamed, test_run)) = herdr_rename(&rename, &layout.spaces, &layout.tabs) else {
        return Ok(());
    };
    let (chat_scope, ignore_test_runs) = scope;
    if (chat_scope == ChatScope::TestRuns && !test_run) || (ignore_test_runs && test_run) {
        return Ok(());
    }
    let owner = owner_id
        .parse::<Id<UserMarker>>()
        .map_err(|error| format!("DISCORD_OWNER_ID is not numeric: {error}"))?;
    let entries = client
        .audit_log(guild)
        .action_type(rename.audit_log_event())
        .await
        .map_err(|error| format!("guild audit log: {error}"))?
        .model()
        .await
        .map_err(|error| format!("guild audit log: {error}"))?
        .entries;
    let Some(audit_id) = owner_rename_audit_id(&rename, &entries, owner) else {
        return Ok(());
    };
    {
        let mut seen = APPLIED_RENAMES.lock().map_err(|error| error.to_string())?;
        let prior = seen.entry(rename.id()).or_default();
        if *prior >= audit_id.get() {
            return Ok(());
        }
        *prior = audit_id.get();
        drop(seen);
    }
    let applied = tokio::task::spawn_blocking(move || apply(renamed))
        .await
        .map_err(|error| error.to_string())?;
    match (applied, rename) {
        (Err(error), GuildRename::Thread { id, .. }) => Err(reply_failure(client, id, error).await),
        (applied, _) => applied,
    }
}

async fn reply_failure(
    client: &twilight_http::Client,
    channel: Id<ChannelMarker>,
    error: String,
) -> String {
    match client
        .create_message(channel)
        .content(&format!("refused: {error}"))
        .await
    {
        Ok(_) => error,
        Err(reply) => format!("{error}; failure reply to {channel} failed: {reply}"),
    }
}

#[cfg(test)]
mod tests {
    use twilight_model::guild::audit_log::{AuditLogChange, AuditLogEntry, AuditLogEventType};
    use twilight_model::id::Id;

    use super::{GuildRename, herdr_rename, owner_rename_audit_id};
    use crate::{HerdrSpace, HerdrTab, Renamed};

    const OWNER: u64 = 100_000_000_000_000_001;
    const THREAD: u64 = 9_201;

    fn thread(name: &str) -> GuildRename {
        GuildRename::Thread {
            id: Id::new(THREAD),
            tab_id: "tb31f6a8d07e2c4b59d0a4e8b1c73f5a96".into(),
            space_id: "sp7c2d9e04b1a64f38a5e0c9d2b7f61a3e".into(),
            name: name.to_owned(),
        }
    }

    fn channel(name: &str) -> GuildRename {
        GuildRename::Channel {
            id: Id::new(9_200),
            space_id: "sp7c2d9e04b1a64f38a5e0c9d2b7f61a3e".into(),
            name: name.to_owned(),
        }
    }

    fn tab(label: &str) -> (Renamed, bool) {
        (
            Renamed::Tab {
                tab_id: "tb31f6a8d07e2c4b59d0a4e8b1c73f5a96".into(),
                label: label.to_owned(),
            },
            true,
        )
    }

    #[test]
    fn owner_names_become_herdr_labels_and_bridge_names_are_ignored() {
        let workspaces = [HerdrSpace {
            space_id: "sp7c2d9e04b1a64f38a5e0c9d2b7f61a3e".into(),
            label: "testrun-owner-409426260".to_owned(),
        }];
        let tabs = [HerdrTab {
            tab_id: "tb31f6a8d07e2c4b59d0a4e8b1c73f5a96".into(),
            space_id: "sp7c2d9e04b1a64f38a5e0c9d2b7f61a3e".into(),
            label: "testrun-tab-409426260".to_owned(),
        }];
        let cases = [
            (
                "a thread name that keeps the tab suffix",
                thread("testrun-kept-409426260 [tb31f6a8d07e2c4b59d0a4e8b1c73f5a96]"),
                Some(tab("testrun-kept-409426260")),
            ),
            (
                "a thread name without the tab suffix",
                thread("testrun-whole-409426260"),
                Some(tab("testrun-whole-409426260")),
            ),
            (
                "the owner removes only the tab suffix",
                thread("testrun-tab-409426260"),
                Some(tab("testrun-tab-409426260")),
            ),
            (
                "the thread name the bridge sets",
                thread("testrun-tab-409426260 [tb31f6a8d07e2c4b59d0a4e8b1c73f5a96]"),
                None,
            ),
            (
                "a thread under a channel of another space",
                GuildRename::Thread {
                    id: Id::new(THREAD),
                    tab_id: "tb31f6a8d07e2c4b59d0a4e8b1c73f5a96".into(),
                    space_id: "sp0e4b7a2c9d1f63e8b5a0c7d2e9f4b61a".into(),
                    name: "testrun-moved-409426260 [tb31f6a8d07e2c4b59d0a4e8b1c73f5a96]".to_owned(),
                },
                None,
            ),
            (
                "a workspace channel name",
                channel("testrun-chan-409426260"),
                Some((
                    Renamed::Space {
                        space_id: "sp7c2d9e04b1a64f38a5e0c9d2b7f61a3e".into(),
                        label: "testrun-chan-409426260".to_owned(),
                    },
                    true,
                )),
            ),
            (
                "the channel name the bridge sets",
                channel("testrun-owner-409426260"),
                None,
            ),
        ];
        for (name, rename, expected) in cases {
            assert_eq!(
                herdr_rename(&rename, &workspaces, &tabs),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn only_an_owner_audit_entry_for_the_new_name_proves_the_rename() {
        let entry = |user: u64, target: u64, new: &str| AuditLogEntry {
            action_type: AuditLogEventType::ThreadUpdate,
            changes: vec![AuditLogChange::Name {
                new: Some(new.to_owned()),
                old: Some("testrun-tab-409426260 [tb31f6a8d07e2c4b59d0a4e8b1c73f5a96]".to_owned()),
            }],
            guild_id: None,
            id: Id::new(1),
            options: None,
            reason: None,
            target_id: Some(Id::new(target)),
            user_id: Some(Id::new(user)),
        };
        let renamed = "testrun-whole-409426260";
        let cases = [
            (
                "the owner renamed the thread",
                entry(OWNER, THREAD, renamed),
                true,
            ),
            (
                "another user renamed the thread",
                entry(OWNER + 1, THREAD, renamed),
                false,
            ),
            (
                "the owner renamed another thread",
                entry(OWNER, THREAD + 1, renamed),
                false,
            ),
            (
                "the owner set an earlier name",
                entry(OWNER, THREAD, "testrun-kept-409426260"),
                false,
            ),
        ];
        for (name, entry, expected) in cases {
            assert_eq!(
                owner_rename_audit_id(&thread(renamed), &[entry], Id::new(OWNER)).is_some(),
                expected,
                "{name}"
            );
        }

        let old = entry(OWNER, THREAD, renamed);
        let mut newer = entry(OWNER + 1, THREAD, "newer-thread-name");
        newer.id = Id::new(2);
        assert!(owner_rename_audit_id(&thread(renamed), &[newer, old], Id::new(OWNER)).is_none());
    }
}
