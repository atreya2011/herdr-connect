#[ctor::ctor]
fn install_rustls_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

mod activity;
mod broker;
mod cards;
mod chat;
mod config;
mod deletion;
mod delivery;
mod discord;
mod gateway;
mod herdr;
mod host;
mod permission;
mod positions;
mod prompting;
mod question;
mod readers;
mod registry;
mod rename;
mod rex;
mod slack;
mod topology;
mod watcher;

pub use activity::{
    ACTIVITY_KIND, ActivityFrame, ClaudeActivityRequest, PROMPT_TASK_TITLE, activity_message_text,
    activity_task_title, decode_claude_activity_request, decode_codex_activity_request,
    decode_cursor_activity_request, is_activity_message_text, prompt_activity_text,
};
pub use broker::{
    PermissionResponder, QuestionOutcome, handle_component, hook_timeout, request_decision,
    run_broker, send_activity_frame,
};
pub use cards::{
    TransitionMessage, create_transition_messages, format_thread_name, split_live_message,
};
pub use chat::{
    Ack, ActivityPlan, ActivityTask, Chat, ChatError, ChatScope, Closed, Component, Inbound,
    OwnerMessage, Renamed, TopologyClosure,
};
pub use config::{
    DiscordConfig, ENV_DISCORD_GUILD_ID, ENV_DISCORD_OWNER_ID, ENV_DISCORD_TOKEN, ENV_HOME,
    load_discord_config,
};
pub use deletion::{GuildDeletion, handle_guild_deletion};
pub use delivery::{
    OwnerIdentity, UNKNOWN_CHANNEL_DELIVERY_ERROR, UNKNOWN_WEBHOOK_DELIVERY_ERROR,
    deliver_activity_message, deliver_live_message, deliver_permission_card, deliver_question_card,
    deliver_transition_card, execute_terminal_prompt_webhook, expire_informational_card,
    fetch_owner_identity, live_message_nonce, resolve_terminal_prompt_webhook,
    transition_card_nonce, update_activity_message, update_question_card,
};
pub use discord::{
    Discord, TERMINAL_PROMPT_WEBHOOK_NAME, fetch_startup_owner_identity, sync_route,
};
pub use gateway::drive_gateway;
pub use herdr::{
    AgentSession, AgentSnapshot, ENV_HC_TERMINAL_ID, Hc, HerdrSpace, HerdrSubscription, HerdrTab,
    Layout, SESSION_LABEL, STATUS_BLOCKED, STATUS_DONE, STATUS_IDLE, STATUS_WORKING, Sent, SpaceId,
    TEST_RUN_PREFIX, TabId, TabNamingState, TerminalId, agent_read_detection, generated_tab_name,
    hc_call, herdr_app, is_numeric_label, label_terminal, layout, list_agents, retain_mirrored,
    retain_test_runs, space_close, space_list_result, space_rename, subscribe_herdr_events,
    tab_close, tab_list_result, tab_rename, topology,
};
pub use host::{Host, name_unlabeled_tabs, route_is_test_run, stop_agent};
pub use permission::{
    BrokerRequest, ClaudePermissionRequest, ClaudePermissionToolInput, Decision, DecisionBehavior,
    HookSession, Interaction, PermissionVendor, VENDOR_CLAUDE, VENDOR_CODEX, VENDOR_CURSOR,
    cursor_argv_forces_allow, decode_claude_permission_request, decode_codex_permission_request,
    decode_cursor_permission_request, encode_claude_decision, encode_codex_decision,
    encode_cursor_decision, is_cursor_agent_argv,
};
pub use positions::{Follower, LogPositions};
pub use prompting::{
    forget_departed_owner_prompt_suppressions, handle_owner_message, maintain_typing_until_settled,
    should_handle_owner_message, submit_owner_prompt, take_owner_prompt_suppression,
};
pub use question::{Answer, Question, QuestionOption, dialog_shows_question};
pub use readers::{
    AgentLog, ClaudeLiveItem, claude_continuation_parent, continued_in_session_id,
    first_claude_offset_absent_from, follow_claude_continued_log, format_detection_question,
    read_agent_log, read_claude_incremental, read_claude_live_items,
    read_claude_prompts_incremental, read_codex_incremental, read_codex_prompts_incremental,
    read_cursor_incremental, read_cursor_prompts_incremental, read_log_end,
};
pub use rename::{GuildRename, handle_guild_rename};
pub use rex::{ENV_REX_BLOCK, Rex};
pub use slack::{Slack, SlackArchive, SlackRoute, SlackSocketEvent, slack_channel_name};
pub use topology::{
    CarryOver, HerdrName, OwnedTab, TopologyCache, TopologyRoute, archived_threads, cached_route,
    channel_is_test_run, delete_tab_thread, delete_thread_created_message,
    delete_topology_absent_from_herdr, delete_workspace_channel, enable_production_topology,
    fetch_topology_lists, forget_owned, herdr_names, is_test_run_name, owned_channel_space,
    owned_thread_is_test_run, production_topology_enabled, reconcile_topology_cache,
    register_archived_tab_threads, remember_tab_threads, remember_workspace_channels,
    resolve_owner_deleted_tab, route_topology, sync_topology, topology_absent_from_herdr,
    workspace_channel_id, workspace_channel_name,
};
pub use watcher::{Transition, is_postable_transition};

pub type Bridge = Rex;

#[must_use]
pub const fn bridge() -> Bridge {
    Rex
}

#[must_use]
pub fn log_timestamp() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|error| format!("<timestamp unavailable: {error}>"))
}

#[macro_export]
macro_rules! bridge_println {
    ($($arg:tt)*) => {
        println!("{} {}", $crate::log_timestamp(), format!($($arg)*))
    };
}

#[macro_export]
macro_rules! bridge_eprintln {
    ($($arg:tt)*) => {
        eprintln!("{} {}", $crate::log_timestamp(), format!($($arg)*))
    };
}

#[cfg(test)]
mod log_timestamp_tests {
    use super::log_timestamp;

    #[test]
    fn log_timestamp_is_rfc3339_utc() {
        let stamp = log_timestamp();
        assert!(
            stamp.ends_with('Z'),
            "expected an RFC 3339 UTC ('Z') timestamp, got {stamp}"
        );
        let mut parts = stamp.splitn(2, 'T');
        let date = parts.next().expect("date component");
        assert_eq!(date.len(), 10, "expected YYYY-MM-DD, got {date}");
        assert_eq!(date.as_bytes()[4], b'-');
        assert_eq!(date.as_bytes()[7], b'-');
    }
}
