use std::collections::HashMap;
use std::future::Future;
use std::hash::BuildHasher;

use crate::herdr::{
    AgentSnapshot, HerdrTab, Layout, STATUS_BLOCKED, STATUS_WORKING, Sent, TEST_RUN_PREFIX,
    TabNamingState, tab_naming_state, tabs_needing_names,
};

pub trait Host: Clone + Send + Sync + 'static {
    type Subscription: Send;

    fn is_space_id(id: &str) -> bool;
    fn is_tab_id(id: &str) -> bool;
    fn is_terminal_id(id: &str) -> bool;
    fn short_id(id: &str) -> String;
    fn terminal_from_env() -> Result<Option<String>, String>;

    fn layout(&self) -> Result<Layout, String>;
    fn topology(&self) -> Result<(Vec<AgentSnapshot>, Layout), String>;
    fn reported_session_started_fresh(&self, _snapshot: &AgentSnapshot) -> Result<bool, String> {
        Ok(false)
    }
    fn read_screen(&self, terminal: &str) -> Result<String, String>;
    fn subscribe(&self) -> impl Future<Output = Result<Self::Subscription, String>> + Send;
    fn next_doorbell(
        subscription: &mut Self::Subscription,
    ) -> impl Future<Output = Result<(), String>> + Send;
    fn send(&self, terminal: &str, text: &str, force: bool) -> Result<Sent, String>;
    fn keys(&self, terminal: &str, keys: &[&str]) -> Result<(), String>;
    fn turn(&self, terminal: &str) -> Result<(Option<String>, u64), String>;
    fn interrupt(&self, terminal: &str) -> Result<(), String>;
    fn rename_tab(&self, tab_id: &str, label: &str) -> Result<(), String>;
    fn rename_space(&self, space_id: &str, label: &str) -> Result<(), String>;
    fn close_tab(&self, tab_id: &str) -> Result<(), String>;
    fn close_space(&self, space_id: &str) -> Result<(), String>;
    fn name_tab(&self, tab_id: &str, name: &str)
    -> impl Future<Output = Result<(), String>> + Send;
}

pub fn tabs<H: Host>(host: &H) -> Result<Vec<HerdrTab>, String> {
    host.layout().map(|layout| layout.tabs)
}

pub fn agents<H: Host>(host: &H) -> Result<Vec<AgentSnapshot>, String> {
    host.topology().map(|(agents, _)| agents)
}

pub fn route_is_test_run<H: Host>(host: &H, space_id: &str, tab_id: &str) -> Result<bool, String> {
    Ok(layout_route_is_test_run(&host.layout()?, space_id, tab_id))
}

pub fn layout_route_is_test_run(layout: &Layout, space_id: &str, tab_id: &str) -> bool {
    layout
        .spaces
        .iter()
        .any(|space| space.space_id == space_id && space.label.starts_with(TEST_RUN_PREFIX))
        || layout
            .tabs
            .iter()
            .any(|tab| tab.tab_id == tab_id && tab.label.starts_with(TEST_RUN_PREFIX))
}

pub fn stop_agent<H: Host>(host: &H, terminal_id: &str) -> Result<(), String> {
    if !agents(host)?.iter().any(|agent| {
        agent.terminal_id == terminal_id
            && matches!(agent.agent_status.as_str(), STATUS_WORKING | STATUS_BLOCKED)
    }) {
        return Ok(());
    }
    host.interrupt(terminal_id)
}

pub async fn name_unlabeled_tabs<H: Host, S: BuildHasher>(
    host: &H,
    agents: &[AgentSnapshot],
    tabs: &mut [HerdrTab],
    failed: &mut HashMap<String, TabNamingState, S>,
) -> Vec<String> {
    let mut errors = Vec::new();
    for (index, name) in tabs_needing_names(agents, tabs, failed) {
        let tab_id = tabs[index].tab_id.clone();
        let state = tab_naming_state(agents, &tabs[index]);
        match host.name_tab(&tab_id, &name).await {
            Ok(()) => {
                failed.remove(tab_id.as_str());
                tabs[index].label = name;
            }
            Err(error) => {
                failed.insert(tab_id.to_string(), state);
                errors.push(format!("naming tab {tab_id}: {error}"));
            }
        }
    }
    errors
}
