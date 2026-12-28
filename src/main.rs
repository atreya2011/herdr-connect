use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{IsTerminal as _, Write as _};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use base64::{Engine, engine::general_purpose::STANDARD};
use notify::Watcher;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use twilight_http::Client;
use twilight_model::id::{Id, marker::GuildMarker};

use herdr_connect_rs::{
    ACTIVITY_KIND, ActivityFrame, ActivityPlan, activity_message_text, bridge_eprintln,
    bridge_println, decode_claude_activity_request, decode_codex_activity_request,
    decode_cursor_activity_request, prompt_activity_text, send_activity_frame,
};
use herdr_connect_rs::{
    AgentLog, AgentSession, AgentSnapshot, Bridge, CarryOver, Chat, ChatError, ChatScope,
    ClaudeLiveItem, Discord, ENV_DISCORD_GUILD_ID, ENV_DISCORD_OWNER_ID, ENV_DISCORD_TOKEN,
    ENV_HOME, Follower, HerdrSpace, HerdrTab, Host, Layout, LogPositions, OwnerIdentity, Question,
    STATUS_BLOCKED, STATUS_DONE, STATUS_IDLE, STATUS_WORKING, Slack, SpaceId, TEST_RUN_PREFIX,
    TabId, TabNamingState, TerminalId, TopologyCache, TopologyClosure, TopologyRoute, Transition,
    TransitionMessage, bridge, claude_continuation_parent, continued_in_session_id,
    create_transition_messages, dialog_shows_question, drive_gateway, fetch_startup_owner_identity,
    first_claude_offset_absent_from, follow_claude_continued_log,
    forget_departed_owner_prompt_suppressions, format_detection_question, hook_timeout,
    is_postable_transition, live_message_nonce, load_discord_config, name_unlabeled_tabs,
    read_agent_log, read_claude_incremental, read_claude_live_items,
    read_claude_prompts_incremental, read_codex_incremental, read_codex_prompts_incremental,
    read_cursor_incremental, read_cursor_prompts_incremental, read_log_end, retain_mirrored,
    retain_test_runs, route_topology, split_live_message, take_owner_prompt_suppression,
    transition_card_nonce,
};
use herdr_connect_rs::{
    BrokerRequest, Decision, HookSession, Interaction, PermissionResponder, PermissionVendor,
    VENDOR_CLAUDE, VENDOR_CODEX, VENDOR_CURSOR, cursor_argv_forces_allow,
    decode_claude_permission_request, decode_codex_permission_request,
    decode_cursor_permission_request, encode_claude_decision, encode_codex_decision,
    encode_cursor_decision, is_cursor_agent_argv, request_decision,
    run_broker as run_permission_broker,
};

type ChatConnection<C> = (Arc<C>, Arc<PermissionResponder<C>>, OwnerIdentity);
type GatewayTask = tokio::task::JoinHandle<Result<(), String>>;
type BrokerTask = tokio::task::JoinHandle<Result<(), String>>;

struct InformationalCard<C: Chat> {
    channel: C::Route,
    messages: Vec<C::Message>,
}

struct LiveWatch {
    _watcher: notify::RecommendedWatcher,
    path: PathBuf,
    follower: Follower,
    route: TopologyRoute,
    reply_resume: Option<(Follower, usize)>,
    retry_at: Option<tokio::time::Instant>,
    retry_delay: Duration,
}

struct BridgeState<C: Chat> {
    previous: HashMap<String, String>,
    state_change_sequences: HashMap<String, u64>,
    informational_cards: HashMap<String, InformationalCard<C>>,
    live_watches: HashMap<String, LiveWatch>,
    live_tx: Option<tokio::sync::mpsc::UnboundedSender<String>>,
    live_errors_reported: HashSet<(String, String)>,
    failed_tab_names: HashMap<String, TabNamingState>,
    activity_messages: HashMap<String, ActivityMessage<C>>,
    activity_eligible_panes: HashSet<String>,
    terminal_tabs: HashMap<String, (SpaceId, TabId)>,
    terminal_prompt_positions: HashMap<String, (PathBuf, Follower, Follower)>,
    awaiting_first_log: HashMap<String, String>,
    seen_without_session: HashMap<String, SystemTime>,
    session_less_terminals: HashSet<String>,
    ignore_test_runs: bool,
    mirrored_topology: MirroredTopology,
    saved_positions: Option<LogPositions>,
}

impl<C: Chat> Default for BridgeState<C> {
    fn default() -> Self {
        Self {
            previous: HashMap::new(),
            state_change_sequences: HashMap::new(),
            informational_cards: HashMap::new(),
            live_watches: HashMap::new(),
            live_tx: None,
            live_errors_reported: HashSet::new(),
            failed_tab_names: HashMap::new(),
            activity_messages: HashMap::new(),
            activity_eligible_panes: HashSet::new(),
            terminal_tabs: HashMap::new(),
            terminal_prompt_positions: HashMap::new(),
            awaiting_first_log: HashMap::new(),
            seen_without_session: HashMap::new(),
            session_less_terminals: HashSet::new(),
            ignore_test_runs: false,
            mirrored_topology: MirroredTopology::default(),
            saved_positions: None,
        }
    }
}

struct ActivityMessage<C: Chat> {
    channel: C::Route,
    message: C::Message,
    text: String,
    plan: ActivityPlan,
}

fn save_log_positions<C: Chat>(state: &mut BridgeState<C>) -> Result<(), String> {
    let Some(saved) = state.saved_positions.as_mut() else {
        return Ok(());
    };
    saved.save(
        state
            .terminal_prompt_positions
            .iter()
            .map(|(terminal, (path, prompt, live))| {
                let live = state
                    .live_watches
                    .get(terminal)
                    .filter(|watch| watch.path == *path)
                    .map_or(*live, |watch| watch.follower);
                (path.clone(), *prompt, live)
            }),
    )
}

struct BlockedCardContext<'a, C: Chat> {
    responder: &'a PermissionResponder<C>,
    route: &'a TopologyRoute,
    snapshot: &'a AgentSnapshot,
    session: &'a AgentSession,
    terminal: &'a str,
    from_status: &'a str,
    state_change_seq: Option<u64>,
    informational_cards: &'a mut HashMap<String, InformationalCard<C>>,
}

const LIVE_REPLY_RETRY_INITIAL: Duration = Duration::from_secs(2);
const LIVE_REPLY_RETRY_MAX: Duration = Duration::from_secs(60);
const SUBSCRIBE_RETRY_INITIAL: Duration = Duration::from_millis(250);
const SUBSCRIBE_RETRY_MAX: Duration = Duration::from_secs(30);

#[must_use]
fn vendor_is_supported(agent: Option<&str>) -> bool {
    matches!(agent, Some(VENDOR_CLAUDE | VENDOR_CODEX))
}

async fn wait_for_gateway<C: Chat>(gateway: &mut GatewayTask) -> Result<(), String> {
    gateway
        .await
        .map_err(|error| format!("{} gateway task failed: {error}", C::NAME))?
}

async fn wait_for_broker(broker: Option<&mut BrokerTask>) -> Result<(), String> {
    match broker {
        Some(broker) => broker
            .await
            .map_err(|error| format!("permission broker task failed: {error}"))?,
        None => std::future::pending().await,
    }
}

async fn handle_blocked_card<C: Chat>(context: BlockedCardContext<'_, C>) {
    let BlockedCardContext {
        responder,
        route,
        snapshot,
        session,
        terminal,
        from_status,
        state_change_seq,
        informational_cards,
    } = context;
    let supported_broker_pending = vendor_is_supported(snapshot.agent.as_deref())
        && responder.has_pending_session(&session.value);
    if supported_broker_pending {
        return;
    }
    let detection = (snapshot.agent.as_deref() == Some(VENDOR_CLAUDE))
        .then(|| responder.chat().host().read_screen(&route.pane_id).ok())
        .flatten();
    let question = shown_question(
        detection.as_deref(),
        state_change_seq.is_some(),
        || responder.chat().host().read_screen(&snapshot.terminal_id),
        || pending_questions(snapshot, session),
    )
    .await;
    if question.is_none() && state_change_seq.is_none() {
        return;
    }
    let target = match responder.chat().sync_route(route).await {
        Ok(target) => target,
        Err(error) => {
            bridge_eprintln!("{error}");
            return;
        }
    };
    if let Some((questions, index)) = question {
        match responder
            .deliver_question_card(&target, &route.pane_id, questions, index)
            .await
        {
            Ok(message) => {
                informational_cards.insert(
                    terminal.to_owned(),
                    InformationalCard {
                        channel: target,
                        messages: vec![message],
                    },
                );
            }
            Err(error) => bridge_eprintln!("{} delivery error: {error}", C::NAME),
        }
        return;
    }
    let Some(state_change_seq) = state_change_seq else {
        return;
    };
    let detection_question = detection.as_deref().and_then(format_detection_question);
    let capture = detection_question.map_or_else(
        || capture_for_blocked(snapshot, session),
        |question| AgentLog {
            message: question.clone(),
            question: Some(question),
            pending_questions: Vec::new(),
            failure: None,
        },
    );
    let transition = Transition {
        from: from_status.to_owned(),
        to: STATUS_BLOCKED.to_owned(),
        terminal_id: terminal.to_owned(),
    };
    let messages = create_transition_messages(&transition, &capture, responder.chat().owner_id());
    deliver_blocked_messages(
        responder.chat().as_ref(),
        target,
        terminal,
        state_change_seq,
        &messages,
        informational_cards,
    )
    .await;
}

const PENDING_QUESTION_WAIT: Duration = Duration::from_secs(3);
const PENDING_QUESTION_POLL: Duration = Duration::from_millis(500);

async fn shown_question(
    detection: Option<&str>,
    wait_for_pending: bool,
    read_screen: impl Fn() -> Result<String, String>,
    pending_questions: impl Fn() -> Result<Vec<Question>, String>,
) -> Option<(Vec<Question>, usize)> {
    let mut detection = detection?.to_owned();
    let question_dialog = |text: &str| {
        format_detection_question(text).is_some_and(|dialog| dialog.contains("Type something"))
    };
    let deadline = tokio::time::Instant::now() + PENDING_QUESTION_WAIT;
    let mut last_error = None;
    loop {
        if question_dialog(&detection) {
            match pending_questions() {
                Ok(questions) => {
                    last_error = None;
                    if let Some(index) = questions
                        .iter()
                        .position(|question| dialog_shows_question(&detection, question))
                    {
                        return Some((questions, index));
                    }
                }
                Err(error) => last_error = Some(error),
            }
        }
        if !wait_for_pending || tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(PENDING_QUESTION_POLL).await;
        match read_screen() {
            Ok(current) => detection = current,
            Err(error) => {
                last_error = Some(error);
                break;
            }
        }
    }
    if let Some(error) = last_error {
        bridge_eprintln!("agent blocked-context capture error: {error}");
    }
    None
}

fn pending_questions(
    snapshot: &AgentSnapshot,
    session: &AgentSession,
) -> Result<Vec<Question>, String> {
    let home = std::env::var_os(ENV_HOME).ok_or("HOME is not configured")?;
    capture_for_with_search_root(snapshot, session, Path::new(&home))
        .map(|capture| capture.pending_questions)
}

async fn deliver_blocked_messages<C: Chat>(
    chat: &C,
    target: C::Route,
    terminal: &str,
    state_change_seq: u64,
    messages: &[TransitionMessage],
    informational_cards: &mut HashMap<String, InformationalCard<C>>,
) {
    let mut posted = Vec::with_capacity(messages.len());
    for (index, message) in messages.iter().enumerate() {
        let nonce = transition_card_nonce(terminal, state_change_seq, index);
        match chat.post_transition_card(&target, message, &nonce).await {
            Ok(id) => posted.push(id),
            Err(error) => {
                bridge_eprintln!("{} delivery error: {error}", C::NAME);
                break;
            }
        }
    }
    if !posted.is_empty() {
        informational_cards.insert(
            terminal.to_owned(),
            InformationalCard {
                channel: target,
                messages: posted,
            },
        );
    }
}

async fn expire_blocked_card<C: Chat>(
    discord: &ChatConnection<C>,
    terminal: &str,
    informational_cards: &mut HashMap<String, InformationalCard<C>>,
) {
    if let Some(card) = informational_cards.get_mut(terminal) {
        expire_card_parts(discord, terminal, card).await;
        if card.messages.is_empty() {
            informational_cards.remove(terminal);
        }
    }
}

async fn expire_card_parts<C: Chat>(
    discord: &ChatConnection<C>,
    terminal: &str,
    card: &mut InformationalCard<C>,
) {
    let (_, responder, _) = discord;
    for message in std::mem::take(&mut card.messages) {
        responder.forget_question_card(&message);
        if let Err(error) = responder
            .chat()
            .expire_card(
                &card.channel,
                &message,
                "resolved: agent terminal left blocked",
            )
            .await
        {
            bridge_eprintln!(
                "{} blocked-card expiry error for {terminal}: {error}",
                C::NAME
            );
            card.messages.push(message);
        }
    }
}

fn update_activity_eligibility<C: Chat>(
    state: &mut BridgeState<C>,
    snapshot: &AgentSnapshot,
    status: &str,
) {
    let pane_id = snapshot.terminal_id.as_str();
    if status == STATUS_WORKING && snapshot.session.is_some() {
        state.activity_eligible_panes.insert(pane_id.to_owned());
    } else {
        state.activity_eligible_panes.remove(pane_id);
    }
}

async fn maybe_sync_fresh_session_topology<C: Chat>(
    snapshot: &AgentSnapshot,
    agents: &[AgentSnapshot],
    spaces: &[HerdrSpace],
    tabs: &[HerdrTab],
    discord: &ChatConnection<C>,
    state: &mut BridgeState<C>,
) {
    let terminal = snapshot.terminal_id.as_str();
    if snapshot.session.is_none() {
        state.session_less_terminals.insert(terminal.to_owned());
        return;
    }
    let was_session_less = state.session_less_terminals.remove(terminal);
    if state.previous.contains_key(terminal)
        && !(was_session_less
            && matches!(snapshot.agent_status.as_str(), STATUS_IDLE | STATUS_DONE))
    {
        return;
    }
    let route = match route_topology(spaces, agents, tabs, &snapshot.terminal_id) {
        Ok(route) => route,
        Err(error) => {
            if state
                .live_errors_reported
                .insert((snapshot.terminal_id.to_string(), error.clone()))
            {
                bridge_eprintln!("topology route error for {}: {error}", snapshot.terminal_id);
            }
            return;
        }
    };
    let (_, responder, _) = discord;
    if let Err(error) = responder.chat().sync_route(&route).await {
        bridge_eprintln!("{error}");
    }
}

fn tab_is_working(agents: &[AgentSnapshot], tab_id: &str) -> bool {
    agents
        .iter()
        .any(|agent| agent.tab_id == tab_id && agent.agent_status == STATUS_WORKING)
}

#[cfg(test)]
async fn process_snapshot<C: Chat>(
    snapshot: &AgentSnapshot,
    agents: &[AgentSnapshot],
    tabs: &[HerdrTab],
    discord: &ChatConnection<C>,
    state: &mut BridgeState<C>,
) {
    match discord
        .0
        .accepts_herdr_route(&snapshot.space_id, &snapshot.tab_id)
        .await
    {
        Ok(true) => match discord.0.host().layout() {
            Ok(layout) => {
                process_scoped_snapshot(snapshot, agents, &layout.spaces, tabs, discord, state)
                    .await;
            }
            Err(error) => bridge_eprintln!("herdr snapshot layout error: {error}"),
        },
        Ok(false) => {}
        Err(error) => bridge_eprintln!("herdr snapshot scope error: {error}"),
    }
}

async fn process_scoped_snapshot<C: Chat>(
    snapshot: &AgentSnapshot,
    agents: &[AgentSnapshot],
    spaces: &[HerdrSpace],
    tabs: &[HerdrTab],
    discord: &ChatConnection<C>,
    state: &mut BridgeState<C>,
) {
    let (terminal, status) = (
        snapshot.terminal_id.to_string(),
        snapshot.agent_status.clone(),
    );
    update_activity_eligibility(state, snapshot, &status);
    state.terminal_tabs.insert(
        terminal.clone(),
        (snapshot.space_id.clone(), snapshot.tab_id.clone()),
    );
    maybe_establish_terminal_prompt_baseline(snapshot, state, discord.0.host());
    ensure_live_watch_started(discord, snapshot, agents, spaces, tabs, state).await;
    maybe_sync_fresh_session_topology(snapshot, agents, spaces, tabs, discord, state).await;
    if let Some(watch) = state.live_watches.get(&terminal)
        && let Err(error) = discord
            .0
            .agent_status(&watch.route, tab_is_working(agents, &snapshot.tab_id))
            .await
    {
        bridge_eprintln!("agent status error: {error}");
    }
    if status == STATUS_BLOCKED
        && snapshot.agent.as_deref() == Some(VENDOR_CLAUDE)
        && !state.informational_cards.contains_key(&terminal)
        && state
            .previous
            .get(&terminal)
            .is_some_and(|previous| previous == STATUS_BLOCKED)
        && let Some(session) = snapshot.session.as_ref()
        && let Some(watch) = state.live_watches.get(&terminal)
    {
        let route = watch.route.clone();
        handle_blocked_card(BlockedCardContext {
            responder: discord.1.as_ref(),
            route: &route,
            snapshot,
            session,
            terminal: &terminal,
            from_status: STATUS_BLOCKED,
            state_change_seq: None,
            informational_cards: &mut state.informational_cards,
        })
        .await;
    }
    if let Some(old) = state.previous.get(&terminal).cloned()
        && old != status
    {
        let seq = next_state_change_sequence(&mut state.state_change_sequences, &terminal);
        let leaving_blocked = old == STATUS_BLOCKED && status != STATUS_BLOCKED;
        let leaving_turn_end = matches!(old.as_str(), STATUS_IDLE | STATUS_DONE);
        let transition = Transition {
            from: old,
            to: status.clone(),
            terminal_id: terminal.clone(),
        };
        if leaving_blocked {
            expire_blocked_card(discord, &terminal, &mut state.informational_cards).await;
        }
        deliver_transition_if_postable(
            PostableTransitionContext {
                snapshot,
                agents,
                spaces,
                tabs,
                discord,
                terminal: &terminal,
                transition: &transition,
                state_change_seq: seq,
            },
            state,
        )
        .await;
        if matches!(status.as_str(), STATUS_IDLE | STATUS_DONE)
            || (status == STATUS_WORKING && !leaving_turn_end)
        {
            delete_activity_message(discord, state, &snapshot.terminal_id).await;
        }
    }
    state.previous.insert(terminal, status);
}

struct PostableTransitionContext<'a, C: Chat> {
    snapshot: &'a AgentSnapshot,
    agents: &'a [AgentSnapshot],
    spaces: &'a [HerdrSpace],
    tabs: &'a [HerdrTab],
    discord: &'a ChatConnection<C>,
    terminal: &'a str,
    transition: &'a Transition,
    state_change_seq: u64,
}

async fn deliver_postable_transition<C: Chat>(
    context: PostableTransitionContext<'_, C>,
    state: &mut BridgeState<C>,
) {
    let PostableTransitionContext {
        snapshot,
        agents,
        spaces,
        tabs,
        discord,
        terminal,
        transition,
        state_change_seq,
    } = context;
    let Some(session) = snapshot.session.as_ref() else {
        bridge_println!("{terminal}: no reported session, not mirrored");
        return;
    };
    let route = match route_topology(spaces, agents, tabs, terminal) {
        Ok(route) => route,
        Err(error) => {
            bridge_eprintln!("{error}");
            return;
        }
    };
    let (_, responder, _) = discord;
    handle_blocked_card(BlockedCardContext {
        responder: responder.as_ref(),
        route: &route,
        snapshot,
        session,
        terminal,
        from_status: &transition.from,
        state_change_seq: Some(state_change_seq),
        informational_cards: &mut state.informational_cards,
    })
    .await;
}

async fn deliver_transition_if_postable<C: Chat>(
    context: PostableTransitionContext<'_, C>,
    state: &mut BridgeState<C>,
) {
    if is_postable_transition(context.transition) {
        deliver_postable_transition(context, state).await;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SessionPathError {
    NotFoundYet(String),
    Permanent(String),
}

impl std::fmt::Display for SessionPathError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFoundYet(message) | Self::Permanent(message) => write!(formatter, "{message}"),
        }
    }
}

fn capture_for_with_search_root(
    snapshot: &AgentSnapshot,
    session: &AgentSession,
    search_root: &Path,
) -> Result<AgentLog, String> {
    let path =
        resolve_session_path(search_root, snapshot, session).map_err(|error| error.to_string())?;
    read_agent_log(session, &path)
}

fn resolve_session_path(
    search_root: &Path,
    snapshot: &AgentSnapshot,
    session: &AgentSession,
) -> Result<PathBuf, SessionPathError> {
    match session.agent.as_str() {
        VENDOR_CLAUDE => resolve_claude_session_path(search_root, snapshot, session),
        VENDOR_CODEX => {
            let roots = read_directories(search_root, "Codex home directory")?
                .into_iter()
                .filter(|path| {
                    path.file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| name == ".codex" || name.starts_with(".codex-"))
                })
                .collect::<Vec<_>>();
            if roots.is_empty() {
                return Err(SessionPathError::Permanent(format!(
                    "no Codex home (.codex or .codex-*) under {}",
                    search_root.display()
                )));
            }
            let mut candidates = Vec::new();
            for root in roots {
                collect_matching_paths(
                    &root.join("sessions"),
                    &session.value,
                    &|path| {
                        path.file_name()
                            .and_then(|name| name.to_str())
                            .is_some_and(|name| {
                                name.starts_with("rollout-")
                                    && Path::new(name)
                                        .extension()
                                        .and_then(|extension| extension.to_str())
                                        .is_some_and(|extension| {
                                            extension.eq_ignore_ascii_case("jsonl")
                                        })
                            })
                    },
                    &mut candidates,
                )?;
            }
            candidates
                .into_iter()
                .max_by(|left, right| left.file_name().cmp(&right.file_name()))
                .ok_or_else(|| {
                    SessionPathError::NotFoundYet("codex session log was not found".to_owned())
                })
        }
        VENDOR_CURSOR => {
            let chats = search_root.join(".cursor/chats");
            let mut candidates = Vec::new();
            for workspace in read_directories(&chats, "Cursor chat directory")? {
                let store = workspace.join(&session.value).join("store.db");
                if store.is_file() {
                    candidates.push(store);
                }
            }
            unique_existing_path(&candidates, "Cursor session store")
        }
        agent => Err(SessionPathError::Permanent(format!(
            "unsupported vendor session agent: {agent}"
        ))),
    }
}

fn resolve_claude_session_path(
    search_root: &Path,
    snapshot: &AgentSnapshot,
    session: &AgentSession,
) -> Result<PathBuf, SessionPathError> {
    let filename = format!("{}.jsonl", session.value);
    let roots = claude_config_roots(search_root)?;
    let mut candidates = Vec::new();
    for root in &roots {
        collect_matching_paths(
            &root.join("projects"),
            &session.value,
            &|path| path.file_name().and_then(|name| name.to_str()) == Some(filename.as_str()),
            &mut candidates,
        )?;
    }
    let unique = dedupe_hard_links(&candidates)?;
    let found = match unique.as_slice() {
        [path] => path.clone(),
        [] => {
            return Err(SessionPathError::NotFoundYet(
                "claude session log was not found".to_owned(),
            ));
        }
        many => {
            let cwd_hits = snapshot
                .cwd
                .as_deref()
                .filter(|cwd| !cwd.trim().is_empty())
                .map(|cwd| {
                    let relative = claude_log_under_root(cwd, session);
                    many.iter()
                        .filter(|path| path.ends_with(&relative))
                        .cloned()
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            if cwd_hits.is_empty() {
                return Err(SessionPathError::Permanent(
                    "multiple claude session logs were found".to_owned(),
                ));
            }
            unique_existing_path(&cwd_hits, "claude session log")?
        }
    };
    newest_claude_log(found)
}

fn newest_claude_log(path: PathBuf) -> Result<PathBuf, SessionPathError> {
    follow_claude_continued_log(path)
        .map(|(newest, _)| newest)
        .map_err(SessionPathError::Permanent)
}

fn claude_log_under_root(cwd: &str, session: &AgentSession) -> PathBuf {
    let cwd_slug = cwd
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character
            } else {
                '-'
            }
        })
        .collect::<String>();
    Path::new("projects")
        .join(cwd_slug)
        .join(format!("{}.jsonl", session.value))
}

fn claude_config_roots(search_root: &Path) -> Result<Vec<PathBuf>, SessionPathError> {
    let mut roots = read_entries(search_root, "Claude config directory")?
        .into_iter()
        .map(|entry| entry.path())
        .filter(|path| {
            path.is_dir()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name == ".claude" || name.starts_with(".claude-"))
                && path.join("projects").is_dir()
        })
        .collect::<Vec<_>>();
    roots.sort();
    Ok(roots)
}

fn dedupe_hard_links(candidates: &[PathBuf]) -> Result<Vec<PathBuf>, SessionPathError> {
    let mut seen = HashSet::new();
    let mut unique = Vec::new();
    for path in candidates {
        let metadata = fs::metadata(path)
            .map_err(|error| SessionPathError::Permanent(format!("{}: {error}", path.display())))?;
        if seen.insert((metadata.dev(), metadata.ino())) {
            unique.push(path.clone());
        }
    }
    Ok(unique)
}

fn unique_existing_path(
    candidates: &[PathBuf],
    description: &str,
) -> Result<PathBuf, SessionPathError> {
    match dedupe_hard_links(candidates)?.as_slice() {
        [path] => Ok(path.clone()),
        [] => Err(SessionPathError::NotFoundYet(format!(
            "{description} was not found"
        ))),
        _ => Err(SessionPathError::Permanent(format!(
            "multiple {description}s were found"
        ))),
    }
}

fn collect_matching_paths(
    directory: &Path,
    session_id: &str,
    matches: &impl Fn(&Path) -> bool,
    candidates: &mut Vec<PathBuf>,
) -> Result<(), SessionPathError> {
    for entry in read_entries(directory, "session search directory")? {
        let path = entry.path();
        if path.is_dir() {
            collect_matching_paths(&path, session_id, matches, candidates)?;
        } else if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.contains(session_id))
            && matches(&path)
        {
            candidates.push(path);
        }
    }
    Ok(())
}

fn read_directories(root: &Path, description: &str) -> Result<Vec<PathBuf>, SessionPathError> {
    Ok(read_entries(root, description)?
        .into_iter()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect())
}

fn read_entries(
    directory: &Path,
    description: &str,
) -> Result<Vec<fs::DirEntry>, SessionPathError> {
    let classify = |error: std::io::Error| {
        SessionPathError::Permanent(format!(
            "failed to read {description} {}: {error}",
            directory.display()
        ))
    };
    fs::read_dir(directory)
        .map_err(classify)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(classify)
}

fn live_log_path(
    snapshot: &AgentSnapshot,
    session: &AgentSession,
) -> Result<Option<PathBuf>, String> {
    let home = std::env::var_os(ENV_HOME).ok_or_else(|| "HOME is not configured".to_owned())?;
    match resolve_session_path(Path::new(&home), snapshot, session) {
        Ok(path) => Ok(Some(path)),
        Err(SessionPathError::NotFoundYet(_)) => Ok(None),
        Err(SessionPathError::Permanent(message)) => Err(message),
    }
}

fn start_notify_watcher(
    follower: Follower,
    path: &Path,
    terminal: String,
    tx: tokio::sync::mpsc::UnboundedSender<String>,
) -> Result<notify::RecommendedWatcher, String> {
    let mut watcher =
        notify::recommended_watcher(move |result: notify::Result<notify::Event>| match result {
            Ok(event)
                if matches!(
                    event.kind,
                    notify::EventKind::Modify(_) | notify::EventKind::Create(_)
                ) =>
            {
                let _ = tx.send(terminal.clone());
            }
            Ok(_) => {}
            Err(error) => bridge_eprintln!("live capture watch error for {terminal}: {error}"),
        })
        .map_err(|error| error.to_string())?;
    let target = if matches!(follower, Follower::Cursor(_)) {
        path.parent()
            .ok_or_else(|| format!("cursor store {} has no parent", path.display()))?
    } else {
        path
    };
    watcher
        .watch(target, notify::RecursiveMode::NonRecursive)
        .map_err(|error| error.to_string())?;
    Ok(watcher)
}

fn initial_live_position(start: Follower, path: &Path) -> Result<Follower, String> {
    match start {
        Follower::Claude(_) => read_log_end(path).map(Follower::Claude),
        Follower::Codex(_) => read_log_end(path).map(Follower::Codex),
        Follower::Cursor(rowid) => {
            read_cursor_incremental(path, rowid).map(|(_, end)| Follower::Cursor(end))
        }
    }
}

type FollowedTexts = (Vec<(String, Follower)>, Follower);

fn followed_texts(
    (texts, end): (Vec<(String, u64)>, u64),
    follower: fn(u64) -> Follower,
) -> FollowedTexts {
    let texts = texts
        .into_iter()
        .map(|(text, end)| (text, follower(end)))
        .collect();
    (texts, follower(end))
}

fn read_new_terminal_prompts(path: &Path, position: Follower) -> Result<FollowedTexts, String> {
    match position {
        Follower::Claude(offset) => read_claude_prompts_incremental(path, offset)
            .map(|read| followed_texts(read, Follower::Claude)),
        Follower::Codex(offset) => read_codex_prompts_incremental(path, offset)
            .map(|read| followed_texts(read, Follower::Codex)),
        Follower::Cursor(last_rowid) => {
            let (prompts, new_rowid) = read_cursor_prompts_incremental(path, last_rowid)?;
            let prompts = prompts
                .into_iter()
                .map(|(text, rowid)| (text, Follower::Cursor(rowid)))
                .collect();
            Ok((prompts, Follower::Cursor(new_rowid)))
        }
    }
}

async fn ensure_live_watch_started<C: Chat>(
    discord: &ChatConnection<C>,
    snapshot: &AgentSnapshot,
    agents: &[AgentSnapshot],
    spaces: &[HerdrSpace],
    tabs: &[HerdrTab],
    state: &mut BridgeState<C>,
) {
    let terminal = snapshot.terminal_id.to_string();
    let Some(session) = snapshot.session.clone() else {
        return;
    };
    if !matches!(
        session.agent.as_str(),
        VENDOR_CLAUDE | VENDOR_CODEX | VENDOR_CURSOR
    ) {
        return;
    }
    let Some((path, _prompt_position, live_position)) =
        state.terminal_prompt_positions.get(&terminal).cloned()
    else {
        return;
    };
    let route = match route_topology(spaces, agents, tabs, &terminal) {
        Ok(route) => route,
        Err(error) => {
            if state
                .live_errors_reported
                .insert((terminal.clone(), error.clone()))
            {
                bridge_eprintln!("topology route error for {terminal}: {error}");
            }
            return;
        }
    };
    if let Some(watch) = state.live_watches.get_mut(&terminal)
        && watch.path == path
    {
        watch.route = route;
        return;
    }
    let Some(live_tx) = state.live_tx.clone() else {
        return;
    };
    let watcher = match start_notify_watcher(live_position, &path, terminal.clone(), live_tx) {
        Ok(watcher) => watcher,
        Err(error) => {
            bridge_eprintln!("live capture watch error for {terminal}: {error}");
            return;
        }
    };
    state.live_watches.insert(
        terminal.clone(),
        LiveWatch {
            _watcher: watcher,
            path,
            follower: live_position,
            route,
            reply_resume: None,
            retry_at: None,
            retry_delay: LIVE_REPLY_RETRY_INITIAL,
        },
    );
    let _more = poll_live_event(discord, &terminal, state).await;
}

fn read_new_live_texts(path: &Path, position: Follower) -> Result<FollowedTexts, String> {
    match position {
        Follower::Claude(offset) => {
            read_claude_incremental(path, offset).map(|read| followed_texts(read, Follower::Claude))
        }
        Follower::Codex(offset) => {
            read_codex_incremental(path, offset).map(|read| followed_texts(read, Follower::Codex))
        }
        Follower::Cursor(rowid) => {
            let (texts, new_rowid) = read_cursor_incremental(path, rowid)?;
            let texts = texts
                .into_iter()
                .map(|(text, end)| (text, Follower::Cursor(end)))
                .collect();
            Ok((texts, Follower::Cursor(new_rowid)))
        }
    }
}

async fn mirror_one_terminal_prompt<C: Chat>(
    chat: &C,
    parent: &C::Route,
    thread: &C::Route,
    identity: &OwnerIdentity,
    content: &str,
) -> Result<(), ChatError> {
    for part in split_live_message(content) {
        chat.post_as_owner(parent, thread, identity, &part).await?;
    }
    Ok(())
}

fn maybe_establish_terminal_prompt_baseline<C: Chat>(
    snapshot: &AgentSnapshot,
    state: &mut BridgeState<C>,
    host: &impl Host,
) {
    let terminal = &snapshot.terminal_id.to_string();
    let Some(session) = snapshot.session.as_ref() else {
        if snapshot.agent.is_some() {
            state
                .seen_without_session
                .entry(terminal.clone())
                .or_insert_with(SystemTime::now);
        } else {
            state.seen_without_session.remove(terminal);
        }
        return;
    };
    let zero = match session.agent.as_str() {
        VENDOR_CLAUDE => Follower::Claude(0),
        VENDOR_CODEX => Follower::Codex(0),
        VENDOR_CURSOR => Follower::Cursor(0),
        _ => return,
    };
    if follows_claude_session_log(&state.terminal_prompt_positions, snapshot, session) {
        state.seen_without_session.remove(terminal);
        return;
    }
    let path = match live_log_path(snapshot, session) {
        Ok(Some(path)) => path,
        Ok(None) => {
            state
                .awaiting_first_log
                .insert(terminal.clone(), session.value.clone());
            return;
        }
        Err(error) => {
            bridge_eprintln!("terminal prompt baseline error for {terminal}: {error}");
            return;
        }
    };
    if state
        .terminal_prompt_positions
        .get(terminal)
        .is_some_and(|(existing_path, _, _)| existing_path == &path)
    {
        state.seen_without_session.remove(terminal);
        return;
    }
    let was_awaiting_this_session = state
        .awaiting_first_log
        .get(terminal)
        .is_some_and(|awaiting_session| awaiting_session == &session.value);
    let followed_by_another_terminal = state
        .terminal_prompt_positions
        .iter()
        .any(|(other, (other_path, _, _))| other != terminal && other_path == &path);
    let created_after_first_sighting = if was_awaiting_this_session || followed_by_another_terminal
    {
        false
    } else if let Some(first_seen) = state.seen_without_session.get(terminal) {
        match fs::metadata(&path).and_then(|metadata| metadata.created()) {
            Ok(created) => created > *first_seen,
            Err(error) => {
                bridge_eprintln!("terminal prompt baseline error for {terminal}: {error}");
                return;
            }
        }
    } else {
        false
    };
    let saved = state
        .saved_positions
        .as_ref()
        .and_then(|saved| saved.get(&path));
    let positions = saved.map_or_else(
        || {
            let replay = was_awaiting_this_session
                || created_after_first_sighting
                || (session.agent == VENDOR_CODEX
                    && !followed_by_another_terminal
                    && state.terminal_prompt_positions.contains_key(terminal)
                    && host.reported_session_started_fresh(snapshot)?);
            unsaved_live_positions(&path, session, zero, replay)
        },
        Ok,
    );
    match positions {
        Ok((prompt_position, live_position)) => {
            state.awaiting_first_log.remove(terminal);
            state.seen_without_session.remove(terminal);
            state
                .terminal_prompt_positions
                .insert(terminal.clone(), (path, prompt_position, live_position));
        }
        Err(error) => bridge_eprintln!("terminal prompt baseline error for {terminal}: {error}"),
    }
}

fn unsaved_live_positions(
    path: &Path,
    session: &AgentSession,
    zero: Follower,
    replay: bool,
) -> Result<(Follower, Follower), String> {
    if let Some(continued) = continued_claude_baseline(path, session)? {
        return Ok(continued);
    }
    if replay {
        initial_live_position(zero, path).map(|_| (zero, zero))
    } else if let Follower::Cursor(rowid) = zero {
        read_cursor_prompts_incremental(path, rowid).and_then(|(_, prompt)| {
            initial_live_position(zero, path).map(|live| (Follower::Cursor(prompt), live))
        })
    } else {
        initial_live_position(zero, path).map(|end| (end, end))
    }
}

fn continued_claude_baseline(
    path: &Path,
    session: &AgentSession,
) -> Result<Option<(Follower, Follower)>, String> {
    if session.agent != VENDOR_CLAUDE {
        return Ok(None);
    }
    let Some(parent) = claude_continuation_parent(path, &session.value)? else {
        return Ok(None);
    };
    let start = first_claude_offset_absent_from(path, &parent)?;
    Ok(Some((Follower::Claude(start), Follower::Claude(start))))
}

fn follows_claude_session_log(
    positions: &HashMap<String, (PathBuf, Follower, Follower)>,
    snapshot: &AgentSnapshot,
    session: &AgentSession,
) -> bool {
    session.agent == VENDOR_CLAUDE
        && positions
            .get(&snapshot.terminal_id.to_string())
            .is_some_and(|(path, _, _)| follows_newest_claude_log(path, &session.value))
}

fn follows_newest_claude_log(path: &Path, session_id: &str) -> bool {
    if path.extension().and_then(|ext| ext.to_str()) != Some("jsonl") || !path.is_file() {
        return false;
    }
    match continued_in_session_id(path) {
        Ok(Some(next_id))
            if path
                .parent()
                .is_some_and(|directory| directory.join(format!("{next_id}.jsonl")).is_file()) =>
        {
            false
        }
        Ok(_) => {
            path.file_stem().and_then(|name| name.to_str()) == Some(session_id)
                || path.parent().is_some_and(|directory| {
                    let origin = directory.join(format!("{session_id}.jsonl"));
                    origin.is_file()
                        && follow_claude_continued_log(origin)
                            .ok()
                            .is_some_and(|(newest, _)| newest == path)
                })
        }
        Err(_) => false,
    }
}

const fn log_rank(position: Follower) -> i128 {
    match position {
        Follower::Claude(offset) | Follower::Codex(offset) => offset as i128,
        Follower::Cursor(rowid) => rowid as i128,
    }
}

enum LiveItem {
    Prompt(String),
    Reply(String),
}

fn report_live_error<C: Chat>(state: &mut BridgeState<C>, terminal: &str, error: &str) {
    if state
        .live_errors_reported
        .insert((terminal.to_owned(), error.to_owned()))
    {
        bridge_eprintln!("live capture error for {terminal}: {error}");
    }
}

async fn deliver_live_items<C: Chat>(
    connection: &ChatConnection<C>,
    terminal: &str,
    route: &TopologyRoute,
    items: Vec<(Follower, LiveItem)>,
    state: &mut BridgeState<C>,
) -> (Option<Follower>, Option<Follower>, bool) {
    let (_, responder, identity) = connection;
    let chat = responder.chat();
    let mut owner_routes = None;
    let mut reply_route = None;
    let mut prompt_done = None;
    let mut reply_done = None;
    let mut stopped = false;
    for (position, item) in items {
        match item {
            LiveItem::Prompt(text) => {
                prompt_done = Some(position);
                if take_owner_prompt_suppression(&route.pane_id, &text) {
                    continue;
                }
                if owner_routes.is_none() {
                    owner_routes = Some(chat.sync_route_with_parent(route).await);
                }
                let delivered = match owner_routes.as_ref() {
                    Some(Ok((parent, thread))) => {
                        mirror_one_terminal_prompt(chat.as_ref(), parent, thread, identity, &text)
                            .await
                            .map_err(|error| format!("terminal prompt delivery error: {error}"))
                    }
                    Some(Err(error)) => Err(format!("terminal prompt route error: {error}")),
                    None => Ok(()),
                };
                if let Err(error) = delivered {
                    report_live_error(state, terminal, &error);
                }
            }
            LiveItem::Reply(text) => {
                if reply_route.is_none() {
                    reply_route = Some(chat.sync_route(route).await);
                }
                let delivered = match reply_route.as_ref() {
                    Some(Ok(channel)) => {
                        let mut watch = state.live_watches.get_mut(terminal);
                        let next_part = watch
                            .as_ref()
                            .and_then(|watch| watch.reply_resume)
                            .filter(|(saved, _)| *saved == position)
                            .map_or(0, |(_, part)| part);
                        let mut result = Ok(());
                        let mut resume = None;
                        for (part_index, part) in split_live_message(&text)
                            .into_iter()
                            .enumerate()
                            .skip(next_part)
                        {
                            let nonce =
                                live_message_nonce(terminal, log_rank(position), part_index);
                            if let Err(error) = chat.post_live(channel, &part, &nonce).await {
                                resume = Some((position, part_index));
                                result = Err(format!("delivery error: {error}"));
                                break;
                            }
                            if let Some(watch) = watch.as_deref_mut() {
                                watch.retry_delay = LIVE_REPLY_RETRY_INITIAL;
                            }
                        }
                        if let Some(watch) = watch {
                            watch.reply_resume = resume;
                        }
                        result
                    }
                    Some(Err(error)) => Err(format!("route error: {error}")),
                    None => Ok(()),
                };
                if let Err(error) = delivered {
                    report_live_error(state, terminal, &error);
                    stopped = true;
                    break;
                }
                reply_done = Some(position);
            }
        }
    }
    (prompt_done, reply_done, stopped)
}

const LIVE_ITEM_BATCH: usize = 1;

#[cfg(test)]
async fn handle_live_event<C: Chat>(
    connection: &ChatConnection<C>,
    terminal: &str,
    state: &mut BridgeState<C>,
) {
    while poll_live_event(connection, terminal, state).await {}
}

async fn poll_live_event<C: Chat>(
    connection: &ChatConnection<C>,
    terminal: &str,
    state: &mut BridgeState<C>,
) -> bool {
    let Some(watch) = state.live_watches.get_mut(terminal) else {
        return false;
    };
    let (path, start_position, route) = (watch.path.clone(), watch.follower, watch.route.clone());
    if state.ignore_test_runs
        && !state
            .mirrored_topology
            .contains(&route.space_id, &route.tab_id)
    {
        watch.retry_at = None;
        return false;
    }
    if watch.retry_at.is_some() {
        watch.retry_at = Some(tokio::time::Instant::now() + watch.retry_delay);
    }
    let prompt_state = state.terminal_prompt_positions.get(terminal).cloned();
    let (items, prompt_checkpoint, read_position, more) =
        match read_live_batch(&path, start_position, prompt_state.as_ref()) {
            Ok(batch) => batch,
            Err(error) => {
                report_live_error(state, terminal, &format!("read error: {error}"));
                return false;
            }
        };
    let (prompt_done, reply_done, stopped) =
        deliver_live_items(connection, terminal, &route, items, state).await;
    let (prompt_position, live_position) = if stopped {
        (
            prompt_done.or_else(|| prompt_state.as_ref().map(|(_, position, _)| *position)),
            reply_done.unwrap_or(start_position),
        )
    } else {
        state
            .live_errors_reported
            .retain(|(reported_terminal, _)| reported_terminal != terminal);
        (prompt_checkpoint, read_position)
    };
    if let (Some((prompt_path, _, initial)), Some(prompt_position)) =
        (prompt_state, prompt_position)
    {
        state
            .terminal_prompt_positions
            .insert(terminal.to_owned(), (prompt_path, prompt_position, initial));
    }
    if let Some(watch) = state.live_watches.get_mut(terminal) {
        watch.follower = live_position;
        if stopped {
            watch.retry_at = Some(tokio::time::Instant::now() + watch.retry_delay);
            watch.retry_delay = (watch.retry_delay * 2).min(LIVE_REPLY_RETRY_MAX);
            return false;
        }
        watch.retry_at = None;
        watch.retry_delay = LIVE_REPLY_RETRY_INITIAL;
    }
    if more {
        if let Some(tx) = &state.live_tx {
            let _ = tx.send(terminal.to_owned());
        }
        return true;
    }
    false
}

type LiveBatch = (Vec<(Follower, LiveItem)>, Option<Follower>, Follower, bool);

fn read_live_batch(
    path: &Path,
    start_position: Follower,
    prompt_state: Option<&(PathBuf, Follower, Follower)>,
) -> Result<LiveBatch, String> {
    if let (Some((prompt_path, Follower::Claude(prompt_offset), _)), Follower::Claude(live_offset)) =
        (prompt_state, start_position)
        && prompt_path == path
    {
        let (items, prompt_end, live_end) =
            read_claude_live_items(path, *prompt_offset, live_offset, LIVE_ITEM_BATCH)?;
        let more = items.len() >= LIVE_ITEM_BATCH;
        let items = items
            .into_iter()
            .map(|(item, offset)| {
                let position = Follower::Claude(offset);
                let item = match item {
                    ClaudeLiveItem::Prompt(text) => LiveItem::Prompt(text),
                    ClaudeLiveItem::Reply(text) => LiveItem::Reply(text),
                };
                (position, item)
            })
            .collect();
        return Ok((
            items,
            Some(Follower::Claude(prompt_end)),
            Follower::Claude(live_end),
            more,
        ));
    }
    let (prompts, prompt_checkpoint) = match prompt_state {
        Some((prompt_path, prompt_position, _)) => {
            let (prompts, checkpoint) = read_new_terminal_prompts(prompt_path, *prompt_position)?;
            (prompts, Some(checkpoint))
        }
        None => (Vec::new(), None),
    };
    let (texts, read_position) = read_new_live_texts(path, start_position)?;
    let mut items: Vec<(Follower, LiveItem)> = prompts
        .into_iter()
        .map(|(text, position)| (position, LiveItem::Prompt(text)))
        .chain(
            texts
                .into_iter()
                .map(|(text, position)| (position, LiveItem::Reply(text))),
        )
        .collect();
    items.sort_by_key(|(position, _)| log_rank(*position));
    Ok((items, prompt_checkpoint, read_position, false))
}

async fn delete_activity_message<C: Chat>(
    discord: &ChatConnection<C>,
    state: &mut BridgeState<C>,
    pane_id: &str,
) {
    let Some(activity) = state.activity_messages.remove(pane_id) else {
        return;
    };
    if let Err(error) = discord
        .0
        .delete_activity(&activity.channel, &activity.message)
        .await
    {
        bridge_eprintln!("activity delete delivery error for agent terminal {pane_id}: {error}");
    }
}

async fn handle_activity_event<C: Chat>(
    discord: &ChatConnection<C>,
    frame: ActivityFrame,
    state: &mut BridgeState<C>,
) {
    let terminal = frame.terminal_id.to_string();
    if frame.turn_end {
        if C::DELETES_ACTIVITY {
            delete_activity_message(discord, state, &terminal).await;
        }
        return;
    }
    if !frame.prompt && !state.activity_eligible_panes.contains(&terminal) {
        return;
    }
    let Some((space_id, tab_id)) = state.terminal_tabs.get(&terminal).cloned() else {
        return;
    };
    if state.ignore_test_runs && !state.mirrored_topology.contains(&space_id, &tab_id) {
        return;
    }
    let (_, responder, _) = discord;
    let route = TopologyRoute {
        space_id: space_id.to_string(),
        tab_id: tab_id.to_string(),
        pane_id: terminal.clone(),
        channel_name: String::new(),
        thread_name: String::new(),
        carry_over: CarryOver::default(),
    };
    let channel = match responder.chat().cached_route(&route).await {
        Ok(Some(channel)) => channel,
        Ok(None) => return,
        Err(error) => {
            bridge_eprintln!("activity route error for terminal {terminal}: {error}");
            return;
        }
    };
    let existing = state.activity_messages.get_mut(&terminal);
    let previous = existing
        .as_ref()
        .map_or_else(ActivityPlan::default, |existing| existing.plan.clone());
    let (plan, text) = if frame.prompt {
        let plan = previous.next_prompt();
        let text = match &existing {
            Some(existing) if plan.count > 0 => existing.text.clone(),
            _ => prompt_activity_text(),
        };
        (plan, text)
    } else {
        let plan = previous.next_tool_call(&frame.tool, &frame.summary);
        let text = activity_message_text(plan.count, &frame.tool, &frame.summary);
        (plan, text)
    };
    if let Some(existing) = existing {
        match responder
            .chat()
            .edit_activity(&channel, &existing.message, &terminal, &text, &plan)
            .await
        {
            Ok(()) => {
                existing.plan = plan;
                existing.text = text;
            }
            Err(error) => {
                bridge_eprintln!("activity edit delivery error for terminal {terminal}: {error}");
            }
        }
        return;
    }
    match responder
        .chat()
        .post_activity(&channel, &terminal, &text, &plan)
        .await
    {
        Ok(message) => {
            state.activity_messages.insert(
                terminal,
                ActivityMessage {
                    channel,
                    message,
                    text,
                    plan,
                },
            );
        }
        Err(error) => {
            bridge_eprintln!("activity create delivery error for terminal {terminal}: {error}");
        }
    }
}

fn capture_for_blocked(snapshot: &AgentSnapshot, session: &AgentSession) -> AgentLog {
    let unavailable = |error: &str| AgentLog {
        message: format!("blocked context unavailable: {error}"),
        failure: None,
        question: None,
        pending_questions: Vec::new(),
    };
    let Some(home) = std::env::var_os(ENV_HOME) else {
        return unavailable("HOME is not configured");
    };
    capture_for_with_search_root(snapshot, session, Path::new(&home)).unwrap_or_else(|error| {
        bridge_eprintln!("agent blocked-context capture error: {error}");
        unavailable(&error)
    })
}

async fn sync_startup_topology<C: Chat>(
    chat: &C,
    agents: &[AgentSnapshot],
    spaces: &[HerdrSpace],
    tabs: &[HerdrTab],
) {
    let mut synced_tabs = HashSet::new();
    let routes = agents
        .iter()
        .filter(|agent| agent.session.is_some())
        .filter(|agent| synced_tabs.insert(agent.tab_id.clone()))
        .map(|agent| route_topology(spaces, agents, tabs, &agent.terminal_id))
        .collect();
    let host = chat.host().clone();
    chat.startup_sweep(routes, move || {
        host.layout().map(|layout| {
            (
                layout
                    .spaces
                    .into_iter()
                    .map(|space| space.space_id.into())
                    .collect(),
                layout
                    .tabs
                    .into_iter()
                    .map(|tab| tab.tab_id.into())
                    .collect(),
            )
        })
    })
    .await;
}

fn next_state_change_sequence(
    state_change_sequences: &mut HashMap<String, u64>,
    terminal: &str,
) -> u64 {
    *state_change_sequences
        .entry(terminal.to_owned())
        .and_modify(|sequence| *sequence += 1)
        .or_insert(1)
}

fn prune_departed_state<C: Chat>(
    state: &mut BridgeState<C>,
    current_terminals: &HashSet<String>,
    current_tabs: &HashSet<String>,
) -> Vec<(String, InformationalCard<C>)> {
    state
        .live_watches
        .retain(|terminal, _| current_terminals.contains(terminal));
    state
        .live_errors_reported
        .retain(|(terminal, _)| current_terminals.contains(terminal));
    state
        .terminal_prompt_positions
        .retain(|terminal, _| current_terminals.contains(terminal));
    state
        .awaiting_first_log
        .retain(|terminal, _| current_terminals.contains(terminal));
    state
        .seen_without_session
        .retain(|terminal, _| current_terminals.contains(terminal));
    state
        .session_less_terminals
        .retain(|terminal| current_terminals.contains(terminal));
    state
        .failed_tab_names
        .retain(|tab_id, _| current_tabs.contains(tab_id));
    state
        .activity_messages
        .retain(|pane_id, _| current_terminals.contains(pane_id));
    state
        .activity_eligible_panes
        .retain(|pane_id| current_terminals.contains(pane_id));
    state
        .terminal_tabs
        .retain(|terminal, _| current_terminals.contains(terminal));
    forget_departed_owner_prompt_suppressions(current_terminals);
    state
        .informational_cards
        .extract_if(|terminal, _| !current_terminals.contains(terminal))
        .collect()
}

fn print_notices() -> std::sync::mpsc::Sender<String> {
    let (notices_tx, notices_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        while let Ok(notice) = notices_rx.recv() {
            bridge_eprintln!("{notice}");
        }
    });
    notices_tx
}

async fn discord_connection(
    topology_cache: TopologyCache,
    ignore_test_runs: bool,
    scope: ChatScope,
    activity_tx: tokio::sync::mpsc::UnboundedSender<ActivityFrame>,
) -> Result<(ChatConnection<Discord<Bridge>>, GatewayTask), Box<dyn std::error::Error>> {
    let mut environment: Vec<(&str, String)> = Vec::new();
    for name in [
        ENV_DISCORD_TOKEN,
        ENV_DISCORD_GUILD_ID,
        ENV_DISCORD_OWNER_ID,
    ] {
        match std::env::var(name) {
            Ok(value) => environment.push((name, value)),
            Err(std::env::VarError::NotPresent) => {}
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(format!("{name} is set but is not valid UTF-8").into());
            }
        }
    }
    let environment: Vec<(&str, &str)> = environment
        .iter()
        .map(|(name, value)| (*name, value.as_str()))
        .collect();
    let config = load_discord_config(&environment)?;
    let guild = Id::<GuildMarker>::new(config.guild_id.parse()?);
    let client = Arc::new(Client::builder().token(config.token.clone()).build());
    let identity = fetch_startup_owner_identity(&client, &config.owner_id).await?;
    let notices_tx = print_notices();
    let chat = Arc::new(
        Discord::new(
            Arc::clone(&client),
            config.token,
            guild,
            config.owner_id,
            topology_cache,
        )
        .with_ignore_test_runs(ignore_test_runs)
        .with_scope(scope)
        .with_host(bridge()),
    );
    let responder = Arc::new(
        PermissionResponder::new(Arc::clone(&chat)).with_ignore_test_runs(ignore_test_runs),
    );
    if let Err(error) = herdr_connect_rs::fetch_topology_lists(&client, guild).await {
        bridge_eprintln!("discord startup topology registration error: {error}");
    }
    let gateway = tokio::spawn(drive_gateway(
        Arc::clone(&responder),
        notices_tx,
        activity_tx,
    ));
    Ok(((chat, responder, identity), gateway))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut args = std::env::args();
    let _program = args.next();
    match args.next().as_deref() {
        Some("hook") => return run_hook(&args.collect::<Vec<_>>()).await,
        Some("session") => return run_session(args).await,
        Some("activity") => return run_activity(&args.collect::<Vec<_>>()).await,
        Some("broker") => return run_broker(&args.collect::<Vec<_>>()).await,
        Some("slack") => {
            if args.next().is_some() {
                return Err("slack takes no arguments".into());
            }
            return run_slack_bridge().await;
        }
        None => {}
        Some(other) => return Err(format!("unknown subcommand: {other}").into()),
    }
    run_bridge().await
}

async fn run_session(args: impl Iterator<Item = String>) -> Result<(), Box<dyn std::error::Error>> {
    #[derive(serde::Deserialize)]
    struct SessionStart {
        session_id: String,
        source: Option<String>,
    }

    if !args.eq(["--vendor", "codex"]) {
        return Err("session takes --vendor codex".into());
    }
    if std::env::var_os(herdr_connect_rs::ENV_REX_BLOCK).is_none() {
        return Ok(());
    }

    let mut input = Vec::new();
    tokio::io::stdin().read_to_end(&mut input).await?;
    let hook: SessionStart = serde_json::from_slice(&input)?;
    if hook.session_id.is_empty() {
        return Err("Codex SessionStart input has an empty session_id".into());
    }
    let msg = STANDARD.encode(hook.session_id);
    let mut tty = codex_hook_terminal()?;
    let title = hook.source.as_deref().map(|source| STANDARD.encode(source));
    let source = title.map_or_else(String::new, |title| format!(":title={title}"));
    let record = format!("\x1b]7501;state=idle:id=herdr-connect.session:msg={msg}{source}\x1b\\");
    tty.write_all(record.as_bytes())?;
    Ok(())
}

fn process_parent_and_terminal(pid: u32) -> Result<(u32, u64), String> {
    let path = format!("/proc/{pid}/stat");
    let stat = fs::read(&path).map_err(|error| format!("read {path}: {error}"))?;
    let invalid = || format!("cannot read parent PID and terminal device from {path}");
    let end = stat
        .iter()
        .rposition(|&byte| byte == b')')
        .ok_or_else(invalid)?;
    let mut fields = std::str::from_utf8(&stat[end + 1..])
        .map_err(|_| invalid())?
        .split_whitespace()
        .skip(1);
    let parent = fields
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(invalid)?;
    let tty = fields
        .nth(2)
        .and_then(|value| value.parse::<i32>().ok())
        .ok_or_else(invalid)?;
    Ok((parent, u64::from(u32::from_ne_bytes(tty.to_ne_bytes()))))
}

fn codex_hook_terminal() -> Result<fs::File, Box<dyn std::error::Error>> {
    let (mut pid, _) = process_parent_and_terminal(std::process::id())?;
    while pid != 0 {
        let (parent, device) = process_parent_and_terminal(pid)?;
        if device != 0 {
            let path = format!("/dev/pts/{}", libc::minor(device));
            let terminal = fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NOCTTY)
                .open(&path)
                .map_err(|error| format!("open Codex terminal {path}: {error}"))?;
            if terminal.metadata()?.rdev() != device || !terminal.is_terminal() {
                return Err(format!("Codex terminal {path} does not match ancestor {pid}").into());
            }
            return Ok(terminal);
        }
        pid = parent;
    }
    Err("Codex session hook found no controlling terminal in its parent processes".into())
}

fn hook_terminal_id() -> Result<Option<TerminalId>, String> {
    Ok(<Bridge as Host>::terminal_from_env()?.map(TerminalId::from))
}

async fn run_hook(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let (explicit_vendor, requested_sockets) = parse_hook_args(args)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    let session =
        hook_terminal_id()?.map_or(HookSession::OutsideTerminal, HookSession::InsideTerminal);
    let mut input = Vec::new();
    tokio::io::stdin().read_to_end(&mut input).await?;
    let Ok(interaction) = decode_hook_request(&input, explicit_vendor) else {
        if matches!(explicit_vendor, Some(PermissionVendor::Cursor)) {
            write_hook_decision(PermissionVendor::Cursor, None).await?;
        }
        return Ok(());
    };
    match session {
        HookSession::OutsideTerminal => {
            write_hook_decision(interaction.vendor, Some(&Decision::allow())).await
        }
        HookSession::InsideTerminal(terminal_id) => {
            if matches!(interaction.vendor, PermissionVendor::Cursor)
                && cursor_agent_ancestor_argv().is_some_and(|argv| cursor_argv_forces_allow(&argv))
            {
                return write_hook_decision(PermissionVendor::Cursor, Some(&Decision::allow()))
                    .await;
            }
            let socket_paths: Vec<std::path::PathBuf> = if requested_sockets.is_empty() {
                std::env::var_os("HERDR_CLAUDE_BROKER_SOCKET")
                    .map(std::path::PathBuf::from)
                    .into_iter()
                    .collect()
            } else {
                requested_sockets
            };
            if socket_paths.is_empty() && !matches!(interaction.vendor, PermissionVendor::Cursor) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "hook requires HERDR_CLAUDE_BROKER_SOCKET or --socket <path>",
                )
                .into());
            }
            let vendor = interaction.vendor;
            let request = BrokerRequest {
                terminal_id,
                interaction,
            };
            let decision = request_decision(&request, &socket_paths, hook_timeout()).await;
            write_hook_decision(vendor, decision.as_ref()).await
        }
    }
}

fn cursor_agent_ancestor_argv() -> Option<Vec<String>> {
    let mut pid = proc_parent_pid("self")?;
    while pid > 1 {
        let entry = pid.to_string();
        let argv = proc_argv(&entry)?;
        if is_cursor_agent_argv(&argv) {
            return Some(argv);
        }
        pid = proc_parent_pid(&entry)?;
    }
    None
}

fn proc_parent_pid(entry: &str) -> Option<u32> {
    let status = std::fs::read_to_string(format!("/proc/{entry}/status")).ok()?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .and_then(|value| value.trim().parse().ok())
}

fn proc_argv(entry: &str) -> Option<Vec<String>> {
    let cmdline = std::fs::read(format!("/proc/{entry}/cmdline")).ok()?;
    Some(
        cmdline
            .split(|byte| *byte == 0)
            .filter(|arg| !arg.is_empty())
            .map(|arg| String::from_utf8_lossy(arg).into_owned())
            .collect(),
    )
}

async fn write_hook_decision(
    vendor: PermissionVendor,
    decision: Option<&Decision>,
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(output) = encode_hook_decision(vendor, decision)? else {
        return Ok(());
    };
    let mut stdout = tokio::io::stdout();
    stdout.write_all(&output).await?;
    stdout.flush().await?;
    Ok(())
}

fn decode_hook_request(
    input: &[u8],
    vendor: Option<PermissionVendor>,
) -> Result<Interaction, String> {
    match vendor {
        Some(PermissionVendor::Claude) => decode_claude_permission_request(input),
        Some(PermissionVendor::Codex) => decode_codex_permission_request(input),
        Some(PermissionVendor::Cursor) => decode_cursor_permission_request(input),
        None => decode_claude_permission_request(input)
            .or_else(|_| decode_codex_permission_request(input))
            .or_else(|_| decode_cursor_permission_request(input)),
    }
}

fn encode_hook_decision(
    vendor: PermissionVendor,
    decision: Option<&Decision>,
) -> Result<Option<Vec<u8>>, String> {
    let Some(decision) = decision else {
        return match vendor {
            PermissionVendor::Claude | PermissionVendor::Codex => Ok(None),
            PermissionVendor::Cursor => encode_cursor_decision(&Decision::deny(
                "permission broker did not return a decision; denying by default".to_owned(),
            ))
            .map(Some),
        };
    };
    let output = match vendor {
        PermissionVendor::Claude => encode_claude_decision(decision),
        PermissionVendor::Codex => encode_codex_decision(decision),
        PermissionVendor::Cursor => encode_cursor_decision(decision)?,
    };
    Ok(Some(output))
}

fn parse_hook_args(
    args: &[String],
) -> Result<(Option<PermissionVendor>, Vec<std::path::PathBuf>), String> {
    let mut vendor = None;
    let mut sockets = Vec::new();
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--vendor" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or("--vendor requires claude, codex, or cursor")?;
                vendor = Some(match value.as_str() {
                    VENDOR_CLAUDE => PermissionVendor::Claude,
                    VENDOR_CODEX => PermissionVendor::Codex,
                    VENDOR_CURSOR => PermissionVendor::Cursor,
                    _ => return Err("--vendor requires claude, codex, or cursor".to_owned()),
                });
            }
            "--socket" => {
                index += 1;
                let value = args
                    .get(index)
                    .filter(|value| !value.is_empty())
                    .ok_or("--socket requires a path")?;
                sockets.push(std::path::PathBuf::from(value));
            }
            argument => return Err(format!("unknown hook argument: {argument}")),
        }
        index += 1;
    }
    Ok((vendor, sockets))
}

async fn run_activity(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let Ok((Some(vendor), mut sockets)) = parse_hook_args(args) else {
        return Ok(());
    };
    let mut input = Vec::new();
    tokio::io::stdin().read_to_end(&mut input).await?;
    let (decoded, vendor) = match vendor {
        PermissionVendor::Claude => (decode_claude_activity_request(&input), VENDOR_CLAUDE),
        PermissionVendor::Codex => (decode_codex_activity_request(&input), VENDOR_CODEX),
        PermissionVendor::Cursor => (decode_cursor_activity_request(&input), VENDOR_CURSOR),
    };
    let Ok(request) = decoded else {
        return Ok(());
    };
    let Some(socket_path) = sockets
        .pop()
        .or_else(|| std::env::var_os("HERDR_CLAUDE_BROKER_SOCKET").map(std::path::PathBuf::from))
    else {
        return Ok(());
    };
    let Some(terminal_id) = hook_terminal_id()? else {
        return Ok(());
    };
    let frame = ActivityFrame {
        kind: ACTIVITY_KIND.to_owned(),
        vendor: vendor.to_owned(),
        terminal_id,
        session_id: request.session_id,
        tool: request.tool,
        summary: request.summary,
        turn_end: request.turn_end,
        prompt: false,
    };
    send_activity_frame(&frame, &socket_path, Duration::from_secs(1)).await;
    Ok(())
}

fn broker_responder(
    client: Arc<Client>,
    token: String,
    guild: Id<GuildMarker>,
    owner_id: String,
) -> Arc<PermissionResponder<Discord<Bridge>>> {
    let topology_cache: TopologyCache = Arc::new(tokio::sync::Mutex::new(None));
    let chat = Discord::new(client, token, guild, owner_id, topology_cache)
        .with_scope(ChatScope::Service)
        .with_host(bridge());
    Arc::new(PermissionResponder::new(Arc::new(chat)))
}

async fn run_broker(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let socket_path =
        socket_path(args).ok_or("broker requires HERDR_CLAUDE_BROKER_SOCKET or --socket <path>")?;
    let token = std::env::var(ENV_DISCORD_TOKEN)
        .map_err(|error| format!("{ENV_DISCORD_TOKEN}: {error}"))?;
    let guild_id = std::env::var(ENV_DISCORD_GUILD_ID)?;
    let owner_id = std::env::var(ENV_DISCORD_OWNER_ID)?;
    let config = load_discord_config(&[
        (ENV_DISCORD_TOKEN, &token),
        (ENV_DISCORD_GUILD_ID, &guild_id),
        (ENV_DISCORD_OWNER_ID, &owner_id),
    ])?;
    let guild = Id::<GuildMarker>::new(config.guild_id.parse()?);
    let client = Arc::new(Client::builder().token(config.token.clone()).build());
    herdr_connect_rs::enable_production_topology();
    let responder = broker_responder(client, config.token, guild, config.owner_id);
    let (activity_tx, activity_rx) = tokio::sync::mpsc::unbounded_channel();
    drop(activity_rx);
    run_permission_broker(&socket_path, responder, activity_tx)
        .await
        .map_err(Into::into)
}

fn socket_path(args: &[String]) -> Option<std::path::PathBuf> {
    match args {
        [flag, path] if flag == "--socket" && !path.is_empty() => {
            Some(std::path::PathBuf::from(path))
        }
        [] => std::env::var_os("HERDR_CLAUDE_BROKER_SOCKET").map(std::path::PathBuf::from),
        _ => None,
    }
}

fn start_broker<C: Chat>(
    connection: &ChatConnection<C>,
    activity_tx: tokio::sync::mpsc::UnboundedSender<ActivityFrame>,
) -> Option<BrokerTask> {
    socket_path(&[]).map(|socket| {
        let responder = Arc::clone(&connection.1);
        tokio::spawn(async move {
            run_permission_broker(&socket, responder, activity_tx)
                .await
                .map_err(|error| error.to_string())
        })
    })
}

fn abort_broker(broker: &mut Option<BrokerTask>) {
    if let Some(broker) = broker.as_mut() {
        broker.abort();
    }
}

#[derive(Debug)]
struct BridgeInterrupt;

impl std::fmt::Display for BridgeInterrupt {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "bridge interrupted")
    }
}

impl std::error::Error for BridgeInterrupt {}

fn unwrap_or_shutdown<T>(
    result: Result<T, BridgeInterrupt>,
    broker: &mut Option<BrokerTask>,
) -> Option<T> {
    result.map_or_else(
        |_| {
            abort_broker(broker);
            None
        },
        Some,
    )
}

struct BridgeRuntime<C: Chat> {
    events: <C::Host as Host>::Subscription,
    state: BridgeState<C>,
    live_events: tokio::sync::mpsc::UnboundedReceiver<String>,
    activity_events: tokio::sync::mpsc::UnboundedReceiver<ActivityFrame>,
}

async fn bridge_event_loop<C: Chat>(
    discord: &ChatConnection<C>,
    gateway: &mut GatewayTask,
    broker: &mut Option<BrokerTask>,
    stop: &mut tokio::signal::unix::Signal,
    runtime: &mut BridgeRuntime<C>,
) -> Result<(), Box<dyn std::error::Error>> {
    loop {
        let next_live_retry = runtime
            .state
            .live_watches
            .iter()
            .filter_map(|(terminal, watch)| watch.retry_at.map(|at| (at, terminal)))
            .min()
            .map(|(at, terminal)| (at, terminal.clone()));
        tokio::select! {
            result = C::Host::next_doorbell(&mut runtime.events) => {
                if let Err(error) = result {
                    bridge_eprintln!("hc event stream error: {error}");
                    let Some(events) = unwrap_or_shutdown(
                        subscribe_herdr_events_with_backoff(discord.0.host(), stop).await,
                        broker,
                    )
                    else {
                        break;
                    };
                    runtime.events = events;
                }
                doorbell_snapshot(discord, &mut runtime.state).await;
            }
            Some(terminal) = runtime.live_events.recv() => {
                let _more = poll_live_event(discord, &terminal, &mut runtime.state).await;
            }
            terminal = async {
                match next_live_retry {
                    Some((at, terminal)) => {
                        tokio::time::sleep_until(at).await;
                        terminal
                    }
                    None => std::future::pending().await,
                }
            } => {
                let _more = poll_live_event(discord, &terminal, &mut runtime.state).await;
            }
            Some(frame) = runtime.activity_events.recv() => {
                handle_activity_event(discord, frame, &mut runtime.state).await;
            }
            _ = tokio::signal::ctrl_c() => break,
            _ = stop.recv() => break,
            result = wait_for_gateway::<C>(gateway) => {
                return result.map_err(Into::into);
            }
            result = wait_for_broker(broker.as_mut()) => {
                return result.map_err(Into::into);
            }
        }
        save_log_positions(&mut runtime.state)?;
    }
    Ok(())
}

fn spawn_archived_thread_registration<C: Chat>(discord: &ChatConnection<C>) {
    let chat = discord.1.chat().clone();
    tokio::spawn(async move {
        if let Err(error) = chat.register_archived().await {
            bridge_eprintln!(
                "herdr archived thread registration FAILED, owner deletion of an archived tab thread may be ignored: {error}"
            );
        }
    });
}

fn scope_topology(
    mut agents: Vec<AgentSnapshot>,
    layout: &Layout,
    scope: ChatScope,
    ignore_test_runs: bool,
) -> (Vec<AgentSnapshot>, Vec<HerdrSpace>, Vec<HerdrTab>) {
    let mut tabs = layout.tabs.clone();
    let mut spaces = layout.spaces.clone();
    if scope == ChatScope::TestRuns {
        retain_test_runs(&mut agents, &mut tabs, &layout.spaces);
        spaces.retain(|space| space.label.starts_with(TEST_RUN_PREFIX));
    }
    if ignore_test_runs {
        retain_mirrored(&mut agents, &mut tabs, &layout.spaces);
        spaces.retain(|space| !space.label.starts_with(TEST_RUN_PREFIX));
    }
    (agents, spaces, tabs)
}

async fn spawn_startup_topology_sweep<C: Chat>(
    discord: &ChatConnection<C>,
    failed_tab_names: &mut HashMap<String, TabNamingState>,
    ignore_test_runs: bool,
) {
    match discord.0.host().topology() {
        Ok((agents, layout)) => {
            let (agents, _, mut tabs) =
                scope_topology(agents, &layout, discord.0.scope(), ignore_test_runs);
            for error in
                name_unlabeled_tabs(discord.0.host(), &agents, &mut tabs, failed_tab_names).await
            {
                bridge_eprintln!("herdr startup topology error: {error}");
            }
            let chat = discord.1.chat().clone();
            let startup_task = tokio::spawn(async move {
                sync_startup_topology(chat.as_ref(), &agents, &layout.spaces, &tabs).await;
            });
            tokio::spawn(async move {
                if let Err(error) = startup_task.await {
                    bridge_eprintln!("herdr startup topology task error: {error}");
                }
            });
        }
        Err(error) => bridge_eprintln!("herdr startup topology snapshot error: {error}"),
    }
}

async fn subscribe_herdr_events_with_backoff<H: Host>(
    host: &H,
    stop: &mut tokio::signal::unix::Signal,
) -> Result<H::Subscription, BridgeInterrupt> {
    let mut delay = SUBSCRIBE_RETRY_INITIAL;
    loop {
        match host.subscribe().await {
            Ok(subscription) => return Ok(subscription),
            Err(error) => {
                bridge_eprintln!("hc subscribe error: {error}; retrying in {delay:?}");
                tokio::select! {
                    () = tokio::time::sleep(delay) => {
                        delay = delay.saturating_mul(2).min(SUBSCRIBE_RETRY_MAX);
                    }
                    _ = tokio::signal::ctrl_c() => return Err(BridgeInterrupt),
                    _ = stop.recv() => return Err(BridgeInterrupt),
                }
            }
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct MirroredTopology {
    spaces: HashMap<SpaceId, String>,
    tabs: HashMap<TabId, (SpaceId, String)>,
}

impl MirroredTopology {
    fn new(spaces: &[HerdrSpace], tabs: &[HerdrTab]) -> Self {
        Self {
            spaces: spaces
                .iter()
                .map(|space| (space.space_id.clone(), space.label.clone()))
                .collect(),
            tabs: tabs
                .iter()
                .map(|tab| {
                    (
                        tab.tab_id.clone(),
                        (tab.space_id.clone(), tab.label.clone()),
                    )
                })
                .collect(),
        }
    }

    fn contains(&self, space_id: &str, tab_id: &str) -> bool {
        self.spaces.contains_key(space_id) && self.tabs.contains_key(tab_id)
    }

    fn replace(&mut self, current: Self, layout: &Layout) -> (Vec<TopologyClosure>, bool) {
        let previous = std::mem::replace(self, current);
        let live_space = |id: &SpaceId| layout.spaces.iter().any(|space| space.space_id == *id);
        let live_tab = |id: &TabId| layout.tabs.iter().any(|tab| tab.tab_id == *id);
        let mut closures: Vec<TopologyClosure> = previous
            .spaces
            .keys()
            .filter(|space| !live_space(space))
            .map(|space| TopologyClosure::Space {
                space_id: space.to_string(),
            })
            .chain(
                previous
                    .tabs
                    .iter()
                    .filter(|(tab, (space, _))| live_space(space) && !live_tab(tab))
                    .map(|(tab, (space, _))| TopologyClosure::Tab {
                        space_id: space.to_string(),
                        tab_id: tab.to_string(),
                    }),
            )
            .collect();
        closures.sort_by_key(|closure| format!("{closure:?}"));
        let renamed = previous
            .spaces
            .iter()
            .any(|(id, label)| self.spaces.get(id).is_some_and(|now| now != label))
            || previous
                .tabs
                .iter()
                .any(|(id, (_, label))| self.tabs.get(id).is_some_and(|(_, now)| now != label));
        (closures, renamed)
    }
}

async fn apply_herdr_snapshot<C: Chat>(
    discord: &ChatConnection<C>,
    state: &mut BridgeState<C>,
) -> Result<(), String> {
    let (all_agents, layout) = discord.0.host().topology()?;
    let (agents, spaces, mut tabs) = scope_topology(
        all_agents.clone(),
        &layout,
        discord.0.scope(),
        state.ignore_test_runs,
    );
    let included: HashSet<&TerminalId> = agents.iter().map(|agent| &agent.terminal_id).collect();
    let excluded_terminals: HashSet<String> = all_agents
        .iter()
        .filter(|agent| state.ignore_test_runs && !included.contains(&agent.terminal_id))
        .map(|agent| agent.terminal_id.to_string())
        .collect();
    let (closures, renamed) = state
        .mirrored_topology
        .replace(MirroredTopology::new(&spaces, &tabs), &layout);
    for closure in closures {
        if let Err(error) = discord.0.close_topology(&closure).await {
            bridge_eprintln!("chat departed topology error: {error}");
        }
    }
    if renamed && let Err(error) = discord.0.topology_changed().await {
        bridge_eprintln!("chat topology rename error: {error}");
    }
    for error in name_unlabeled_tabs(
        discord.0.host(),
        &agents,
        &mut tabs,
        &mut state.failed_tab_names,
    )
    .await
    {
        bridge_eprintln!("{error}");
    }
    let current_terminals: HashSet<String> = agents
        .iter()
        .map(|agent| agent.terminal_id.to_string())
        .collect();
    let current_tabs: HashSet<String> = tabs.iter().map(|tab| tab.tab_id.to_string()).collect();
    let mut cleared_tabs = HashSet::new();
    for (terminal, watch) in &state.live_watches {
        if !current_terminals.contains(terminal)
            && !excluded_terminals.contains(terminal)
            && state
                .previous
                .get(terminal)
                .is_some_and(|status| status == STATUS_WORKING)
            && !tab_is_working(&agents, &watch.route.tab_id)
            && cleared_tabs.insert(watch.route.tab_id.clone())
            && let Err(error) = discord.0.agent_status(&watch.route, false).await
        {
            bridge_eprintln!("agent status error: {error}");
        }
    }
    state
        .previous
        .retain(|terminal, _| current_terminals.contains(terminal));
    let departed_cards = prune_departed_state(state, &current_terminals, &current_tabs);
    for (terminal, mut card) in departed_cards {
        if excluded_terminals.contains(&terminal) {
            continue;
        }
        expire_card_parts(discord, &terminal, &mut card).await;
    }
    for snapshot in &agents {
        process_scoped_snapshot(snapshot, &agents, &layout.spaces, &tabs, discord, state).await;
    }
    Ok(())
}

async fn doorbell_snapshot<C: Chat>(discord: &ChatConnection<C>, state: &mut BridgeState<C>) {
    if let Err(error) = apply_herdr_snapshot(discord, state).await {
        bridge_eprintln!("herdr snapshot error: {error}");
    }
}

async fn run_bridge() -> Result<(), Box<dyn std::error::Error>> {
    herdr_connect_rs::enable_production_topology();
    let topology_cache: TopologyCache = Arc::new(tokio::sync::Mutex::new(None));
    let (activity_tx, activity_events) = tokio::sync::mpsc::unbounded_channel();
    let (connection, gateway) = discord_connection(
        topology_cache,
        true,
        ChatScope::Service,
        activity_tx.clone(),
    )
    .await?;
    run_connected_bridge(connection, gateway, activity_tx, activity_events, "discord").await
}

async fn run_slack_bridge() -> Result<(), Box<dyn std::error::Error>> {
    let setting = |name| std::env::var(name).map_err(|error| ChatError::from(error.to_string()));
    let chat = Arc::new(
        Slack::new(setting("SLACK_BOT_TOKEN")?, setting("SLACK_OWNER_ID")?)
            .await?
            .with_ignore_test_runs(true)
            .with_scope(ChatScope::Service)
            .with_host(bridge()),
    );
    chat.connect_socket(std::env::var("SLACK_APP_TOKEN")?)
        .await?;
    let identity = chat.owner_identity().clone();
    let responder = Arc::new(PermissionResponder::new(chat.clone()).with_ignore_test_runs(true));
    let notices_tx = print_notices();
    let (activity_tx, activity_events) = tokio::sync::mpsc::unbounded_channel();
    let gateway = tokio::spawn(drive_gateway(
        responder.clone(),
        notices_tx,
        activity_tx.clone(),
    ));
    let abort = gateway.abort_handle();
    let result = run_connected_bridge(
        (chat.clone(), responder, identity),
        gateway,
        activity_tx,
        activity_events,
        "slack",
    )
    .await
    .map_err(|error| error.to_string());
    abort.abort();
    chat.shutdown_socket().await?;
    result.map_err(Into::into)
}

fn state_dir() -> Result<PathBuf, String> {
    let set = |key| std::env::var_os(key).filter(|value| !value.is_empty());
    if let Some(org_home) = set("BOT_ORG_HOME") {
        return Ok(PathBuf::from(org_home).join("herdr-connect"));
    }
    if let Some(state_home) = set("XDG_STATE_HOME") {
        return Ok(PathBuf::from(state_home).join("herdr-connect"));
    }
    let home = std::env::var_os(ENV_HOME).ok_or("HOME is not configured")?;
    Ok(Path::new(&home).join(".local/state/herdr-connect"))
}

async fn run_connected_bridge<C: Chat>(
    connection: ChatConnection<C>,
    mut gateway: GatewayTask,
    activity_tx: tokio::sync::mpsc::UnboundedSender<ActivityFrame>,
    activity_events: tokio::sync::mpsc::UnboundedReceiver<ActivityFrame>,
    destination: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let saved_positions =
        LogPositions::open(state_dir()?.join(format!("{destination}-positions.json")))?;
    let mut broker = start_broker(&connection, activity_tx);
    let (live_tx, live_events) = tokio::sync::mpsc::unbounded_channel();
    let state = BridgeState {
        live_tx: Some(live_tx),
        ignore_test_runs: true,
        saved_positions: Some(saved_positions),
        ..BridgeState::default()
    };
    let mut stop = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let Some(events) = unwrap_or_shutdown(
        subscribe_herdr_events_with_backoff(connection.0.host(), &mut stop).await,
        &mut broker,
    ) else {
        return Ok(());
    };
    let mut runtime = BridgeRuntime {
        events,
        state,
        live_events,
        activity_events,
    };
    doorbell_snapshot(&connection, &mut runtime.state).await;
    save_log_positions(&mut runtime.state)?;
    spawn_archived_thread_registration(&connection);
    spawn_startup_topology_sweep(
        &connection,
        &mut runtime.state.failed_tab_names,
        runtime.state.ignore_test_runs,
    )
    .await;
    bridge_event_loop(
        &connection,
        &mut gateway,
        &mut broker,
        &mut stop,
        &mut runtime,
    )
    .await?;
    abort_broker(&mut broker);
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    mod hc_activity;
    #[cfg(unix)]
    mod hc_bridge;
    #[cfg(unix)]
    mod hc_input;
    #[cfg(unix)]
    mod hc_permission;
    #[cfg(unix)]
    mod rex_bridge;
    #[cfg(unix)]
    mod slack_owner;

    use herdr_connect_rs::Hc;
    use std::collections::HashSet;
    use std::fs;
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use serde_json::{Value, json};
    use serial_test::serial;
    use twilight_model::id::{
        Id,
        marker::{ChannelMarker, GuildMarker, MessageMarker, UserMarker},
    };

    use super::{
        BridgeState, Client, Discord, Follower, PermissionResponder, SessionPathError,
        TopologyClosure, TopologyRoute, capture_for_with_search_root, fetch_startup_owner_identity,
        follows_claude_session_log, handle_live_event, live_log_path,
        maybe_establish_terminal_prompt_baseline, next_state_change_sequence, poll_live_event,
        process_scoped_snapshot, process_snapshot, prune_departed_state, read_new_terminal_prompts,
        resolve_session_path, route_topology, state_dir, sync_startup_topology,
        unique_existing_path,
    };
    use herdr_connect_rs::{
        AgentSession, AgentSnapshot, Bridge, Chat, ChatScope, HerdrSpace, HerdrTab, Host,
        SESSION_LABEL, STATUS_BLOCKED, STATUS_DONE, STATUS_IDLE, STATUS_WORKING, Slack,
        TabNamingState, VENDOR_CLAUDE, VENDOR_CODEX, bridge, fetch_topology_lists,
        first_claude_offset_absent_from, list_agents, read_claude_incremental,
        read_claude_prompts_incremental, read_codex_incremental, space_list_result,
        submit_owner_prompt, subscribe_herdr_events, sync_route, tab_list_result,
        transition_card_nonce,
    };

    #[tokio::test]
    async fn question_dialog_drawn_after_the_blocked_status_still_yields_its_card() {
        let question = herdr_connect_rs::Question {
            question: "Which color?".to_owned(),
            header: "Color".to_owned(),
            options: ["Red", "Blue"]
                .map(|label| herdr_connect_rs::QuestionOption {
                    label: label.to_owned(),
                    description: format!("Pick {label}"),
                })
                .to_vec(),
            multi_select: false,
        };
        let rule = "─".repeat(40);
        let before = format!("❯ ask me a color\n{rule}\n  ⏵⏵ auto mode on\n");
        let dialog = format!(
            "❯ ask me a color\n{rule}\n ☐ Color\n\n│ Which color?\n\n❯ 1. Red\n     Pick Red\n  2. Blue\n     Pick Blue\n  3. Type something.\n{rule}\n  4. Chat about this\n"
        );
        let reads = std::cell::Cell::new(0);
        let shown = super::shown_question(
            Some(&before),
            true,
            || {
                reads.set(reads.get() + 1);
                Ok(dialog.clone())
            },
            || Ok(vec![question.clone()]),
        )
        .await;
        assert_eq!(shown, Some((vec![question], 0)));
        assert_eq!(reads.get(), 1);
    }

    #[tokio::test]
    async fn one_rule_claude_question_dialog_still_yields_its_card() {
        let question = herdr_connect_rs::Question {
            question: "Which color do you choose?".to_owned(),
            header: "Color".to_owned(),
            options: ["Red", "Blue"]
                .map(|label| herdr_connect_rs::QuestionOption {
                    label: label.to_owned(),
                    description: format!("Choose {label}"),
                })
                .to_vec(),
            multi_select: false,
        };
        let rule = "─".repeat(80);
        let dialog = format!(
            "❯ Use the AskUserQuestion tool to ask me one single-select question with header\n  Color and exactly the options Red and Blue. After I answer, reply with only\n  the color I chose.\n\n{rule}\n  Ask · Color\n\n  Which color do you choose?\n  ❯ 1. Red\n       Choose red\n    2. Blue\n       Choose blue\n    3. Type something else\n\n  ↑/↓ to navigate · enter to select · esc to cancel\n"
        );
        let shown = super::shown_question(
            Some(&dialog),
            false,
            || Ok(dialog.clone()),
            || Ok(vec![question.clone()]),
        )
        .await;
        assert_eq!(shown, Some((vec![question], 0)));
    }

    #[test]
    #[serial]
    fn state_directory_follows_bot_org_home_then_xdg_state_home_then_home() {
        let keys = ["BOT_ORG_HOME", "XDG_STATE_HOME", "HOME"];
        let originals: Vec<_> = keys
            .into_iter()
            .map(|key| (key, std::env::var_os(key)))
            .collect();
        let home = PathBuf::from("/tmp/herdr-connect-state-home");
        let org = PathBuf::from("/tmp/herdr-connect-state-org");
        let xdg = PathBuf::from("/tmp/herdr-connect-state-xdg");
        let test_result = std::panic::catch_unwind(|| {
            unsafe {
                std::env::set_var("HOME", &home);
                std::env::set_var("XDG_STATE_HOME", &xdg);
                std::env::set_var("BOT_ORG_HOME", &org);
            }
            assert_eq!(state_dir(), Ok(org.join("herdr-connect")));
            unsafe {
                std::env::set_var("BOT_ORG_HOME", "");
            }
            assert_eq!(state_dir(), Ok(xdg.join("herdr-connect")));
            unsafe {
                std::env::remove_var("XDG_STATE_HOME");
            }
            assert_eq!(state_dir(), Ok(home.join(".local/state/herdr-connect")));
        });
        unsafe {
            for (key, value) in originals {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
        if let Err(payload) = test_result {
            std::panic::resume_unwind(payload);
        }
    }

    #[test]
    #[serial]
    fn resumed_session_with_existing_log_is_never_replayed_after_a_fresh_session_was_pending() {
        let original_home = std::env::var_os("HOME");
        let temp_home = std::env::temp_dir().join(format!(
            "herdr-connect-rs-resume-replay-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&temp_home);
        fs::create_dir_all(&temp_home).expect("create temp HOME");
        unsafe {
            std::env::set_var("HOME", &temp_home);
        }

        let test_result = std::panic::catch_unwind(|| {
            let cwd_dir = temp_home.join("project");
            fs::create_dir_all(&cwd_dir).expect("create project cwd");
            let cwd = cwd_dir.to_str().expect("utf8 cwd").to_owned();
            let cwd_slug: String = cwd
                .chars()
                .map(|character| {
                    if character.is_ascii_alphanumeric() {
                        character
                    } else {
                        '-'
                    }
                })
                .collect();
            let session_dir = temp_home.join(".claude").join("projects").join(&cwd_slug);
            fs::create_dir_all(&session_dir).expect("create Claude session dir");

            let old_session_path = session_dir.join("old-session.jsonl");
            fs::write(
                &old_session_path,
                "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"history one\"}]}}\n\
                 {\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"history two\"}]}}\n\
                 {\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"history three\"}]}}\n",
            )
            .expect("write existing Claude session log");
            let expected_discard_position = fs::metadata(&old_session_path)
                .expect("stat existing Claude session log")
                .len();

            let snapshot_for = |session_value: &str| AgentSnapshot {
                agent: Some(VENDOR_CLAUDE.to_owned()),
                terminal_id: "terminal-resume".into(),
                agent_status: STATUS_IDLE.to_owned(),
                tab_id: "w1:t1".into(),
                space_id: "w1".into(),
                cwd: Some(cwd.clone()),
                session: Some(AgentSession {
                    agent: VENDOR_CLAUDE.to_owned(),
                    value: session_value.to_owned(),
                }),
            };

            let mut replay_state = BridgeState::<Discord>::default();
            maybe_establish_terminal_prompt_baseline(
                &snapshot_for("fresh-b"),
                &mut replay_state,
                &Hc,
            );
            maybe_establish_terminal_prompt_baseline(
                &snapshot_for("old-session"),
                &mut replay_state,
                &Hc,
            );
            let (replay_path, replay_prompt_position, replay_live_position) = replay_state
                .terminal_prompt_positions
                .get("terminal-resume")
                .expect("resumed session baselines once its log resolves");
            assert_eq!(replay_path, &old_session_path);
            assert_eq!(
                *replay_prompt_position,
                Follower::Claude(expected_discard_position),
                "a resumed session with prior history must discard it, not replay it"
            );
            assert_eq!(
                *replay_live_position,
                Follower::Claude(expected_discard_position),
                "the live watch start must discard the resumed history too, not replay it"
            );
        });

        match original_home {
            Some(value) => unsafe { std::env::set_var("HOME", value) },
            None => unsafe { std::env::remove_var("HOME") },
        }
        let _ = fs::remove_dir_all(&temp_home);
        if let Err(payload) = test_result {
            std::panic::resume_unwind(payload);
        }
    }

    #[test]
    #[serial]
    fn terminal_prompt_baseline_skips_a_malformed_complete_line_in_the_middle_of_the_log() {
        let original_home = std::env::var_os("HOME");
        let temp_home = std::env::temp_dir().join(format!(
            "testrun-malformed-line-baseline-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&temp_home);
        fs::create_dir_all(&temp_home).expect("create temp HOME");
        unsafe {
            std::env::set_var("HOME", &temp_home);
        }

        let test_result = std::panic::catch_unwind(|| {
            let cwd_dir = temp_home.join("project");
            fs::create_dir_all(&cwd_dir).expect("create project cwd");
            let cwd = cwd_dir.to_str().expect("utf8 cwd").to_owned();
            let cwd_slug: String = cwd
                .chars()
                .map(|character| {
                    if character.is_ascii_alphanumeric() {
                        character
                    } else {
                        '-'
                    }
                })
                .collect();
            let cases = [
                (
                    VENDOR_CLAUDE,
                    "testrun-claude-session",
                    temp_home
                        .join(".claude/projects")
                        .join(&cwd_slug)
                        .join("testrun-claude-session.jsonl"),
                    [
                        r#"{"type":"user","message":{"role":"user","content":[{"type":"text","text":"history one"}]}}"#,
                        r#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"ls{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}}"#,
                        r#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"done"}]}}"#,
                    ],
                    Follower::Claude as fn(u64) -> Follower,
                ),
                (
                    VENDOR_CODEX,
                    "testrun-codex-session",
                    temp_home.join(
                        ".codex/sessions/2026/11/08/rollout-2026-11-08T00-00-00-testrun-codex-session.jsonl",
                    ),
                    [
                        r#"{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"history one"}]}}"#,
                        r#"{"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"half{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"history two"}]}}"#,
                        r#"{"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}"#,
                    ],
                    Follower::Codex as fn(u64) -> Follower,
                ),
            ];
            for (vendor, session, log_path, records, follower) in cases {
                fs::create_dir_all(log_path.parent().expect("log has a parent"))
                    .expect("create session log dir");
                fs::write(&log_path, format!("{}\n", records.join("\n")))
                    .expect("write session log with a malformed middle line");
                let end = fs::metadata(&log_path).expect("stat session log").len();
                let terminal = format!("terminal-{vendor}");
                let snapshot = AgentSnapshot {
                    agent: Some(vendor.to_owned()),
                    terminal_id: terminal.as_str().into(),
                    agent_status: STATUS_IDLE.to_owned(),
                    tab_id: "w1:t1".into(),
                    space_id: "w1".into(),
                    cwd: Some(cwd.clone()),
                    session: Some(AgentSession {
                        agent: vendor.to_owned(),
                        value: session.to_owned(),
                    }),
                };

                let mut state = BridgeState::<Discord>::default();
                maybe_establish_terminal_prompt_baseline(&snapshot, &mut state, &Hc);

                assert_eq!(
                    state.terminal_prompt_positions.get(&terminal),
                    Some(&(log_path.clone(), follower(end), follower(end))),
                    "{vendor}: one malformed complete line must not stop the baseline"
                );
            }
        });

        match original_home {
            Some(value) => unsafe { std::env::set_var("HOME", value) },
            None => unsafe { std::env::remove_var("HOME") },
        }
        let _ = fs::remove_dir_all(&temp_home);
        if let Err(payload) = test_result {
            std::panic::resume_unwind(payload);
        }
    }

    #[test]
    #[serial]
    fn followed_session_moves_to_its_new_log_when_the_directory_or_the_codex_rollout_changes() {
        let original_home = std::env::var_os("HOME");
        let temp_home =
            std::env::temp_dir().join(format!("testrun-followed-session-{}", std::process::id()));
        let _ = fs::remove_dir_all(&temp_home);
        fs::create_dir_all(&temp_home).expect("create temp HOME");
        unsafe {
            std::env::set_var("HOME", &temp_home);
        }

        let test_result = std::panic::catch_unwind(|| {
            let rollouts = temp_home.join(".codex/sessions/2026/10/29");
            let cases = [
                (
                    VENDOR_CLAUDE,
                    ["/srv/bridge", "/srv/bridge/docs"],
                    [
                        claude_project_dir(&temp_home, ".claude", "/srv/bridge")
                            .join("moved.jsonl"),
                        claude_project_dir(&temp_home, ".claude", "/srv/bridge/docs")
                            .join("moved.jsonl"),
                    ],
                    r#"{"type":"user","message":{"role":"user","content":[{"type":"text","text":"history"}]}}"#,
                    true,
                ),
                (
                    VENDOR_CODEX,
                    ["/srv/bridge", "/srv/bridge"],
                    [
                        rollouts.join("rollout-2026-10-29T13-27-25-moved.jsonl"),
                        rollouts.join("rollout-2026-10-29T13-33-46-moved_continued.jsonl"),
                    ],
                    r#"{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"history"}]}}"#,
                    false,
                ),
            ];
            for (vendor, directories, logs, record, skips_search) in cases {
                let session = AgentSession {
                    agent: vendor.to_owned(),
                    value: "moved".to_owned(),
                };
                let mut state = BridgeState::<Discord>::default();
                let mut followed = None;
                for (cwd, log) in directories.into_iter().zip(logs) {
                    let snapshot = AgentSnapshot {
                        agent: Some(vendor.to_owned()),
                        terminal_id: vendor.into(),
                        agent_status: STATUS_IDLE.to_owned(),
                        tab_id: "w1:t1".into(),
                        space_id: "w1".into(),
                        cwd: Some(cwd.to_owned()),
                        session: Some(session.clone()),
                    };
                    fs::create_dir_all(log.parent().expect("log has a parent"))
                        .expect("create session log dir");
                    fs::write(&log, format!("{record}\n")).expect("write session log");
                    let follows = |state: &BridgeState<Discord>| {
                        follows_claude_session_log(
                            &state.terminal_prompt_positions,
                            &snapshot,
                            &session,
                        )
                    };
                    let keep_claude_file = vendor == VENDOR_CLAUDE && followed.is_some();
                    assert_eq!(
                        follows(&state),
                        keep_claude_file,
                        "{vendor}: search unless this Claude session file is already followed"
                    );
                    maybe_establish_terminal_prompt_baseline(&snapshot, &mut state, &Hc);
                    let expected = if keep_claude_file {
                        followed
                            .as_ref()
                            .expect("claude already followed a session file")
                    } else {
                        &log
                    };
                    assert_eq!(
                        state
                            .terminal_prompt_positions
                            .get(vendor)
                            .map(|(path, _, _)| path),
                        Some(expected),
                        "{vendor}: Claude keeps its session file; Codex follows the newest rollout"
                    );
                    assert_eq!(follows(&state), skips_search, "{vendor}");
                    followed = Some(log);
                }
            }
        });

        match original_home {
            Some(value) => unsafe { std::env::set_var("HOME", value) },
            None => unsafe { std::env::remove_var("HOME") },
        }
        let _ = fs::remove_dir_all(&temp_home);
        if let Err(payload) = test_result {
            std::panic::resume_unwind(payload);
        }
    }

    fn write_continued_claude_logs(directory: &Path) -> (PathBuf, PathBuf) {
        write_named_continued_claude_logs(directory, "old-session", "new-session")
    }

    fn write_named_continued_claude_logs(
        directory: &Path,
        old_id: &str,
        new_id: &str,
    ) -> (PathBuf, PathBuf) {
        let old = directory.join(format!("{old_id}.jsonl"));
        let new = directory.join(format!("{new_id}.jsonl"));
        fs::write(
            &old,
            format!(
                "{copied_prompt}\n{copied_reply}\n{{\"type\":\"continued-in\",\"sessionId\":\"{old_id}\",\"continuedInSessionId\":\"{new_id}\"}}\n",
                copied_prompt = r#"{"type":"user","uuid":"copy-1","message":{"role":"user","content":[{"type":"text","text":"copied prompt"}]}}"#,
                copied_reply = r#"{"type":"assistant","uuid":"copy-2","message":{"role":"assistant","content":[{"type":"text","text":"copied reply"}]}}"#,
            ),
        )
        .expect("write old continued Claude log");
        fs::write(
            &new,
            format!(
                "{{\"type\":\"custom-title\",\"sessionId\":\"{new_id}\"}}\n{copied_prompt}\n{copied_reply}\n{missed_prompt}\n{missed_reply}\n{question}\n",
                copied_prompt = r#"{"type":"user","uuid":"copy-1","message":{"role":"user","content":[{"type":"text","text":"copied prompt"}]}}"#,
                copied_reply = r#"{"type":"assistant","uuid":"copy-2","message":{"role":"assistant","content":[{"type":"text","text":"copied reply"}]}}"#,
                missed_prompt = r#"{"type":"user","uuid":"new-1","message":{"role":"user","content":[{"type":"text","text":"missed prompt"}]}}"#,
                missed_reply = r#"{"type":"assistant","uuid":"new-2","message":{"role":"assistant","content":[{"type":"text","text":"missed reply"}]}}"#,
                question = r#"{"type":"assistant","uuid":"new-3","message":{"role":"assistant","content":[{"type":"tool_use","name":"AskUserQuestion","id":"q1","input":{"questions":[{"question":"Which color?","header":"Color","multiSelect":false,"options":[{"label":"Red","description":"r"},{"label":"Blue","description":"b"}]}]}}]}}"#,
            ),
        )
        .expect("write new continued Claude log");
        (old, new)
    }

    #[test]
    #[serial]
    fn continued_claude_session_follows_the_newest_log_for_prompts_replies_and_cards() {
        let original_home = std::env::var_os("HOME");
        let temp_home =
            std::env::temp_dir().join(format!("testrun-continued-follow-{}", std::process::id()));
        let _ = fs::remove_dir_all(&temp_home);
        fs::create_dir_all(&temp_home).expect("create temp HOME");
        unsafe {
            std::env::set_var("HOME", &temp_home);
        }
        let test_result = std::panic::catch_unwind(|| {
            let cwd = "/srv/continued";
            let directory = claude_project_dir(&temp_home, ".claude", cwd);
            fs::create_dir_all(&directory).expect("create Claude project directory");
            let (old, new) = write_continued_claude_logs(&directory);
            let (snapshot, session) = claude_session_snapshot(cwd, "old-session");
            assert_eq!(
                resolve_session_path(&temp_home, &snapshot, &session),
                Ok(new.clone()),
                "prompts, replies and cards must follow the newest log in the chain"
            );
            let log = capture_for_with_search_root(&snapshot, &session, &temp_home)
                .expect("read continued log");
            assert_eq!(
                log.pending_questions
                    .first()
                    .map(|question| question.question.as_str()),
                Some("Which color?"),
                "cards must read the newest log"
            );
            let mut state = BridgeState::<Discord>::default();
            maybe_establish_terminal_prompt_baseline(&snapshot, &mut state, &Hc);
            let (path, prompt, live) = state
                .terminal_prompt_positions
                .get(snapshot.terminal_id.as_str())
                .expect("followed the continued log");
            assert_eq!(path, &new);
            let start = first_claude_offset_absent_from(&new, &old).expect("unique start");
            assert_eq!(*prompt, Follower::Claude(start));
            assert_eq!(*live, Follower::Claude(start));
            assert!(
                follows_claude_session_log(&state.terminal_prompt_positions, &snapshot, &session),
                "keep following the newest log without walking every project directory"
            );
        });
        match original_home {
            Some(value) => unsafe { std::env::set_var("HOME", value) },
            None => unsafe { std::env::remove_var("HOME") },
        }
        let _ = fs::remove_dir_all(&temp_home);
        if let Err(payload) = test_result {
            std::panic::resume_unwind(payload);
        }
    }

    #[test]
    #[serial]
    fn continued_claude_log_without_saved_position_starts_after_copied_records() {
        let original_home = std::env::var_os("HOME");
        let temp_home =
            std::env::temp_dir().join(format!("testrun-continued-start-{}", std::process::id()));
        let _ = fs::remove_dir_all(&temp_home);
        fs::create_dir_all(&temp_home).expect("create temp HOME");
        unsafe {
            std::env::set_var("HOME", &temp_home);
        }
        let test_result = std::panic::catch_unwind(|| {
            let cwd = "/srv/continued-start";
            let directory = claude_project_dir(&temp_home, ".claude", cwd);
            fs::create_dir_all(&directory).expect("create Claude project directory");
            let (old, new) = write_continued_claude_logs(&directory);
            let start = first_claude_offset_absent_from(&new, &old).expect("unique start");
            let (prompts, _) =
                read_claude_prompts_incremental(&new, start).expect("read missed prompts");
            let (replies, _) = read_claude_incremental(&new, start).expect("read missed replies");
            assert_eq!(
                prompts
                    .iter()
                    .map(|(text, _)| text.as_str())
                    .collect::<Vec<_>>(),
                ["missed prompt"],
                "copied prompts must not be posted again"
            );
            assert_eq!(
                replies
                    .iter()
                    .map(|(text, _)| text.as_str())
                    .collect::<Vec<_>>(),
                ["missed reply"],
                "copied replies must not be posted again"
            );
            let (snapshot, _) = claude_session_snapshot(cwd, "old-session");
            let mut state = BridgeState::<Discord>::default();
            maybe_establish_terminal_prompt_baseline(&snapshot, &mut state, &Hc);
            let (_, prompt, live) = state
                .terminal_prompt_positions
                .get(snapshot.terminal_id.as_str())
                .expect("baselined the continued log");
            assert_eq!(*prompt, Follower::Claude(start));
            assert_eq!(*live, Follower::Claude(start));
        });
        match original_home {
            Some(value) => unsafe { std::env::set_var("HOME", value) },
            None => unsafe { std::env::remove_var("HOME") },
        }
        let _ = fs::remove_dir_all(&temp_home);
        if let Err(payload) = test_result {
            std::panic::resume_unwind(payload);
        }
    }

    #[test]
    fn state_change_nonce_survives_terminal_departure_and_return() {
        let terminal = "terminal";
        let mut state = BridgeState::<Discord>::default();

        let pre_departure_nonce = transition_card_nonce(
            terminal,
            next_state_change_sequence(&mut state.state_change_sequences, terminal),
            0,
        );

        prune_departed_state(&mut state, &HashSet::new(), &HashSet::new());
        let returned_nonce = transition_card_nonce(
            terminal,
            next_state_change_sequence(&mut state.state_change_sequences, terminal),
            0,
        );

        assert_ne!(pre_departure_nonce, returned_nonce);
    }

    fn claude_session_snapshot(cwd: &str, session_id: &str) -> (AgentSnapshot, AgentSession) {
        let session = AgentSession {
            agent: "claude".to_owned(),
            value: session_id.to_owned(),
        };
        let snapshot = AgentSnapshot {
            agent: Some("claude".to_owned()),
            terminal_id: "claude-search-root-terminal".into(),
            agent_status: "done".to_owned(),
            tab_id: "w1:t1".into(),
            space_id: "w1".into(),
            cwd: Some(cwd.to_owned()),
            session: Some(session.clone()),
        };
        (snapshot, session)
    }

    fn claude_project_dir(root: &Path, vendor_root: &str, cwd: &str) -> PathBuf {
        let cwd_slug: String = cwd
            .chars()
            .map(|character| {
                if character.is_ascii_alphanumeric() {
                    character
                } else {
                    '-'
                }
            })
            .collect();
        root.join(vendor_root).join("projects").join(cwd_slug)
    }

    struct ClaudeSearchRootCase {
        name: &'static str,
        build: fn(&Path) -> (AgentSnapshot, AgentSession, PathBuf),
    }

    #[test]
    fn claude_search_roots_cover_every_claude_config_directory_under_home() {
        let cases = [
            ClaudeSearchRootCase {
                name: "three roots: the log lives under the third, .claude-two",
                build: |root| {
                    let cwd = "/home/user/src/herdr-connect-rs";
                    for vendor_root in [".claude", ".claude-one"] {
                        fs::create_dir_all(claude_project_dir(root, vendor_root, cwd))
                            .expect("create empty Claude project directory");
                    }
                    let directory = claude_project_dir(root, ".claude-two", cwd);
                    fs::create_dir_all(&directory).expect("create Claude project directory");
                    let expected_path = directory.join("three-roots-session.jsonl");
                    fs::write(&expected_path, "").expect("create Claude session file");
                    let (snapshot, session) = claude_session_snapshot(cwd, "three-roots-session");
                    (snapshot, session, expected_path)
                },
            },
            ClaudeSearchRootCase {
                name: "the same log hard-linked across two roots resolves as one file",
                build: |root| {
                    let cwd = "/tmp/linked-workspace";
                    let primary_dir = claude_project_dir(root, ".claude", cwd);
                    fs::create_dir_all(&primary_dir).expect("create primary project directory");
                    let primary_path = primary_dir.join("linked-session.jsonl");
                    fs::write(&primary_path, "").expect("create Claude session file");
                    let secondary_dir = claude_project_dir(root, ".claude-one", cwd);
                    fs::create_dir_all(&secondary_dir).expect("create secondary project directory");
                    let secondary_path = secondary_dir.join("linked-session.jsonl");
                    fs::hard_link(&primary_path, &secondary_path)
                        .expect("hard-link session log across roots");
                    let (snapshot, session) = claude_session_snapshot(cwd, "linked-session");
                    (snapshot, session, primary_path)
                },
            },
        ];

        for (index, case) in cases.iter().enumerate() {
            let root = std::env::temp_dir().join(format!(
                "herdr-connect-rs-claude-search-roots-{}-{index}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("system clock is after unix epoch")
                    .as_nanos()
            ));
            fs::create_dir_all(&root).expect("create synthetic HOME directory");
            let (snapshot, session, expected_path) = (case.build)(&root);
            let result = resolve_session_path(&root, &snapshot, &session);
            assert_eq!(result, Ok(expected_path), "{}", case.name);
            fs::remove_dir_all(&root).expect("remove synthetic HOME directory");
        }
    }

    #[test]
    fn claude_session_log_is_found_by_session_id_when_the_tab_cwd_changed() {
        let root = std::env::temp_dir().join(format!(
            "herdr-connect-rs-claude-cwd-changed-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&root).expect("create synthetic HOME directory");
        let session_id = "granola-notes-session";
        let original = claude_project_dir(&root, ".claude", "/home/user/Projects/wikis");
        fs::create_dir_all(&original).expect("create original Claude project directory");
        let expected_path = original.join(format!("{session_id}.jsonl"));
        fs::write(&expected_path, "").expect("create Claude session file");
        let (snapshot, session) = claude_session_snapshot("/home/user", session_id);
        let result = resolve_session_path(&root, &snapshot, &session);
        fs::remove_dir_all(&root).expect("remove synthetic HOME directory");
        assert_eq!(result, Ok(expected_path));
    }

    #[test]
    fn codex_session_search_without_a_codex_home_names_the_missing_home() {
        let root = std::env::temp_dir().join(format!(
            "herdr-connect-rs-codex-no-home-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&root).expect("create synthetic HOME directory");
        let session = AgentSession {
            agent: VENDOR_CODEX.to_owned(),
            value: "no-home-session".to_owned(),
        };
        let snapshot = AgentSnapshot {
            agent: Some(VENDOR_CODEX.to_owned()),
            terminal_id: "codex-no-home-terminal".into(),
            agent_status: STATUS_DONE.to_owned(),
            tab_id: "w1:t1".into(),
            space_id: "w1".into(),
            cwd: Some("/srv/bridge".to_owned()),
            session: Some(session.clone()),
        };

        let resolved = resolve_session_path(&root, &snapshot, &session);
        fs::remove_dir_all(&root).expect("remove synthetic HOME directory");

        assert_eq!(
            resolved,
            Err(SessionPathError::Permanent(format!(
                "no Codex home (.codex or .codex-*) under {}",
                root.display()
            )))
        );
    }

    enum UniqueExistingPathExpectation {
        Ok(usize),
        Permanent,
    }

    struct UniqueExistingPathCase {
        name: &'static str,
        build: fn(&Path) -> Vec<PathBuf>,
        expected: UniqueExistingPathExpectation,
    }

    #[test]
    fn unique_existing_path_collapses_hard_linked_candidates() {
        let cases = [
            UniqueExistingPathCase {
                name: "one file",
                build: |dir| {
                    let path = dir.join("a.jsonl");
                    fs::write(&path, "{}").expect("write test session file");
                    vec![path]
                },
                expected: UniqueExistingPathExpectation::Ok(0),
            },
            UniqueExistingPathCase {
                name: "a hard-linked pair",
                build: |dir| {
                    let original = dir.join("a.jsonl");
                    fs::write(&original, "{}").expect("write test session file");
                    let linked = dir.join("b.jsonl");
                    fs::hard_link(&original, &linked).expect("create hard link");
                    vec![original, linked]
                },
                expected: UniqueExistingPathExpectation::Ok(0),
            },
            UniqueExistingPathCase {
                name: "two distinct files",
                build: |dir| {
                    let a = dir.join("a.jsonl");
                    fs::write(&a, "{}").expect("write test session file");
                    let b = dir.join("b.jsonl");
                    fs::write(&b, "{}").expect("write test session file");
                    vec![a, b]
                },
                expected: UniqueExistingPathExpectation::Permanent,
            },
        ];

        for (index, case) in cases.iter().enumerate() {
            let dir = std::env::temp_dir().join(format!(
                "testrun-unique-existing-path-{}-{index}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("system clock is after unix epoch")
                    .as_nanos()
            ));
            fs::create_dir_all(&dir).expect("create unique_existing_path test dir");
            let candidates = (case.build)(&dir);

            let result = unique_existing_path(&candidates, "test session log");
            match case.expected {
                UniqueExistingPathExpectation::Ok(expected_index) => {
                    assert_eq!(
                        result,
                        Ok(candidates[expected_index].clone()),
                        "{}",
                        case.name
                    );
                }
                UniqueExistingPathExpectation::Permanent => {
                    assert!(
                        matches!(result, Err(SessionPathError::Permanent(_))),
                        "{}: expected Permanent, got {result:?}",
                        case.name
                    );
                }
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[cfg(unix)]
    struct BlockedCaptureGuild {
        client: Arc<Client>,
        id: Id<GuildMarker>,
        owner_id: String,
    }

    #[cfg(unix)]
    fn blocked_capture_guild() -> Option<BlockedCaptureGuild> {
        let guild = BlockedCaptureGuild {
            client: Arc::new(
                Client::builder()
                    .token(std::env::var("DISCORD_TOKEN").ok()?)
                    .timeout(std::time::Duration::from_secs(30))
                    .build(),
            ),
            id: Id::new(std::env::var("DISCORD_GUILD_ID").ok()?.parse().ok()?),
            owner_id: std::env::var("DISCORD_OWNER_ID").ok()?,
        };
        Some(guild)
    }

    #[cfg(unix)]
    fn is_test_channel(channel: &twilight_model::channel::Channel) -> bool {
        channel
            .name
            .as_deref()
            .is_some_and(|name| name.starts_with("testrun-"))
    }

    #[cfg(unix)]
    async fn blocked_capture_testrun_threads(
        guild: &BlockedCaptureGuild,
    ) -> Result<Vec<Id<ChannelMarker>>, String> {
        let channels = guild
            .client
            .guild_channels(guild.id)
            .await
            .map_err(|e| e.to_string())?
            .model()
            .await
            .map_err(|e| e.to_string())?;
        let mut threads = guild
            .client
            .active_threads(guild.id)
            .await
            .map_err(|e| e.to_string())?
            .model()
            .await
            .map_err(|e| e.to_string())?
            .threads;
        for parent in channels.iter().filter(|channel| {
            channel
                .topic
                .as_deref()
                .is_some_and(|topic| topic.starts_with("herdr workspace ["))
        }) {
            threads.extend(
                herdr_connect_rs::archived_threads(guild.client.as_ref(), parent.id).await?,
            );
        }
        Ok(threads
            .into_iter()
            .filter(is_test_channel)
            .map(|thread| thread.id)
            .collect())
    }

    #[cfg(unix)]
    async fn blocked_capture_active_testrun_threads(
        guild: &BlockedCaptureGuild,
    ) -> Result<usize, String> {
        Ok(guild
            .client
            .active_threads(guild.id)
            .await
            .map_err(|e| e.to_string())?
            .model()
            .await
            .map_err(|e| e.to_string())?
            .threads
            .iter()
            .filter(|thread| is_test_channel(thread))
            .count())
    }

    #[cfg(unix)]
    async fn blocked_capture_delete_thread(
        guild: &BlockedCaptureGuild,
        thread: Id<ChannelMarker>,
    ) -> Result<(), String> {
        match guild.client.delete_channel(thread).await {
            Ok(_) => Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    twilight_http::error::ErrorType::Response {
                        status,
                        error: twilight_http::api_error::ApiError::General(api_error),
                        ..
                    } if *status == twilight_http::response::StatusCode::NOT_FOUND
                        && api_error.code == 10003
                ) =>
            {
                Ok(())
            }
            Err(error) => Err(error.to_string()),
        }
    }

    #[cfg(unix)]
    async fn blocked_capture_cleanup(guild: &BlockedCaptureGuild) -> Result<usize, String> {
        let channels = guild
            .client
            .guild_channels(guild.id)
            .await
            .map_err(|e| e.to_string())?
            .model()
            .await
            .map_err(|e| e.to_string())?;
        for channel in channels.into_iter().filter(is_test_channel) {
            guild
                .client
                .delete_channel(channel.id)
                .await
                .map_err(|e| e.to_string())?;
        }
        for thread in blocked_capture_testrun_threads(guild).await? {
            blocked_capture_delete_thread(guild, thread).await?;
        }
        let mut attempt = 0;
        loop {
            let leftover = guild
                .client
                .guild_channels(guild.id)
                .await
                .map_err(|e| e.to_string())?
                .model()
                .await
                .map_err(|e| e.to_string())?
                .into_iter()
                .filter(is_test_channel)
                .count()
                + blocked_capture_active_testrun_threads(guild).await?;
            if leftover == 0 || attempt == 4 {
                return Ok(leftover);
            }
            tokio::time::sleep(std::time::Duration::from_millis(200) * (attempt + 1)).await;
            attempt += 1;
        }
    }

    #[cfg(unix)]
    struct Tab {
        tab_id: String,
        pane_id: String,
    }

    #[cfg(unix)]
    const SUBSCRIBE_LABEL: &str = "testrun-subscribe";

    #[cfg(unix)]
    const PASSTHROUGH_ENV_VARS: &[&str] = &["PATH", "CLAUDE_CONFIG_DIR", "CODEX_HOME"];

    #[cfg(unix)]
    fn passthrough_env_args() -> Vec<String> {
        PASSTHROUGH_ENV_VARS
            .iter()
            .filter_map(|name| {
                std::env::var(name)
                    .ok()
                    .map(|value| format!("{name}={value}"))
            })
            .collect()
    }

    #[cfg(unix)]
    fn claude_argv(env_args: &[String], settings: Option<&str>) -> Value {
        let mut argv = vec![json!("env")];
        argv.extend(env_args.iter().map(|arg| json!(arg)));
        argv.extend([json!("claude"), json!("--model"), json!("haiku")]);
        if let Some(settings) = settings {
            argv.extend([json!("--settings"), json!(settings)]);
        }
        Value::Array(argv)
    }

    #[cfg(unix)]
    fn session_claude_argv() -> Value {
        claude_argv(&passthrough_env_args(), None)
    }

    #[cfg(unix)]
    fn created_id(created: &Value, key: &str) -> Result<String, String> {
        created
            .get(key)
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| format!("herdr-app returned no {key}: {created}"))
    }

    #[cfg(unix)]
    fn create_tab(label: &str, space_id: &str, cwd: &str) -> Result<Tab, String> {
        create_agent_tab(label, space_id, cwd, &session_claude_argv())
    }

    #[cfg(unix)]
    fn listed_space(space_id: &str) -> Result<String, String> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(workspace) = space_list_result()?
                .into_iter()
                .find(|workspace| workspace.space_id == space_id)
            {
                return Ok(workspace.label);
            }
            if Instant::now() > deadline {
                return Err(format!("the hc layout never listed space {space_id}"));
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    #[cfg(unix)]
    fn create_agent_tab(
        label: &str,
        space_id: &str,
        cwd: &str,
        argv: &Value,
    ) -> Result<Tab, String> {
        if !listed_space(space_id)?.starts_with("testrun-") {
            return Err("test tabs are created only in a testrun space".to_owned());
        }
        let created = hc_bridge::herdr_app(
            "tab.new",
            &json!({"space": space_id, "name": label, "folder": cwd, "argv": argv, "focus": false}),
        )?;
        Ok(Tab {
            tab_id: created_id(&created, "tab")?,
            pane_id: created_id(&created, "terminal")?,
        })
    }

    #[cfg(unix)]
    fn labeled_terminals(label: &str, id: &str) -> Result<Vec<Value>, String> {
        hc_bridge::hc(&["ls", "--all", "--label", &format!("{label}={id}")])?
            .get("terminals")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| "hc ls returned no terminals".to_owned())
    }

    #[cfg(unix)]
    fn remove_finished_terminals(label: &str, id: &str) -> Result<(), String> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let owned = labeled_terminals(label, id)?;
            if owned.is_empty() {
                return Ok(());
            }
            for terminal in &owned {
                let address = terminal
                    .get("address")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        format!("hc ls listed a terminal without an address: {terminal}")
                    })?;
                if terminal.get("state").and_then(Value::as_str) == Some("finished") {
                    hc_bridge::hc(&["rm", address])?;
                } else if Instant::now() > deadline {
                    return Err(format!("hc terminal {address} did not finish"));
                }
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    #[cfg(unix)]
    fn close_tab(tab_id: &str) -> Result<(), String> {
        let tabs = tab_list_result()?;
        let Some(tab) = tabs.iter().find(|tab| tab.tab_id == tab_id) else {
            return remove_finished_terminals("herdr.tab", tab_id);
        };
        if !space_list_result()?.iter().any(|workspace| {
            workspace.space_id == tab.space_id && workspace.label.starts_with("testrun-")
        }) {
            return Err(format!(
                "refused to close tab {tab_id} outside a testrun space"
            ));
        }
        if tabs
            .iter()
            .filter(|listed| listed.space_id == tab.space_id)
            .count()
            == 1
        {
            return close_workspace(tab.space_id.as_str());
        }
        let closed = herdr_connect_rs::tab_close(tab_id);
        let removed = remove_finished_terminals("herdr.tab", tab_id);
        closed.and(removed)
    }

    #[cfg(unix)]
    fn claude_testrun_dir(home: &Path) -> PathBuf {
        home.join(".cache/herdr-connect-testrun/testrun-claude")
    }

    #[cfg(unix)]
    fn codex_testrun_dir(home: &Path) -> PathBuf {
        home.join(".cache/herdr-connect-testrun/testrun-codex")
    }

    #[cfg(unix)]
    fn clear_directory_contents(directory: &Path) -> Result<(), String> {
        fs::create_dir_all(directory).map_err(|error| error.to_string())?;
        for entry in fs::read_dir(directory).map_err(|error| error.to_string())? {
            let path = entry.map_err(|error| error.to_string())?.path();
            if path.is_dir() {
                fs::remove_dir_all(&path).map_err(|error| error.to_string())?;
            } else {
                fs::remove_file(&path).map_err(|error| error.to_string())?;
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    fn leftover_terminals(label: &str, id: Option<&str>) -> Result<usize, String> {
        id.map_or(Ok(0), |id| {
            labeled_terminals(label, id).map(|owned| owned.len())
        })
    }

    #[cfg(unix)]
    fn remaining_tabs(label: &str) -> Result<usize, String> {
        Ok(tab_list_result()?
            .into_iter()
            .filter(|tab| tab.label == label)
            .count())
    }

    #[cfg(unix)]
    struct Workspace {
        id: String,
        tab_id: String,
        pane_id: String,
    }

    #[cfg(unix)]
    fn create_workspace(label: &str, cwd: &str) -> Result<Workspace, String> {
        create_agent_workspace(label, cwd, &session_claude_argv())
    }

    #[cfg(unix)]
    fn send_and_wait(pane_id: &str, text: &str) -> Result<(), String> {
        hc_bridge::hc(&["send", "--wait", "--timeout", "120", pane_id, text]).map(drop)
    }

    #[cfg(unix)]
    fn create_session_less_workspace(label: &str, cwd: &str) -> Result<Workspace, String> {
        let mut argv = claude_argv(&passthrough_env_args(), None);
        if let Value::Array(args) = &mut argv {
            args.extend([json!("--setting-sources"), json!("project")]);
        }
        create_agent_workspace(label, cwd, &argv)
    }

    #[cfg(unix)]
    fn create_agent_workspace(label: &str, cwd: &str, argv: &Value) -> Result<Workspace, String> {
        if !label.starts_with("testrun-") {
            return Err("test workspace label must start with testrun-".to_owned());
        }
        let created = hc_bridge::herdr_app(
            "space.new",
            &json!({"name": label, "folder": cwd, "tab": label, "argv": argv, "focus": false}),
        )?;
        Ok(Workspace {
            id: created_id(&created, "space")?,
            tab_id: created_id(&created, "tab")?,
            pane_id: created_id(&created, "terminal")?,
        })
    }

    #[cfg(unix)]
    fn agent_argv(kind: &str, env_args: &[String]) -> Result<Value, String> {
        match kind {
            "claude" => Ok(claude_argv(env_args, None)),
            "codex" => {
                let mut argv = vec![json!("env")];
                argv.extend(env_args.iter().map(|arg| json!(arg)));
                argv.push(json!("codex"));
                argv.extend(
                    ["--no-daemon", "-c", "check_for_update_on_startup=false"]
                        .map(|arg| json!(arg)),
                );
                Ok(Value::Array(argv))
            }
            other => Err(format!("unsupported agent kind: {other}")),
        }
    }

    #[cfg(unix)]
    async fn create_space_tab(label: &str, kind: &str, cwd: &str) -> Result<Tab, String> {
        create_space_tab_with_env(label, kind, cwd, &passthrough_env_args()).await
    }

    #[cfg(unix)]
    async fn create_space_tab_with_env(
        label: &str,
        kind: &str,
        cwd: &str,
        env_args: &[String],
    ) -> Result<Tab, String> {
        create_ready_space(label, kind, cwd, &agent_argv(kind, env_args)?).await
    }

    #[cfg(unix)]
    async fn create_ready_space(
        label: &str,
        kind: &str,
        cwd: &str,
        argv: &Value,
    ) -> Result<Tab, String> {
        let workspace = create_agent_workspace(label, cwd, argv)?;
        let ready = match kind {
            "codex" => hc_bridge::codex_ready(&workspace.pane_id)
                .await
                .and_then(|()| {
                    poll_snapshot(&workspace.pane_id, Duration::from_secs(30), |snapshot| {
                        snapshot.agent_status == STATUS_IDLE
                    })
                })
                .and_then(|snapshot| {
                    if snapshot.agent_status == STATUS_IDLE {
                        Ok(())
                    } else {
                        Err(format!(
                            "hc never reported Codex in {} as idle: {snapshot:?}",
                            workspace.pane_id
                        ))
                    }
                }),
            _ => wait_for_idle_session(&workspace.pane_id).map(drop),
        }
        .and_then(|()| keep_tab_label(&workspace.tab_id, label));
        match ready {
            Ok(()) => Ok(Tab {
                tab_id: workspace.tab_id,
                pane_id: workspace.pane_id,
            }),
            Err(error) => Err(match close_workspace(&workspace.id) {
                Ok(()) => error,
                Err(cleanup) => format!("{error}; cleanup failed: {cleanup}"),
            }),
        }
    }

    #[cfg(unix)]
    fn keep_tab_label(tab_id: &str, label: &str) -> Result<(), String> {
        if listed_tab(tab_id)?.label == label {
            return Ok(());
        }
        herdr_connect_rs::tab_rename(tab_id, label)?;
        let renamed = matching_tab(tab_id)?;
        if renamed.label == label {
            Ok(())
        } else {
            Err(format!(
                "hc lists tab {tab_id} as {} after it was renamed to {label}",
                renamed.label
            ))
        }
    }

    #[cfg(unix)]
    fn temporary_workspace_fixture(label: &str) -> Result<(Workspace, PathBuf), String> {
        let root = std::env::var_os("HOME")
            .map(PathBuf::from)
            .ok_or("HOME is required")?
            .join(".cache/herdr-connect-testrun");
        fs::create_dir_all(&root).map_err(|error| error.to_string())?;
        let cwd = root.join(format!("{label}-{}", agent_name_nonce()?));
        fs::create_dir(&cwd).map_err(|error| error.to_string())?;
        let created = create_workspace(label, cwd.to_str().ok_or("test cwd must be UTF-8")?);
        match created {
            Ok(workspace) => Ok((workspace, cwd)),
            Err(error) => {
                fs::remove_dir_all(&cwd)
                    .map_err(|cleanup| format!("{error}; cleanup failed: {cleanup}"))?;
                Err(error)
            }
        }
    }

    #[cfg(unix)]
    fn cleanup_workspace_fixture(workspace: &Workspace, cwd: &Path) -> Result<(), String> {
        if !space_list_result()?
            .iter()
            .any(|listed| listed.space_id == workspace.id && listed.label.starts_with("testrun-"))
        {
            return Err("refused to close a non-testrun workspace".to_owned());
        }
        let closed = herdr_connect_rs::space_close(&workspace.id)
            .and_then(|()| remove_finished_terminals("herdr.space", &workspace.id));
        let removed = fs::remove_dir_all(cwd).map_err(|error| error.to_string());
        closed.and(removed)
    }

    #[cfg(unix)]
    fn close_workspace(space_id: &str) -> Result<(), String> {
        let closed = match space_list_result()?
            .iter()
            .find(|space| space.space_id == space_id)
        {
            Some(space) if space.label.starts_with("testrun-") => {
                herdr_connect_rs::space_close(space_id)
            }
            Some(_) => return Err(format!("refused to close non-testrun space {space_id}")),
            None => Ok(()),
        };
        let removed = remove_finished_terminals("herdr.space", space_id);
        closed.and(removed)
    }

    #[cfg(unix)]
    fn wait_for_idle_session(pane_id: &str) -> Result<AgentSnapshot, String> {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Ok(snapshot) = snapshot_for_pane(pane_id)
                && snapshot.session.is_some()
                && snapshot.agent_status == "idle"
            {
                return Ok(snapshot);
            }
            if Instant::now() > deadline {
                return Err(format!(
                    "terminal {pane_id} never showed an idle Claude session"
                ));
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    #[cfg(unix)]
    fn remaining_workspaces(label: &str) -> Result<usize, String> {
        Ok(space_list_result()?
            .into_iter()
            .filter(|workspace| workspace.label == label)
            .count())
    }

    #[cfg(unix)]
    fn snapshot_for_pane(pane_id: &str) -> Result<AgentSnapshot, String> {
        list_agents()?
            .into_iter()
            .find(|agent| agent.terminal_id == pane_id)
            .ok_or_else(|| format!("terminal.list has no entry for terminal {pane_id}"))
    }

    #[cfg(unix)]
    const STATUS_STATE_POINTER: &str = "/data/status/state";

    #[cfg(unix)]
    async fn wait_for_event(
        sub: &mut herdr_connect_rs::HerdrSubscription,
        terminal: &str,
        agent_status: Option<&str>,
        bound: Duration,
    ) -> Result<Value, String> {
        let deadline = Instant::now() + bound;
        let timed_out =
            || format!("timed out waiting for status terminal={terminal} state={agent_status:?}");
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(timed_out());
            }
            let event = tokio::time::timeout(remaining, sub.next_event())
                .await
                .map_err(|_| timed_out())??;
            if event.get("type").and_then(Value::as_str) != Some("status")
                || event.get("terminal").and_then(Value::as_str) != Some(terminal)
            {
                continue;
            }
            if let Some(status) = agent_status
                && event.pointer(STATUS_STATE_POINTER).and_then(Value::as_str) != Some(status)
            {
                continue;
            }
            return Ok(event);
        }
    }

    #[cfg(unix)]
    fn listed_tab(tab_id: &str) -> Result<herdr_connect_rs::HerdrTab, String> {
        tab_list_result()?
            .into_iter()
            .find(|candidate| candidate.tab_id == tab_id)
            .ok_or_else(|| format!("the hc layout has no tab {tab_id}"))
    }

    #[cfg(unix)]
    fn matching_tab(tab_id: &str) -> Result<herdr_connect_rs::HerdrTab, String> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let tab = listed_tab(tab_id)?;
            if !herdr_connect_rs::is_numeric_label(&tab.label) {
                return Ok(tab);
            }
            if Instant::now() > deadline {
                return Err(format!(
                    "the hc layout never showed tab {tab_id} with its name"
                ));
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    #[cfg(unix)]
    fn discord_tuple(guild: &BlockedCaptureGuild) -> super::ChatConnection<Discord> {
        discord_tuple_with_cache(guild, Arc::new(tokio::sync::Mutex::new(None)))
    }

    #[cfg(unix)]
    fn discord_tuple_with_cache(
        guild: &BlockedCaptureGuild,
        topology_cache: herdr_connect_rs::TopologyCache,
    ) -> super::ChatConnection<Discord> {
        let owner_id = guild.owner_id.clone();
        let chat = Arc::new(Discord::new(
            Arc::clone(&guild.client),
            std::env::var("DISCORD_TOKEN").expect("DISCORD_TOKEN is set"),
            guild.id,
            owner_id.clone(),
            topology_cache,
        ));
        let responder = Arc::new(PermissionResponder::new(Arc::clone(&chat)));
        let identity = herdr_connect_rs::OwnerIdentity {
            display_name: owner_id,
            avatar_url: None,
        };
        (chat, responder, identity)
    }

    #[cfg(unix)]
    fn discord_service_tuple(
        guild: &BlockedCaptureGuild,
    ) -> super::ChatConnection<Discord<Bridge>> {
        let owner_id = guild.owner_id.clone();
        let chat = Arc::new(
            Discord::new(
                Arc::clone(&guild.client),
                std::env::var("DISCORD_TOKEN").expect("DISCORD_TOKEN is set"),
                guild.id,
                owner_id.clone(),
                Arc::new(tokio::sync::Mutex::new(None)),
            )
            .with_scope(ChatScope::Service)
            .with_host(bridge()),
        );
        let responder = Arc::new(PermissionResponder::new(Arc::clone(&chat)));
        let identity = herdr_connect_rs::OwnerIdentity {
            display_name: owner_id,
            avatar_url: None,
        };
        (chat, responder, identity)
    }

    #[cfg(unix)]
    const SUBSCRIBE_PROMPT: &str =
        "Write a 300-word story about a lighthouse keeper. Use no tools.";

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn subscribe_ack_then_status_event_doorbells_list() {
        assert_eq!(
            remaining_tabs(SUBSCRIBE_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .expect("HOME is set");
        let cwd_dir = claude_testrun_dir(&home);
        clear_directory_contents(&cwd_dir).expect("clear the testrun cwd");
        let tab = create_space_tab(
            SUBSCRIBE_LABEL,
            "claude",
            cwd_dir.to_str().expect("temp cwd is valid UTF-8"),
        )
        .await
        .expect("create testrun tab");
        let result = async {
            let mut sub = subscribe_herdr_events().await?;
            hc_bridge::hc(&["send", &tab.pane_id, SUBSCRIBE_PROMPT])?;
            let event = wait_for_event(
                &mut sub,
                &tab.pane_id,
                Some("working"),
                Duration::from_secs(10),
            )
            .await?;
            assert!(
                event.get("cwd").is_none() && event.pointer("/data/cwd").is_none(),
                "status event must not carry cwd: {event}"
            );
            let snapshot = snapshot_for_pane(&tab.pane_id)?;
            assert_eq!(snapshot.agent_status, "working");
            assert!(
                snapshot.cwd.is_some() || snapshot.session.is_some(),
                "doorbell terminal.list must carry cwd or a reported session: {snapshot:?}"
            );
            Ok::<(), String>(())
        }
        .await;
        cleanup_real_claude_session_dir(&home, &tab.pane_id);
        let closed = close_tab(&tab.tab_id);
        let _ = clear_directory_contents(&cwd_dir);
        let tabs_left = remaining_tabs(SUBSCRIBE_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.tab", Some(&tab.tab_id))
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    async fn wait_for_status(
        pane_id: &str,
        statuses: &[&str],
        bound: Duration,
    ) -> Result<AgentSnapshot, String> {
        let start = Instant::now();
        loop {
            match snapshot_for_pane(pane_id) {
                Ok(snapshot) if statuses.contains(&snapshot.agent_status.as_str()) => {
                    return Ok(snapshot);
                }
                Ok(snapshot) => {
                    if start.elapsed() > bound {
                        return Err(format!(
                            "pane {pane_id} did not reach {statuses:?} within {bound:?}, last saw {}",
                            snapshot.agent_status
                        ));
                    }
                }
                Err(error) => {
                    if start.elapsed() > bound {
                        return Err(error);
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[cfg(unix)]
    const LIVE_CAPTURE_LABEL: &str = "testrun-live-capture";

    #[cfg(unix)]
    const LIVE_CAPTURE_FORCE_PROMPT: &str = "Say the word alpha. Then run the shell command \
                                              `sleep 12 && echo beta`. Then say the word gamma.";

    #[cfg(unix)]
    async fn live_capture_tab_fixture(kind: &str) -> Result<(Tab, PathBuf), String> {
        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .map_err(|_| "HOME is unset".to_owned())?;
        let label = format!("{LIVE_CAPTURE_LABEL}-{kind}");
        let cwd_dir = match kind {
            "codex" => codex_testrun_dir(&home),
            _ => claude_testrun_dir(&home),
        };
        clear_directory_contents(&cwd_dir)?;
        let cwd = cwd_dir
            .to_str()
            .ok_or_else(|| "temp cwd is valid UTF-8".to_owned())?;
        let tab = create_space_tab(&label, kind, cwd).await?;
        Ok((tab, cwd_dir))
    }

    #[cfg(unix)]
    async fn thread_messages(
        guild: &BlockedCaptureGuild,
        thread: Id<ChannelMarker>,
    ) -> Result<Vec<(String, bool, Id<MessageMarker>)>, String> {
        let messages = guild
            .client
            .channel_messages(thread)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?;
        Ok(messages
            .into_iter()
            .filter(|message| {
                message.kind != twilight_model::channel::message::MessageType::RecipientAdd
            })
            .map(|message| (message.content, !message.embeds.is_empty(), message.id))
            .collect())
    }

    #[cfg(unix)]
    fn poll_snapshot(
        pane_id: &str,
        bound: Duration,
        done: impl Fn(&AgentSnapshot) -> bool,
    ) -> Result<AgentSnapshot, String> {
        let start = Instant::now();
        loop {
            let past_bound = start.elapsed() > bound;
            match snapshot_for_pane(pane_id) {
                Ok(snapshot) if done(&snapshot) || past_bound => return Ok(snapshot),
                Err(error) if past_bound => return Err(error),
                Ok(_) | Err(_) => {}
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    #[cfg(unix)]
    async fn own(
        snapshot: &AgentSnapshot,
        tabs: &[herdr_connect_rs::HerdrTab],
        connection: &super::ChatConnection<Discord>,
        state: &mut BridgeState<Discord>,
    ) {
        process_snapshot(
            snapshot,
            std::slice::from_ref(snapshot),
            tabs,
            connection,
            state,
        )
        .await;
    }

    #[cfg(unix)]
    async fn live_capture_exercise(
        guild: &BlockedCaptureGuild,
        tab: &Tab,
        kind: &str,
    ) -> Result<(), String> {
        let idle = snapshot_for_pane(&tab.pane_id)?;
        let terminal = idle.terminal_id.clone();

        let matching = matching_tab(&tab.tab_id)?;
        let (tabs, agents) = (std::slice::from_ref(&matching), std::slice::from_ref(&idle));
        let mut state = BridgeState::<Discord>::default();
        let (live_tx, mut live_events) = tokio::sync::mpsc::unbounded_channel();
        state.live_tx = Some(live_tx);
        let connection = discord_tuple(guild);

        own(&idle, tabs, &connection, &mut state).await;
        let route = route_topology(&space_list_result()?, agents, tabs, &terminal)?;
        let topology_cache = Arc::new(tokio::sync::Mutex::new(None));
        let thread = sync_route(
            guild.client.as_ref(),
            guild.id,
            &route,
            &topology_cache,
            &guild.owner_id,
        )
        .await?;
        let mut sub = subscribe_herdr_events().await?;
        submit_owner_prompt(&Hc, &tab.pane_id, LIVE_CAPTURE_FORCE_PROMPT)?;
        wait_for_event(
            &mut sub,
            &tab.pane_id,
            Some("working"),
            Duration::from_secs(15),
        )
        .await?;
        let working = poll_snapshot(&tab.pane_id, Duration::from_secs(10), |s| {
            s.session.is_some()
        })?;
        if working.agent_status != STATUS_WORKING
            || working.session.as_ref().is_none_or(|sn| sn.agent != kind)
        {
            return Err(format!("no confirmed {kind} working session: {working:?}"));
        }
        own(&working, tabs, &connection, &mut state).await;
        let watch_deadline = Instant::now() + Duration::from_secs(5);
        while !state.live_watches.contains_key(terminal.as_str()) && Instant::now() < watch_deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
            own(&working, tabs, &connection, &mut state).await;
        }

        let has_alpha = |messages: &[(String, bool, Id<MessageMarker>)]| {
            messages
                .iter()
                .any(|(content, _, _)| content.to_lowercase().contains("alpha"))
        };
        let mut alpha_before_settle = has_alpha(&thread_messages(guild, thread).await?);
        let settled = loop {
            tokio::select! {
                Some(terminal_id) = live_events.recv() => {
                    handle_live_event(&connection, &terminal_id, &mut state).await;
                    if !alpha_before_settle {
                        alpha_before_settle = has_alpha(&thread_messages(guild, thread).await?);
                    }
                }
                event = wait_for_event(&mut sub, &tab.pane_id, None,
                    Duration::from_secs(30),
                ) => {
                    let event = event?;
                    if matches!(
                        event.pointer(STATUS_STATE_POINTER).and_then(Value::as_str),
                        Some("done" | "idle")
                    ) {
                        break poll_snapshot(&tab.pane_id, Duration::from_secs(2), |_| true)?;
                    }
                }
            }
        };
        if !alpha_before_settle {
            return Err("'alpha' did not appear live before the pane settled".to_owned());
        }
        own(&settled, tabs, &connection, &mut state).await;
        while let Ok(terminal_id) = live_events.try_recv() {
            handle_live_event(&connection, &terminal_id, &mut state).await;
        }
        handle_live_event(&connection, &terminal, &mut state).await;

        let Some(session) = settled.session.clone() else {
            return Err("settled snapshot lost its session".to_owned());
        };
        let log_path = live_log_path(&settled, &session)?.ok_or("no log path yet")?;
        let expected_count = match kind {
            "claude" => read_claude_incremental(&log_path, 0)?.0.len(),
            "codex" => read_codex_incremental(&log_path, 0)?.0.len(),
            other => return Err(format!("unsupported vendor for structural count: {other}")),
        };
        let messages = thread_messages(guild, thread).await?;
        live_texts_match_with_no_card(&messages, expected_count)
    }

    #[cfg(unix)]
    fn live_texts_match_with_no_card(
        messages: &[(String, bool, Id<MessageMarker>)],
        expected_count: usize,
    ) -> Result<(), String> {
        let live = messages.iter().filter(|(_, embed, _)| !embed).count();
        if live != expected_count {
            return Err(format!(
                "expected {expected_count} live messages, got {live} in {messages:?}"
            ));
        }
        if let Some((content, _, _)) = messages.iter().find(|(_, embed, _)| *embed) {
            return Err(format!("a card was posted after live text: {content:?}"));
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn run_live_capture_test(kind: &str) {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        let label = format!("{LIVE_CAPTURE_LABEL}-{kind}");
        assert_eq!(
            remaining_tabs(&label).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );

        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .expect("HOME is set by the real agent terminal environment");
        let created = live_capture_tab_fixture(kind).await;
        let (tab_id, cwd_dir, result, session_cleanup) = match created {
            Ok((tab, cwd_dir)) => {
                let outcome = tokio::time::timeout(
                    Duration::from_secs(180),
                    live_capture_exercise(&guild, &tab, kind),
                )
                .await
                .unwrap_or_else(|_| Err(format!("{kind} live-capture exercise timed out")));
                let session_cleanup = if kind == "codex" {
                    snapshot_for_pane(&tab.pane_id)
                        .map_err(|error| {
                            format!("Codex log path cannot be resolved during cleanup: {error}")
                        })
                        .and_then(|snapshot| {
                            let session = snapshot.session.as_ref().ok_or_else(|| {
                                "Codex log path cannot be resolved during cleanup: no session"
                                    .to_owned()
                            })?;
                            let path = resolve_session_path(&home, &snapshot, session).map_err(
                                |error| {
                                    format!(
                                        "Codex log path cannot be resolved during cleanup: {error}"
                                    )
                                },
                            )?;
                            fs::remove_file(path)
                                .map_err(|error| format!("remove Codex session file: {error}"))
                        })
                } else {
                    if let Ok(snapshot) = snapshot_for_pane(&tab.pane_id)
                        && let Some(session) = snapshot.session.as_ref()
                        && let Ok(path) = resolve_session_path(&home, &snapshot, session)
                        && let Some(parent) = path.parent()
                    {
                        let _ = fs::remove_dir_all(parent);
                    }
                    Ok(())
                };
                (Some(tab.tab_id), Some(cwd_dir), outcome, session_cleanup)
            }
            Err(error) => (None, None, Err(error), Ok(())),
        };
        let closed = tab_id.as_deref().map_or(Ok(()), close_tab);
        if let Some(cwd_dir) = cwd_dir {
            let _ = clear_directory_contents(&cwd_dir);
        }

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left =
            remaining_tabs(&label).expect("the hc layout lists tabs for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.tab", tab_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert!(session_cleanup.is_ok(), "{session_cleanup:?}");
        assert!(result.is_ok(), "{result:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn live_capture_posts_first_live_text_before_settle_for_claude() {
        run_live_capture_test("claude").await;
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn live_capture_posts_first_live_text_before_settle_for_codex() {
        run_live_capture_test("codex").await;
    }

    #[cfg(unix)]
    fn append_claude_assistant_record(path: &Path, text: &str) -> Result<(), String> {
        let record = json!({
            "type": "assistant",
            "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
        });
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(path)
            .map_err(|error| error.to_string())?;
        writeln!(file, "{record}").map_err(|error| error.to_string())
    }

    #[cfg(unix)]
    async fn live_count_once_reply_is_posted(
        guild: &BlockedCaptureGuild,
        thread: Id<ChannelMarker>,
        connection: &super::ChatConnection<Discord>,
        terminal: &str,
        state: &mut BridgeState<Discord>,
    ) -> Result<usize, String> {
        let reply_deadline = Instant::now() + Duration::from_secs(30);
        loop {
            handle_live_event(connection, terminal, state).await;
            let live: Vec<_> = thread_messages(guild, thread)
                .await?
                .into_iter()
                .filter(|(_, embed, _)| !embed)
                .collect();
            if live.iter().any(|(content, _, _)| {
                content.to_lowercase().contains("gamma")
                    && !content.contains(LIVE_CAPTURE_FORCE_PROMPT)
            }) {
                return Ok(live.len());
            }
            if Instant::now() >= reply_deadline {
                return Err(format!("the reply never reached the thread: {live:?}"));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    #[cfg(unix)]
    async fn live_text_after_settle_exercise(
        guild: &BlockedCaptureGuild,
        tab: &Tab,
        agent_name: &str,
    ) -> Result<(), String> {
        let idle = snapshot_for_pane(&tab.pane_id)?;
        let terminal = idle.terminal_id.clone();
        let matching = matching_tab(&tab.tab_id)?;
        let tabs = std::slice::from_ref(&matching);
        let mut state = BridgeState::<Discord>::default();
        let (live_tx, mut live_events) = tokio::sync::mpsc::unbounded_channel();
        state.live_tx = Some(live_tx);
        let connection = discord_tuple(guild);

        own(&idle, tabs, &connection, &mut state).await;
        let spaces = space_list_result()?;
        let route = route_topology(&spaces, std::slice::from_ref(&idle), tabs, &terminal)?;
        let topology_cache = Arc::new(tokio::sync::Mutex::new(None));
        let thread = sync_route(
            guild.client.as_ref(),
            guild.id,
            &route,
            &topology_cache,
            &guild.owner_id,
        )
        .await?;
        let mut sub = subscribe_herdr_events().await?;
        submit_owner_prompt(&Hc, &tab.pane_id, LIVE_CAPTURE_FORCE_PROMPT)?;
        wait_for_event(
            &mut sub,
            &tab.pane_id,
            Some("working"),
            Duration::from_secs(15),
        )
        .await?;
        let working = poll_snapshot(&tab.pane_id, Duration::from_secs(10), |s| {
            s.session.is_some()
        })?;
        if working.agent_status != STATUS_WORKING
            || working
                .session
                .as_ref()
                .is_none_or(|sn| sn.agent != "claude")
        {
            return Err(format!("no confirmed claude working session: {working:?}"));
        }
        own(&working, tabs, &connection, &mut state).await;
        let watch_deadline = Instant::now() + Duration::from_secs(5);
        while !state.live_watches.contains_key(terminal.as_str()) && Instant::now() < watch_deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
            own(&working, tabs, &connection, &mut state).await;
        }

        let settled = loop {
            tokio::select! {
                Some(terminal_id) = live_events.recv() => {
                    handle_live_event(&connection, &terminal_id, &mut state).await;
                }
                event = wait_for_event(&mut sub, &tab.pane_id, None,
                    Duration::from_secs(30),
                ) => {
                    let event = event?;
                    if matches!(
                        event.pointer(STATUS_STATE_POINTER).and_then(Value::as_str),
                        Some("done" | "idle")
                    ) {
                        break poll_snapshot(&tab.pane_id, Duration::from_secs(2), |_| true)?;
                    }
                }
            }
        };
        own(&settled, tabs, &connection, &mut state).await;
        while let Ok(terminal_id) = live_events.try_recv() {
            handle_live_event(&connection, &terminal_id, &mut state).await;
        }
        let live_before =
            live_count_once_reply_is_posted(guild, thread, &connection, &terminal, &mut state)
                .await?;

        let Some(session) = settled.session.clone() else {
            return Err("settled snapshot lost its session".to_owned());
        };
        let log_path = live_log_path(&settled, &session)?.ok_or("no log path yet")?;
        let marker = format!("post-settle-{agent_name}");
        append_claude_assistant_record(&log_path, &marker)?;
        handle_live_event(&connection, &terminal, &mut state).await;

        let messages = thread_messages(guild, thread).await?;
        let live: Vec<_> = messages.iter().filter(|(_, embed, _)| !embed).collect();
        if !live.iter().any(|(content, _, _)| content.contains(&marker)) {
            return Err(format!(
                "assistant text appended after settle was not posted: {messages:?}"
            ));
        }
        if live.len() != live_before + 1 {
            return Err(format!(
                "expected exactly one new live message after settle, before={live_before} \
                 after={} in {messages:?}",
                live.len()
            ));
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn live_text_after_settle_posts_and_does_not_repeat() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        let label = format!("{LIVE_CAPTURE_LABEL}-claude");
        assert_eq!(
            remaining_tabs(&label).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );

        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .expect("HOME is set by the real agent terminal environment");
        let created = live_capture_tab_fixture("claude").await;
        let (tab_id, cwd_dir, result) = match created {
            Ok((tab, cwd_dir)) => {
                let agent_name = format!(
                    "settle-{}",
                    agent_name_nonce().expect("system clock is after unix epoch")
                );
                let outcome = tokio::time::timeout(
                    Duration::from_secs(180),
                    live_text_after_settle_exercise(&guild, &tab, &agent_name),
                )
                .await
                .unwrap_or_else(|_| Err("live-text-after-settle exercise timed out".to_owned()));
                if let Ok(snapshot) = snapshot_for_pane(&tab.pane_id)
                    && let Some(session) = snapshot.session.as_ref()
                    && let Ok(path) = resolve_session_path(&home, &snapshot, session)
                    && let Some(parent) = path.parent()
                {
                    let _ = fs::remove_dir_all(parent);
                }
                (Some(tab.tab_id), Some(cwd_dir), outcome)
            }
            Err(error) => (None, None, Err(error)),
        };
        let closed = tab_id.as_deref().map_or(Ok(()), close_tab);
        if let Some(cwd_dir) = cwd_dir {
            let _ = clear_directory_contents(&cwd_dir);
        }

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left =
            remaining_tabs(&label).expect("the hc layout lists tabs for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.tab", tab_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
    }

    #[cfg(unix)]
    enum TerminalPromptSubmission {
        Terminal,
        Discord,
    }

    #[cfg(unix)]
    #[derive(Clone, Copy)]
    struct TerminalPromptFixture<'a> {
        tab: &'a Tab,
        vendor: &'static str,
        connection: &'a super::ChatConnection<Discord>,
        tabs: &'a [herdr_connect_rs::HerdrTab],
        terminal: &'a str,
    }

    #[cfg(unix)]
    async fn wait_for_readable_capture(settled: &AgentSnapshot) -> Result<(), String> {
        let home = std::env::var("HOME").map_err(|error| error.to_string())?;
        let capture_deadline = Instant::now() + Duration::from_secs(10);
        let session = settled
            .session
            .as_ref()
            .ok_or("settled pane has no session")?;
        while let Err(error) = capture_for_with_search_root(settled, session, Path::new(&home)) {
            if Instant::now() >= capture_deadline {
                return Err(format!(
                    "reply capture never became readable before settle: {error}"
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn run_terminal_prompt_turn(
        fixture: &TerminalPromptFixture<'_>,
        state: &mut BridgeState<Discord>,
        live_events: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
        submission: TerminalPromptSubmission,
        prompt: &str,
    ) -> Result<(), String> {
        let TerminalPromptFixture {
            tab,
            vendor,
            connection,
            tabs,
            terminal,
        } = *fixture;
        let mut sub = subscribe_herdr_events().await?;
        let submit_task: tokio::task::JoinHandle<Result<(), String>> = match submission {
            TerminalPromptSubmission::Terminal => {
                let pane_id = tab.pane_id.clone();
                let prompt = prompt.to_owned();
                tokio::task::spawn_blocking(move || send_and_wait(&pane_id, &prompt))
            }
            TerminalPromptSubmission::Discord => {
                let pane_id = tab.pane_id.clone();
                let prompt = prompt.to_owned();
                tokio::task::spawn_blocking(move || {
                    submit_owner_prompt(&Hc, &pane_id, &prompt).map(drop)
                })
            }
        };
        wait_for_event(
            &mut sub,
            &tab.pane_id,
            Some(STATUS_WORKING),
            Duration::from_secs(15),
        )
        .await?;
        let working = poll_snapshot(&tab.pane_id, Duration::from_secs(10), |snapshot| {
            snapshot.session.is_some()
        })?;
        if working.agent_status != STATUS_WORKING
            || working
                .session
                .as_ref()
                .is_none_or(|session| session.agent != vendor)
        {
            return Err(format!(
                "no confirmed {vendor} working session: {working:?}"
            ));
        }
        own(&working, tabs, connection, state).await;
        let watch_deadline = Instant::now() + Duration::from_secs(5);
        while !state.live_watches.contains_key(terminal) && Instant::now() < watch_deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
            own(&working, tabs, connection, state).await;
        }
        loop {
            tokio::select! {
                Some(event_terminal) = live_events.recv() => {
                    handle_live_event(connection, &event_terminal, state).await;
                }
                event = wait_for_event(&mut sub, &tab.pane_id, None,
                    Duration::from_secs(30),
                ) => {
                    let event = event?;
                    if matches!(
                        event.pointer(STATUS_STATE_POINTER).and_then(Value::as_str),
                        Some(STATUS_DONE | STATUS_IDLE)
                    ) {
                        break;
                    }
                }
            }
        }
        let settled = poll_snapshot(&tab.pane_id, Duration::from_secs(2), |_| true)?;
        submit_task
            .await
            .map_err(|error| format!("prompt task failed: {error}"))??;
        wait_for_readable_capture(&settled).await?;
        own(&settled, tabs, connection, state).await;
        while let Ok(event_terminal) = live_events.try_recv() {
            handle_live_event(connection, &event_terminal, state).await;
        }
        handle_live_event(connection, terminal, state).await;
        Ok(())
    }

    #[cfg(unix)]
    async fn run_queued_prompt_turns(
        fixture: &TerminalPromptFixture<'_>,
        guild: &BlockedCaptureGuild,
        thread: Id<ChannelMarker>,
        state: &mut BridgeState<Discord>,
        live_events: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
        prompts: [&str; 2],
        queued_reply: &str,
    ) -> Result<bool, String> {
        let [long_prompt, queued_prompt] = prompts;
        let TerminalPromptFixture {
            tab,
            vendor,
            connection,
            tabs,
            terminal,
            ..
        } = *fixture;
        let mut sub = subscribe_herdr_events().await?;
        let first_pane = tab.pane_id.clone();
        let first_prompt = long_prompt.to_owned();
        let first_task = tokio::task::spawn_blocking(move || {
            submit_owner_prompt(&Hc, &first_pane, &first_prompt).map(drop)
        });
        wait_for_event(
            &mut sub,
            &tab.pane_id,
            Some(STATUS_WORKING),
            Duration::from_secs(15),
        )
        .await?;
        let working = poll_snapshot(&tab.pane_id, Duration::from_secs(10), |snapshot| {
            snapshot.session.is_some()
        })?;
        if working.agent_status != STATUS_WORKING
            || working
                .session
                .as_ref()
                .is_none_or(|session| session.agent != vendor)
        {
            return Err(format!(
                "no confirmed {vendor} working session: {working:?}"
            ));
        }
        own(&working, tabs, connection, state).await;
        let watch_deadline = Instant::now() + Duration::from_secs(5);
        while !state.live_watches.contains_key(terminal) && Instant::now() < watch_deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
            own(&working, tabs, connection, state).await;
        }
        let queued_pane = tab.pane_id.clone();
        let queued_text = queued_prompt.to_owned();
        let queued_task = tokio::task::spawn_blocking(move || {
            submit_owner_prompt(&Hc, &queued_pane, &queued_text).map(drop)
        });
        loop {
            tokio::select! {
                Some(event_terminal) = live_events.recv() => {
                    handle_live_event(connection, &event_terminal, state).await;
                }
                event = wait_for_event(&mut sub, &tab.pane_id, None,
                    Duration::from_secs(90),
                ) => {
                    let event = event?;
                    if matches!(
                        event.pointer(STATUS_STATE_POINTER).and_then(Value::as_str),
                        Some(STATUS_DONE | STATUS_IDLE)
                    ) {
                        let settled = poll_snapshot(&tab.pane_id, Duration::from_secs(2), |_| true)?;
                        wait_for_readable_capture(&settled).await?;
                        own(&settled, tabs, connection, state).await;
                        while let Ok(event_terminal) = live_events.try_recv() {
                            handle_live_event(connection, &event_terminal, state).await;
                        }
                        handle_live_event(connection, terminal, state).await;
                        let messages = thread_full_messages(guild, thread).await?;
                        if vendor == VENDOR_CODEX {
                            if first_task.is_finished() && queued_task.is_finished() {
                                break;
                            }
                        } else if messages.iter().any(|message| {
                            message.webhook_id.is_none() && message.content == queued_reply
                        }) {
                            break;
                        }
                    }
                }
            }
        }
        first_task
            .await
            .map_err(|error| format!("first prompt task failed: {error}"))??;
        let result = queued_task
            .await
            .map_err(|error| format!("queued prompt task failed: {error}"))?;
        queued_prompt_was_submitted(vendor, result)
    }

    #[cfg(unix)]
    fn queued_prompt_was_submitted(
        vendor: &str,
        result: Result<(), String>,
    ) -> Result<bool, String> {
        match result {
            Ok(()) => Ok(true),
            Err(error)
                if vendor == VENDOR_CODEX
                    && error.starts_with("hc terminal.send failed:")
                    && error.contains("still starting: its output has not settled") =>
            {
                println!("observed: working Codex prompt refused: {error}");
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    #[cfg(unix)]
    async fn queued_prompt_exercise(
        fixture: &TerminalPromptFixture<'_>,
        guild: &BlockedCaptureGuild,
        thread: Id<ChannelMarker>,
        state: &mut BridgeState<Discord>,
        live_events: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
        nonce: &str,
    ) -> Result<(), String> {
        let vendor = fixture.vendor;
        let long_reply = format!("terminal-origin-{vendor}-long-{nonce}");
        let long_prompt = format!(
            "Do not use any tools or shell commands. Write directly in your assistant response. List the numbers from 1 to 300, one per line. On the last line write exactly: {long_reply}"
        );
        let queued_reply = format!("terminal-origin-{vendor}-queued-{nonce}");
        let queued_prompt = format!("Reply with exactly: {queued_reply}");
        let submitted = run_queued_prompt_turns(
            fixture,
            guild,
            thread,
            state,
            live_events,
            [&long_prompt, &queued_prompt],
            &queued_reply,
        )
        .await?;
        let messages = thread_full_messages(guild, thread).await?;
        assert_prompt_was_not_mirrored(&messages, &long_prompt)?;
        assert_prompt_was_not_mirrored(&messages, &queued_prompt)?;
        if vendor == VENDOR_CODEX {
            let snapshot = snapshot_for_pane(&fixture.tab.pane_id)?;
            let session = snapshot
                .session
                .as_ref()
                .ok_or("Codex session is missing")?;
            let home = std::env::var("HOME").map_err(|error| error.to_string())?;
            let path = resolve_session_path(Path::new(&home), &snapshot, session)
                .map_err(|error| error.to_string())?;
            let (prompts, _) = read_new_terminal_prompts(&path, Follower::Codex(0))?;
            let logged = prompts
                .iter()
                .any(|(prompt, _)| prompt.trim() == queued_prompt);
            if logged != submitted {
                return Err(format!(
                    "working Codex prompt submitted={submitted}, native prompt logged={logged}"
                ));
            }
            if !submitted
                && herdr_connect_rs::take_owner_prompt_suppression(
                    &fixture.tab.pane_id,
                    &queued_prompt,
                )
            {
                return Err("refused Codex prompt left an echo suppression marker".to_owned());
            }
            println!(
                "observed: working Codex prompt submitted={submitted}, native prompt logged={logged}, neither owner prompt mirrored"
            );
            Ok(())
        } else {
            assert_queued_reply_follows_first_reply(&messages, &long_reply, &queued_reply)
        }
    }

    #[cfg(unix)]
    fn assert_queued_reply_follows_first_reply(
        messages: &[twilight_model::channel::Message],
        first_reply: &str,
        queued_reply: &str,
    ) -> Result<(), String> {
        let mut sorted: Vec<_> = messages.iter().collect();
        sorted.sort_by_key(|message| message.id);
        let plain_positions = |matches: &dyn Fn(&str) -> bool| -> Vec<usize> {
            sorted
                .iter()
                .enumerate()
                .filter(|(_, message)| message.webhook_id.is_none() && matches(&message.content))
                .map(|(position, _)| position)
                .collect()
        };
        let first = plain_positions(&|content| content.contains(first_reply));
        let queued = plain_positions(&|content| content == queued_reply);
        let ([first], [queued]) = (first.as_slice(), queued.as_slice()) else {
            let plain: Vec<_> = sorted
                .iter()
                .filter(|message| message.webhook_id.is_none())
                .map(|message| message.content.as_str())
                .collect();
            return Err(format!(
                "expected one first reply and one queued reply, found {} and {}; plain messages: {plain:?}",
                first.len(),
                queued.len()
            ));
        };
        if first >= queued {
            return Err(
                "the queued prompt's reply did not follow the first turn's reply".to_owned(),
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn thread_messages_once_replied(
        fixture: &TerminalPromptFixture<'_>,
        guild: &BlockedCaptureGuild,
        thread: Id<ChannelMarker>,
        state: &mut BridgeState<Discord>,
        reply: &str,
    ) -> Result<Vec<twilight_model::channel::Message>, String> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let messages = thread_full_messages(guild, thread).await?;
            let replied = messages
                .iter()
                .any(|message| message.webhook_id.is_none() && message.content == reply);
            if replied || Instant::now() >= deadline {
                return Ok(messages);
            }
            handle_live_event(fixture.connection, fixture.terminal, state).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    #[cfg(unix)]
    async fn thread_full_messages(
        guild: &BlockedCaptureGuild,
        thread: Id<ChannelMarker>,
    ) -> Result<Vec<twilight_model::channel::Message>, String> {
        guild
            .client
            .channel_messages(thread)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())
    }

    #[cfg(unix)]
    fn assert_terminal_prompt_mirrored_before_reply(
        messages: &[twilight_model::channel::Message],
        prompt: &str,
        reply: &str,
        owner_display_name: &str,
    ) -> Result<(), String> {
        let mut sorted: Vec<_> = messages.iter().collect();
        sorted.sort_by_key(|message| message.id);
        let mirrored: Vec<_> = sorted
            .iter()
            .filter(|message| message.webhook_id.is_some() && message.content == prompt)
            .collect();
        let [mirrored] = mirrored.as_slice() else {
            return Err(format!(
                "expected exactly one mirrored prompt message, found {}",
                mirrored.len()
            ));
        };
        if mirrored.author.name != owner_display_name {
            return Err(format!(
                "mirrored prompt author was {:?}, expected {owner_display_name:?}",
                mirrored.author.name
            ));
        }
        let prompt_position = sorted
            .iter()
            .position(|message| message.id == mirrored.id)
            .ok_or("mirrored prompt disappeared from the sorted thread")?;
        let reply_position = sorted
            .iter()
            .position(|message| message.webhook_id.is_none() && message.content == reply)
            .ok_or_else(|| format!("assistant reply {reply:?} did not appear in the thread"))?;
        if prompt_position >= reply_position {
            return Err("mirrored prompt did not precede the assistant's reply".to_owned());
        }
        Ok(())
    }

    #[cfg(unix)]
    fn assert_prompt_was_not_mirrored(
        messages: &[twilight_model::channel::Message],
        prompt: &str,
    ) -> Result<(), String> {
        if messages
            .iter()
            .any(|message| message.webhook_id.is_some() && message.content == prompt)
        {
            return Err(format!(
                "prompt {prompt:?} submitted through the bridge's own Discord path was mirrored"
            ));
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn terminal_origin_prompt_exercise(
        guild: &BlockedCaptureGuild,
        tab: &Tab,
        vendor: &'static str,
    ) -> Result<(), String> {
        let idle = snapshot_for_pane(&tab.pane_id)?;
        let terminal = idle.terminal_id.clone();
        let matching = matching_tab(&tab.tab_id)?;
        let tabs = std::slice::from_ref(&matching);
        let (live_tx, mut live_events) = tokio::sync::mpsc::unbounded_channel();
        let mut state = BridgeState {
            live_tx: Some(live_tx),
            ..BridgeState::<Discord>::default()
        };
        let mut connection = discord_tuple(guild);
        own(&idle, tabs, &connection, &mut state).await;

        let spaces = space_list_result()?;
        let route = route_topology(&spaces, std::slice::from_ref(&idle), tabs, &terminal)?;
        let topology_cache = Arc::new(tokio::sync::Mutex::new(None));
        let thread = sync_route(
            guild.client.as_ref(),
            guild.id,
            &route,
            &topology_cache,
            &guild.owner_id,
        )
        .await?;

        connection.2 = fetch_startup_owner_identity(guild.client.as_ref(), &guild.owner_id).await?;
        let nonce = agent_name_nonce()?;
        let fixture = TerminalPromptFixture {
            tab,
            vendor,
            connection: &connection,
            tabs,
            terminal: &terminal,
        };

        let first_reply = format!("terminal-origin-{vendor}-first-{nonce}");
        let first_prompt = format!("Reply with exactly: {first_reply}");
        run_terminal_prompt_turn(
            &fixture,
            &mut state,
            &mut live_events,
            TerminalPromptSubmission::Terminal,
            &first_prompt,
        )
        .await?;
        let first_messages =
            thread_messages_once_replied(&fixture, guild, thread, &mut state, &first_reply).await?;
        assert_terminal_prompt_mirrored_before_reply(
            &first_messages,
            &first_prompt,
            &first_reply,
            &connection.2.display_name,
        )?;

        let mirrored_reply = format!("terminal-origin-{vendor}-mirrored-{nonce}");
        let mirrored_prompt = format!("Reply with exactly: {mirrored_reply}");
        run_terminal_prompt_turn(
            &fixture,
            &mut state,
            &mut live_events,
            TerminalPromptSubmission::Terminal,
            &mirrored_prompt,
        )
        .await?;
        let mirrored_messages =
            thread_messages_once_replied(&fixture, guild, thread, &mut state, &mirrored_reply)
                .await?;
        assert_terminal_prompt_mirrored_before_reply(
            &mirrored_messages,
            &mirrored_prompt,
            &mirrored_reply,
            &connection.2.display_name,
        )?;

        let suppressed_reply = format!("terminal-origin-{vendor}-suppressed-{nonce}");
        let suppressed_prompt = format!("Reply with exactly: {suppressed_reply} ");
        run_terminal_prompt_turn(
            &fixture,
            &mut state,
            &mut live_events,
            TerminalPromptSubmission::Discord,
            &suppressed_prompt,
        )
        .await?;
        let after_suppressed = thread_full_messages(guild, thread).await?;
        assert_prompt_was_not_mirrored(&after_suppressed, suppressed_prompt.trim_end())?;

        queued_prompt_exercise(
            &fixture,
            guild,
            thread,
            &mut state,
            &mut live_events,
            &nonce,
        )
        .await?;
        mid_turn_prompt_exercise(
            &fixture,
            guild,
            thread,
            &mut state,
            &mut live_events,
            &nonce,
        )
        .await
    }

    #[cfg(unix)]
    async fn mid_turn_prompt_exercise(
        fixture: &TerminalPromptFixture<'_>,
        guild: &BlockedCaptureGuild,
        thread: Id<ChannelMarker>,
        state: &mut BridgeState<Discord>,
        live_events: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
        nonce: &str,
    ) -> Result<(), String> {
        let TerminalPromptFixture {
            tab,
            vendor,
            connection,
            tabs,
            terminal,
        } = *fixture;
        if vendor != VENDOR_CLAUDE {
            return Ok(());
        }
        let mid_turn_prompt =
            format!("Reply with exactly: terminal-origin-{vendor}-mid-turn-{nonce}");
        let mut sub = subscribe_herdr_events().await?;
        let pane_id = tab.pane_id.clone();
        let typed = mid_turn_prompt.clone();
        let typing_task = tokio::task::spawn_blocking(move || {
            hc_bridge::hc(&["send", &pane_id, LIVE_CAPTURE_FORCE_PROMPT])?;
            wait_for_running_tool(&pane_id, Duration::from_secs(30))?;
            hc_bridge::hc(&["send", &pane_id, &typed]).map(drop)
        });
        wait_for_event(
            &mut sub,
            &tab.pane_id,
            Some(STATUS_WORKING),
            Duration::from_secs(15),
        )
        .await?;
        let working = poll_snapshot(&tab.pane_id, Duration::from_secs(10), |snapshot| {
            snapshot.session.is_some()
        })?;
        own(&working, tabs, connection, state).await;
        let watch_deadline = Instant::now() + Duration::from_secs(5);
        while !state.live_watches.contains_key(terminal) && Instant::now() < watch_deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
            own(&working, tabs, connection, state).await;
        }
        loop {
            tokio::select! {
                Some(event_terminal) = live_events.recv() => {
                    handle_live_event(connection, &event_terminal, state).await;
                }
                event = wait_for_event(&mut sub, &tab.pane_id, None,
                    Duration::from_secs(90),
                ) => {
                    if typing_task.is_finished() && matches!(
                        event?.pointer(STATUS_STATE_POINTER).and_then(Value::as_str),
                        Some(STATUS_DONE | STATUS_IDLE)
                    ) {
                        break;
                    }
                }
            }
        }
        typing_task
            .await
            .map_err(|error| format!("mid-turn typing task failed: {error}"))??;
        let settled = poll_snapshot(&tab.pane_id, Duration::from_secs(2), |_| true)?;
        wait_for_readable_capture(&settled).await?;
        own(&settled, tabs, connection, state).await;
        while let Ok(event_terminal) = live_events.try_recv() {
            handle_live_event(connection, &event_terminal, state).await;
        }
        handle_live_event(connection, terminal, state).await;
        let messages = thread_full_messages(guild, thread).await?;
        let authors: Vec<&str> = messages
            .iter()
            .filter(|message| message.webhook_id.is_some() && message.content == mid_turn_prompt)
            .map(|message| message.author.name.as_str())
            .collect();
        if authors != [connection.2.display_name.as_str()] {
            return Err(format!(
                "expected the mid-turn prompt mirrored once by {:?}, found authors {authors:?}",
                connection.2.display_name
            ));
        }
        Ok(())
    }

    #[cfg(unix)]
    fn wait_for_running_tool(pane_id: &str, bound: Duration) -> Result<(), String> {
        let deadline = Instant::now() + bound;
        loop {
            let snapshot = snapshot_for_pane(pane_id)?;
            if let Some(session) = snapshot.session.as_ref()
                && let Some(log) = super::live_log_path(&snapshot, session)?
                && has_unanswered_tool_call(&log)?
            {
                return Ok(());
            }
            if Instant::now() > deadline {
                return Err(format!("terminal {pane_id} never logged a running tool"));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    #[cfg(unix)]
    fn has_unanswered_tool_call(log: &Path) -> Result<bool, String> {
        let text = fs::read_to_string(log).map_err(|error| error.to_string())?;
        let mut open = HashSet::new();
        for entry in text
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        {
            let Some(blocks) = entry.pointer("/message/content").and_then(Value::as_array) else {
                continue;
            };
            for block in blocks {
                match block.get("type").and_then(Value::as_str) {
                    Some("tool_use") => {
                        open.extend(block.get("id").and_then(Value::as_str).map(str::to_owned));
                    }
                    Some("tool_result") => {
                        if let Some(id) = block.get("tool_use_id").and_then(Value::as_str) {
                            open.remove(id);
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(!open.is_empty())
    }

    #[cfg(unix)]
    async fn run_terminal_origin_prompt_test(vendor: &'static str) {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        let label = format!("{LIVE_CAPTURE_LABEL}-{vendor}");
        assert_eq!(
            remaining_tabs(&label).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .expect("HOME is set by the real agent terminal environment");
        let created = live_capture_tab_fixture(vendor).await;
        let (tab_id, cwd_dir, result, session_cleanup) = match created {
            Ok((tab, cwd_dir)) => {
                let outcome = terminal_origin_prompt_exercise(&guild, &tab, vendor).await;
                let session_cleanup = match snapshot_for_pane(&tab.pane_id) {
                    Ok(snapshot) => snapshot.session.as_ref().map_or(Ok(()), |session| {
                        resolve_session_path(&home, &snapshot, session)
                            .map_err(|error| error.to_string())
                            .and_then(|path| {
                                fs::remove_file(path).map_err(|error| error.to_string())
                            })
                    }),
                    Err(error) if error.contains("terminal.list has no entry") => Ok(()),
                    Err(error) => Err(error),
                };
                (Some(tab.tab_id), Some(cwd_dir), outcome, session_cleanup)
            }
            Err(error) => (None, None, Err(error), Ok(())),
        };
        let space_id = tab_id
            .as_ref()
            .and_then(|id| matching_tab(id).ok())
            .map(|tab| tab.space_id);
        let closed = tab_id.as_deref().map_or(Ok(()), close_tab);
        if let Some(cwd_dir) = cwd_dir {
            let _ = clear_directory_contents(&cwd_dir);
        }
        if let Some(space_id) = space_id {
            let topic = format!("herdr workspace [{space_id}]");
            if let Ok(channel) = guild_channel_with_topic(&guild, &topic).await {
                guild
                    .client
                    .delete_channel(channel.id)
                    .await
                    .expect("delete owned workspace channel");
            }
            assert_eq!(
                channel_with_topic_is_absent(&guild, &topic).await,
                Ok(true),
                "named zero-leftover check: owned Discord workspace channel"
            );
        }
        let tabs_left = remaining_tabs(&label).expect("the hc layout lists tabs");
        let terminals_left = leftover_terminals("herdr.tab", tab_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert!(session_cleanup.is_ok(), "{session_cleanup:?}");
        assert!(result.is_ok(), "{result:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn terminal_origin_claude_prompt_mirrors_new_prompts_and_suppresses_bridge_submitted_ones()
     {
        run_terminal_origin_prompt_test(VENDOR_CLAUDE).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn terminal_origin_codex_prompt_mirrors_new_prompts_and_suppresses_bridge_submitted_ones()
    {
        run_terminal_origin_prompt_test(VENDOR_CODEX).await;
    }

    #[cfg(unix)]
    const ACTIVITY_LABEL: &str = "testrun-activity";

    #[cfg(unix)]
    const ACTIVITY_FORCE_PROMPT: &str =
        "Run the shell command `echo activity-check`. Then say the word done.";

    #[cfg(unix)]
    async fn activity_tab_fixture(settings_path: &Path) -> Result<(Tab, PathBuf), String> {
        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .map_err(|_| "HOME is unset".to_owned())?;
        let label = format!("{ACTIVITY_LABEL}-claude");
        let cwd_dir = claude_testrun_dir(&home);
        clear_directory_contents(&cwd_dir)?;
        let cwd = cwd_dir
            .to_str()
            .ok_or_else(|| "temp cwd is valid UTF-8".to_owned())?;
        let settings = settings_path
            .to_str()
            .ok_or_else(|| "settings path is valid UTF-8".to_owned())?;
        let argv = claude_argv(&passthrough_env_args(), Some(settings));
        let tab = create_ready_space(&label, "claude", cwd, &argv).await?;
        Ok((tab, cwd_dir))
    }

    #[cfg(unix)]
    fn activity_binary_path() -> Result<PathBuf, String> {
        let current = std::env::current_exe().map_err(|error| error.to_string())?;
        let deps_dir = current
            .parent()
            .ok_or("test binary has no parent directory")?;
        let target_dir = deps_dir
            .parent()
            .ok_or("deps directory has no parent directory")?;
        let candidate = target_dir.join("herdr-connect-rs");
        if candidate.is_file() {
            Ok(candidate)
        } else {
            Err(format!(
                "built herdr-connect-rs binary not found at {}",
                candidate.display()
            ))
        }
    }

    #[cfg(unix)]
    fn write_activity_settings(broker_socket: &Path) -> Result<PathBuf, String> {
        let binary = activity_binary_path()?;
        let binary = binary
            .to_str()
            .ok_or_else(|| "built binary path is valid UTF-8".to_owned())?;
        let socket_arg = broker_socket
            .to_str()
            .ok_or_else(|| "broker socket path is valid UTF-8".to_owned())?;
        let command = format!("{binary} activity --vendor claude --socket {socket_arg}");
        let settings = json!({
            "hooks": {
                "PreToolUse": [
                    {
                        "matcher": "",
                        "hooks": [
                            {"type": "command", "command": command, "async": true}
                        ]
                    }
                ]
            }
        });
        let path = std::env::temp_dir().join(format!(
            "herdr-connect-rs-activity-settings-{}-{}.json",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|error| error.to_string())?
                .as_nanos()
        ));
        fs::write(
            &path,
            serde_json::to_vec(&settings).map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())?;
        Ok(path)
    }

    #[cfg(unix)]
    async fn drive_one_activity_turn(
        pane_id: &str,
        tabs: &[herdr_connect_rs::HerdrTab],
        sub: &mut herdr_connect_rs::HerdrSubscription,
        connection: &super::ChatConnection<Discord>,
        state: &mut BridgeState<Discord>,
        (activity_rx, frames): (
            &mut tokio::sync::mpsc::UnboundedReceiver<herdr_connect_rs::ActivityFrame>,
            &mut Vec<String>,
        ),
        prompt: &str,
    ) -> Result<AgentSnapshot, String> {
        let started = Instant::now();
        submit_owner_prompt(&Hc, pane_id, prompt)?;
        wait_for_event(sub, pane_id, Some("working"), Duration::from_secs(15)).await?;
        let working = poll_snapshot(pane_id, Duration::from_secs(10), |s| s.session.is_some())?;
        own(&working, tabs, connection, state).await;

        let settled = loop {
            tokio::select! {
                Some(frame) = activity_rx.recv() => {
                    frames.push(activity_frame_line(started, &frame, state));
                    super::handle_activity_event(connection, frame, state).await;
                }
                event = wait_for_event(sub, pane_id, None,
                    Duration::from_secs(30),
                ) => {
                    let event = event?;
                    if matches!(
                        event.pointer(STATUS_STATE_POINTER).and_then(Value::as_str),
                        Some("done" | "idle")
                    ) {
                        break poll_snapshot(pane_id, Duration::from_secs(2), |_| true)?;
                    }
                }
            }
        };
        own(&settled, tabs, connection, state).await;
        Ok(settled)
    }

    #[cfg(unix)]
    fn late_activity_frame(vendor: &str, route: &TopologyRoute) -> herdr_connect_rs::ActivityFrame {
        herdr_connect_rs::ActivityFrame {
            kind: herdr_connect_rs::ACTIVITY_KIND.to_owned(),
            vendor: vendor.to_owned(),
            terminal_id: route.pane_id.as_str().into(),
            session_id: "late-frame-synthetic".to_owned(),
            tool: "LateGhost".to_owned(),
            summary: "late-frame-should-be-dropped".to_owned(),
            turn_end: false,
            prompt: false,
        }
    }

    #[cfg(unix)]
    fn activity_frame_line(
        started: Instant,
        frame: &herdr_connect_rs::ActivityFrame,
        state: &BridgeState<Discord>,
    ) -> String {
        format!(
            "+{}ms terminal={} tool={} summary={:?} session={:?} eligible={}",
            started.elapsed().as_millis(),
            frame.terminal_id,
            frame.tool,
            frame.summary.chars().take(40).collect::<String>(),
            frame.session_id.chars().take(16).collect::<String>(),
            state
                .activity_eligible_panes
                .contains(frame.terminal_id.as_str()),
        )
    }

    #[cfg(unix)]
    fn activity_message_rows(
        messages: &[(String, bool, Id<MessageMarker>)],
    ) -> Vec<&(String, bool, Id<MessageMarker>)> {
        let mut rows: Vec<_> = messages
            .iter()
            .filter(|(content, embed, _)| !embed && content.starts_with('⚙'))
            .collect();
        rows.sort_by_key(|(_, _, id)| *id);
        rows
    }

    #[cfg(unix)]
    fn assert_first_turn_activity(
        messages: &[(String, bool, Id<MessageMarker>)],
        frames: &[String],
    ) -> Result<Id<MessageMarker>, String> {
        if let Some((content, _, _)) = messages.iter().find(|(_, embed, _)| *embed) {
            return Err(format!(
                "a card was posted for turn one: {content:?}; frames received: {frames:?}"
            ));
        }
        let rows = activity_message_rows(messages);
        let [(text, _, activity_id)] = rows.as_slice() else {
            return Err(format!(
                "expected exactly one activity message after turn one, thread has {messages:?}; frames received: {frames:?}"
            ));
        };
        if !text.contains("Bash") {
            return Err(format!(
                "activity message did not name Bash: {text}; frames received: {frames:?}"
            ));
        }
        Ok(*activity_id)
    }

    #[cfg(unix)]
    fn assert_second_turn_activity(
        messages: &[(String, bool, Id<MessageMarker>)],
        first_activity_id: Id<MessageMarker>,
        frames: &[String],
    ) -> Result<(), String> {
        let rows = activity_message_rows(messages);
        let [first_row, second_row] = rows.as_slice() else {
            return Err(format!(
                "expected exactly two activity messages after turn two, thread has {messages:?}; frames received: {frames:?}"
            ));
        };
        if first_row.2 != first_activity_id {
            return Err(format!(
                "turn one's activity message changed identity: {first_row:?}; frames received: {frames:?}"
            ));
        }
        if !second_row.0.starts_with("⚙️ 1 ·") {
            return Err(format!(
                "turn two's activity message did not start a fresh count: {}; frames received: {frames:?}",
                second_row.0
            ));
        }
        if !second_row.0.contains("Bash") {
            return Err(format!(
                "turn two's activity message did not name Bash: {}; frames received: {frames:?}",
                second_row.0
            ));
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn activity_hook_exercise(
        guild: &BlockedCaptureGuild,
        tab: &Tab,
        broker_socket: &Path,
    ) -> Result<(), String> {
        let shared_cache: herdr_connect_rs::TopologyCache = Arc::new(tokio::sync::Mutex::new(None));
        let connection = discord_tuple_with_cache(guild, Arc::clone(&shared_cache));
        let mut state = BridgeState::<Discord>::default();
        let mut frames = Vec::new();

        let (activity_tx, mut activity_rx) = tokio::sync::mpsc::unbounded_channel();
        let responder = Arc::clone(&connection.1);
        let broker_socket_owned = broker_socket.to_path_buf();
        let broker_task = tokio::spawn(async move {
            super::run_permission_broker(&broker_socket_owned, responder, activity_tx).await
        });
        let broker_deadline = Instant::now() + Duration::from_secs(2);
        while !broker_socket.exists() && Instant::now() < broker_deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if !broker_socket.exists() {
            broker_task.abort();
            return Err("test broker did not create its socket".to_owned());
        }

        let idle = snapshot_for_pane(&tab.pane_id)?;
        let terminal = idle.terminal_id.clone();
        let matching = matching_tab(&tab.tab_id)?;
        let (tabs, agents) = (std::slice::from_ref(&matching), std::slice::from_ref(&idle));

        own(&idle, tabs, &connection, &mut state).await;
        let route = route_topology(&space_list_result()?, agents, tabs, &terminal)?;
        let thread = sync_route(
            guild.client.as_ref(),
            guild.id,
            &route,
            &shared_cache,
            &guild.owner_id,
        )
        .await?;
        let mut sub = subscribe_herdr_events().await?;

        drive_one_activity_turn(
            &tab.pane_id,
            tabs,
            &mut sub,
            &connection,
            &mut state,
            (&mut activity_rx, &mut frames),
            ACTIVITY_FORCE_PROMPT,
        )
        .await?;
        let after_first_turn = thread_messages(guild, thread).await?;
        let first_activity_id = assert_first_turn_activity(&after_first_turn, &frames)?;

        let late_frame = late_activity_frame(VENDOR_CLAUDE, &route);
        let late_started = Instant::now();
        herdr_connect_rs::send_activity_frame(&late_frame, broker_socket, Duration::from_secs(1))
            .await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let received = tokio::time::timeout_at(deadline, activity_rx.recv())
                .await
                .map_err(|_| "late synthetic frame was not forwarded by the broker".to_owned())?
                .ok_or_else(|| {
                    "activity channel closed before the late frame arrived".to_owned()
                })?;
            frames.push(activity_frame_line(late_started, &received, &state));
            let is_synthetic = received.session_id == late_frame.session_id;
            super::handle_activity_event(&connection, received, &mut state).await;
            if is_synthetic {
                break;
            }
        }
        let after_late_frame = thread_messages(guild, thread).await?;
        if after_late_frame != after_first_turn {
            return Err(format!(
                "late frame changed the thread: before {after_first_turn:?}, after {after_late_frame:?}"
            ));
        }

        drive_one_activity_turn(
            &tab.pane_id,
            tabs,
            &mut sub,
            &connection,
            &mut state,
            (&mut activity_rx, &mut frames),
            ACTIVITY_FORCE_PROMPT,
        )
        .await?;
        broker_task.abort();
        let _ = std::fs::remove_file(broker_socket);

        let after_second_turn = thread_messages(guild, thread).await?;
        assert_second_turn_activity(&after_second_turn, first_activity_id, &frames)
    }

    #[cfg(unix)]
    async fn run_activity_hook_test() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        let label = format!("{ACTIVITY_LABEL}-claude");
        assert_eq!(
            remaining_tabs(&label).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );

        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .expect("HOME is set by the real agent terminal environment");
        let broker_socket = std::env::temp_dir().join(format!(
            "herdr-connect-rs-activity-broker-{}-{}.sock",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        let settings_path = write_activity_settings(&broker_socket)
            .expect("write activity settings for the exercise");
        let created = activity_tab_fixture(&settings_path).await;
        let (tab_id, cwd_dir, result) = match created {
            Ok((tab, cwd_dir)) => {
                let outcome = tokio::time::timeout(
                    Duration::from_secs(300),
                    activity_hook_exercise(&guild, &tab, &broker_socket),
                )
                .await
                .unwrap_or_else(|_| Err("activity hook exercise timed out".to_owned()));
                cleanup_real_claude_session_dir(&home, &tab.pane_id);
                (Some(tab.tab_id), Some(cwd_dir), outcome)
            }
            Err(error) => (None, None, Err(error)),
        };
        let closed = tab_id.as_deref().map_or(Ok(()), close_tab);
        if let Some(cwd_dir) = cwd_dir {
            let _ = clear_directory_contents(&cwd_dir);
        }
        let _ = std::fs::remove_file(&broker_socket);
        let _ = std::fs::remove_file(&settings_path);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left =
            remaining_tabs(&label).expect("the hc layout lists tabs for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.tab", tab_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn activity_hook_keeps_messages_inside_their_turn() {
        run_activity_hook_test().await;
    }

    #[cfg(unix)]
    const QUESTION_FORCE_PROMPT: &str = "Use the AskUserQuestion tool right now. Ask exactly one \
        question with header \"Color\", question text \"Which color?\", and exactly two options: \
        label \"Red\" with description \"The color red\", and label \"Blue\" with description \
        \"The color blue\". multiSelect must be false. Do not do anything else and do not say \
        anything else.";

    #[cfg(unix)]
    const WRAPPED_QUESTION: &str = "Your message is only a pasted kickoff for gauntlet run gk1004b on issue #110 (it reads as if another agent wrote it). It asks for discovery, sizing and a dispatch plan before any code is written, so which mode should I run it in?";

    #[cfg(unix)]
    const WRAPPED_QUESTION_FORCE_PROMPT: &str = "Use the AskUserQuestion tool right now. Ask exactly one question with header \"Gauntlet mode\", question text \"Your message is only a pasted kickoff for gauntlet run gk1004b on issue #110 (it reads as if another agent wrote it). It asks for discovery, sizing and a dispatch plan before any code is written, so which mode should I run it in?\", and exactly two options: label \"Run it as written\" with description \"Execute the kickoff following its stated objectives for discovery, sizing, and dispatch plan\", and label \"Do not run\" with description \"Do not execute the gauntlet run\". multiSelect must be false. Do not do anything else and do not say anything else.";

    #[cfg(unix)]
    const MULTI_QUESTION_FORCE_PROMPT: &str = "Use the AskUserQuestion tool right now. Ask exactly \
        one question with header \"Toppings\", question text \"Which toppings?\", and exactly \
        three options: label \"Cheese\" with description \"Add cheese\", label \"Olives\" with \
        description \"Add olives\", and label \"Mushrooms\" with description \"Add mushrooms\". \
        multiSelect must be true. Do not do anything else and do not say anything else.";

    #[cfg(unix)]
    fn synthetic_component_interaction(
        guild_id: Id<GuildMarker>,
        owner_id: &str,
        channel: &twilight_model::channel::Channel,
        custom_id: &str,
        values: &[&str],
    ) -> Result<twilight_model::application::interaction::Interaction, String> {
        let channel_value = serde_json::to_value(channel).map_err(|error| error.to_string())?;
        let component_type = if values.is_empty() { 2 } else { 3 };
        let payload = json!({
            "id": "1",
            "application_id": "1",
            "authorizing_integration_owners": {},
            "token": "synthetic-test-token",
            "type": 3,
            "guild_id": guild_id.to_string(),
            "channel": channel_value,
            "user": {"id": owner_id, "username": "owner", "discriminator": "0"},
            "data": {
                "custom_id": custom_id,
                "component_type": component_type,
                "values": values,
            },
        });
        serde_json::from_value(payload).map_err(|error| error.to_string())
    }

    #[cfg(unix)]
    fn transcript_question_answer(
        home: &Path,
        snapshot: &AgentSnapshot,
        question: &str,
    ) -> Result<Option<String>, String> {
        let session = snapshot
            .session
            .as_ref()
            .ok_or_else(|| "settled pane has no reported session".to_owned())?;
        let path =
            resolve_session_path(home, snapshot, session).map_err(|error| error.to_string())?;
        let contents = fs::read_to_string(&path).map_err(|error| error.to_string())?;
        Ok(contents.lines().rev().find_map(|line| {
            let record: Value = serde_json::from_str(line).ok()?;
            record
                .get("toolUseResult")?
                .get("answers")?
                .get(question)?
                .as_str()
                .map(str::to_owned)
        }))
    }

    #[cfg(unix)]
    const TWO_QUESTION_FORCE_PROMPT: &str = "Use the AskUserQuestion tool right now, in a single \
        call with exactly two questions. First: header \"Color\", question text \"Which color?\", \
        multiSelect false, and exactly two options: label \"Red\" with description \"The color \
        red\", and label \"Blue\" with description \"The color blue\". Second: header \
        \"Toppings\", question text \"Which toppings?\", multiSelect true, and exactly three \
        options: label \"Cheese\" with description \"Add cheese\", label \"Olives\" with \
        description \"Add olives\", and label \"Mushrooms\" with description \"Add mushrooms\". \
        Do not do anything else and do not say anything else.";

    #[cfg(unix)]
    const TWO_SINGLE_QUESTION_FORCE_PROMPT: &str = "Use the AskUserQuestion tool right now, in a \
        single call with exactly two questions. First: header \"Color\", question text \"Which \
        color?\", multiSelect false, and exactly two options: label \"Red\" with description \
        \"The color red\", and label \"Blue\" with description \"The color blue\". Second: header \
        \"Size\", question text \"Which size?\", multiSelect false, and exactly two options: label \
        \"Small\" with description \"A small one\", and label \"Large\" with description \"A large \
        one\". Do not do anything else and do not say anything else.";

    #[cfg(unix)]
    async fn click_component(
        responder: &Arc<PermissionResponder<Discord>>,
        interaction: twilight_model::application::interaction::Interaction,
    ) -> Result<(), String> {
        let component = responder
            .chat()
            .component(interaction)
            .ok_or("not a component")?;
        Box::pin(herdr_connect_rs::handle_component(
            Arc::clone(responder),
            component,
        ))
        .await;
        Ok(())
    }

    #[cfg(unix)]
    async fn card_message_ids(
        guild: &BlockedCaptureGuild,
        thread: Id<ChannelMarker>,
    ) -> Result<Vec<Id<MessageMarker>>, String> {
        Ok(thread_messages(guild, thread)
            .await?
            .into_iter()
            .filter(|(_, has_embed, _)| *has_embed)
            .map(|(_, _, id)| id)
            .collect())
    }

    #[cfg(unix)]
    struct CodexTestHome {
        root: PathBuf,
        codex_home: PathBuf,
        socket: PathBuf,
        original_home: Option<std::ffi::OsString>,
        home_changed: bool,
    }

    #[cfg(unix)]
    impl CodexTestHome {
        fn create(cwd: &Path) -> Result<Self, String> {
            let root = std::env::temp_dir().join(format!(
                "hcr-codex-{}-{}",
                std::process::id(),
                agent_name_nonce()?
            ));
            fs::create_dir(&root).map_err(|error| error.to_string())?;
            let codex_home = root.join(".codex-testrun");
            let socket = root.join("broker.sock");
            let created = Self {
                root,
                codex_home: codex_home.clone(),
                socket,
                original_home: None,
                home_changed: false,
            };
            fs::create_dir_all(&codex_home).map_err(|error| error.to_string())?;
            created.write_files(cwd)?;
            Ok(created)
        }

        fn write_files(&self, cwd: &Path) -> Result<(), String> {
            let binary = activity_binary_path()?;
            let binary = binary.to_str().ok_or("hook binary path is valid UTF-8")?;
            let socket = self.socket.to_str().ok_or("socket path is valid UTF-8")?;
            let hooks_path = self.codex_home.join("hooks.json");
            let hooks_path_str = hooks_path.to_str().ok_or("hooks path is valid UTF-8")?;
            let cwd = cwd.to_str().ok_or("cwd is valid UTF-8")?;
            let events = [
                (
                    "PreToolUse",
                    "pre_tool_use",
                    Some(""),
                    format!("{binary:?} activity --vendor codex --socket {socket:?}"),
                    5_u64,
                ),
                (
                    "PermissionRequest",
                    "permission_request",
                    Some("Bash"),
                    format!("{binary:?} hook --vendor codex --socket {socket:?}"),
                    600,
                ),
            ];
            let mut hooks = serde_json::Map::new();
            let mut config = format!(
                "[features]\nhooks = true\n\n[projects.{cwd:?}]\ntrust_level = \"trusted\"\n"
            );
            for (event, snake, matcher, command, timeout) in events {
                let handler = serde_json::json!({
                    "type": "command",
                    "command": command,
                    "timeout": timeout,
                });
                let mut group = serde_json::json!({ "hooks": [handler] });
                if let Some(matcher) = matcher {
                    group["matcher"] = serde_json::json!(matcher);
                }
                hooks.insert(event.to_owned(), serde_json::json!([group]));
                let mut identity = serde_json::json!({
                    "event_name": snake,
                    "hooks": [{
                        "async": false,
                        "command": command,
                        "timeout": timeout,
                        "type": "command",
                    }],
                });
                if let Some(matcher) = matcher {
                    identity["matcher"] = serde_json::json!(matcher);
                }
                let digest =
                    <sha2::Sha256 as sha2::Digest>::digest(identity.to_string().as_bytes());
                let hash = hex::encode(digest);
                std::fmt::Write::write_fmt(
                    &mut config,
                    format_args!(
                        "\n[hooks.state.\"{hooks_path_str}:{snake}:0:0\"]\ntrusted_hash = \"sha256:{hash}\"\n"
                    ),
                )
                .map_err(|error| error.to_string())?;
            }
            fs::write(
                &hooks_path,
                serde_json::json!({ "hooks": hooks }).to_string(),
            )
            .map_err(|error| error.to_string())?;
            fs::write(self.codex_home.join("config.toml"), config)
                .map_err(|error| error.to_string())?;
            let account = std::env::var_os("CODEX_HOME")
                .map(PathBuf::from)
                .ok_or("CODEX_HOME is required for the real Codex account")?;
            std::os::unix::fs::symlink(account.join("auth.json"), self.codex_home.join("auth.json"))
                .map_err(|error| error.to_string())
        }

        fn env_args(&self) -> Result<Vec<String>, String> {
            let codex_home = self
                .codex_home
                .to_str()
                .ok_or("codex home path is valid UTF-8")?;
            let mut args = passthrough_env_args();
            args.retain(|arg| !arg.starts_with("CODEX_HOME="));
            args.push(format!("CODEX_HOME={codex_home}"));
            Ok(args)
        }

        fn point_home_at_root(&mut self) {
            self.original_home = std::env::var_os("HOME");
            self.home_changed = true;
            unsafe {
                std::env::set_var("HOME", &self.root);
            }
        }
    }

    #[cfg(unix)]
    impl Drop for CodexTestHome {
        fn drop(&mut self) {
            if self.home_changed {
                unsafe {
                    match self.original_home.take() {
                        Some(original) => std::env::set_var("HOME", original),
                        None => std::env::remove_var("HOME"),
                    }
                }
            }
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[cfg(unix)]
    async fn codex_activity_tab_fixture(
        label: &str,
        test_home: &CodexTestHome,
    ) -> Result<(Tab, PathBuf), String> {
        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .map_err(|_| "HOME is unset".to_owned())?;
        let cwd_dir = codex_testrun_dir(&home);
        clear_directory_contents(&cwd_dir)?;
        let cwd = cwd_dir
            .to_str()
            .ok_or_else(|| "temp cwd is valid UTF-8".to_owned())?;
        let tab = create_space_tab_with_env(label, "codex", cwd, &test_home.env_args()?).await?;
        Ok((tab, cwd_dir))
    }

    #[cfg(unix)]
    fn cleanup_real_codex_session_file(home: &Path, pane_id: &str) {
        let Ok(snapshot) = snapshot_for_pane(pane_id) else {
            return;
        };
        let Some(session) = snapshot.session.as_ref() else {
            return;
        };
        if let Ok(path) = resolve_session_path(home, &snapshot, session) {
            let _ = fs::remove_file(path);
        }
    }

    #[cfg(unix)]
    struct RemoveSocketOnDrop<'a> {
        socket: &'a Path,
        broker: tokio::task::AbortHandle,
    }

    #[cfg(unix)]
    impl Drop for RemoveSocketOnDrop<'_> {
        fn drop(&mut self) {
            self.broker.abort();
            let _ = std::fs::remove_file(self.socket);
        }
    }

    #[cfg(unix)]
    async fn codex_activity_hook_exercise(
        guild: &BlockedCaptureGuild,
        tab: &Tab,
        broker_socket: &Path,
    ) -> Result<(), String> {
        let shared_cache: herdr_connect_rs::TopologyCache = Arc::new(tokio::sync::Mutex::new(None));
        let connection = discord_tuple_with_cache(guild, Arc::clone(&shared_cache));
        let mut state = BridgeState::<Discord>::default();
        let mut frames = Vec::new();

        let (activity_tx, mut activity_rx) = tokio::sync::mpsc::unbounded_channel();
        let responder = Arc::clone(&connection.1);
        let broker_socket_owned = broker_socket.to_path_buf();
        let mut broker_task = tokio::spawn(async move {
            super::run_permission_broker(&broker_socket_owned, responder, activity_tx).await
        });
        let _remove_socket_on_drop = RemoveSocketOnDrop {
            socket: broker_socket,
            broker: broker_task.abort_handle(),
        };
        let broker_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if broker_socket.exists() {
                break;
            }
            if Instant::now() >= broker_deadline {
                return Err("test broker did not create its socket".to_owned());
            }
            tokio::select! {
                () = tokio::time::sleep(Duration::from_millis(10)) => {}
                joined = &mut broker_task => {
                    return Err(format!("test broker exited before binding: {joined:?}"));
                }
            }
        }

        let idle = snapshot_for_pane(&tab.pane_id)?;
        let terminal = idle.terminal_id.clone();
        let matching = matching_tab(&tab.tab_id)?;
        let (tabs, agents) = (std::slice::from_ref(&matching), std::slice::from_ref(&idle));

        own(&idle, tabs, &connection, &mut state).await;
        let route = route_topology(&space_list_result()?, agents, tabs, &terminal)?;
        let thread = connection.0.sync_route(&route).await?;
        let mut sub = subscribe_herdr_events().await?;

        drive_one_activity_turn(
            &tab.pane_id,
            tabs,
            &mut sub,
            &connection,
            &mut state,
            (&mut activity_rx, &mut frames),
            ACTIVITY_FORCE_PROMPT,
        )
        .await?;
        let after_first_turn = thread_messages(guild, thread).await?;
        let first_activity_id = assert_first_turn_activity(&after_first_turn, &frames)?;

        let late_frame = late_activity_frame(VENDOR_CODEX, &route);
        let late_started = Instant::now();
        herdr_connect_rs::send_activity_frame(&late_frame, broker_socket, Duration::from_secs(1))
            .await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let received = tokio::time::timeout_at(deadline, activity_rx.recv())
                .await
                .map_err(|_| "late synthetic frame was not forwarded by the broker".to_owned())?
                .ok_or_else(|| {
                    "activity channel closed before the late frame arrived".to_owned()
                })?;
            frames.push(activity_frame_line(late_started, &received, &state));
            let is_synthetic = received.session_id == "late-frame-synthetic";
            super::handle_activity_event(&connection, received, &mut state).await;
            if is_synthetic {
                break;
            }
        }
        let after_late_frame = thread_messages(guild, thread).await?;
        if after_late_frame != after_first_turn {
            return Err(format!(
                "late frame changed the thread: before {after_first_turn:?}, after {after_late_frame:?}"
            ));
        }

        drive_one_activity_turn(
            &tab.pane_id,
            tabs,
            &mut sub,
            &connection,
            &mut state,
            (&mut activity_rx, &mut frames),
            ACTIVITY_FORCE_PROMPT,
        )
        .await?;
        broker_task.abort();

        let after_second_turn = thread_messages(guild, thread).await?;
        assert_second_turn_activity(&after_second_turn, first_activity_id, &frames)
    }

    #[cfg(unix)]
    async fn run_codex_activity_hook_test() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        let label = format!("{ACTIVITY_LABEL}-codex");
        assert_eq!(
            remaining_tabs(&label).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .expect("HOME is set by the real agent terminal environment");
        let mut test_home = CodexTestHome::create(&codex_testrun_dir(&home))
            .expect("temporary CODEX_HOME is created");
        let broker_socket = test_home.socket.clone();
        let created = codex_activity_tab_fixture(&label, &test_home).await;
        let (tab_id, cwd_dir, result) = match created {
            Ok((tab, cwd_dir)) => {
                test_home.point_home_at_root();
                let outcome = tokio::time::timeout(
                    Duration::from_secs(300),
                    codex_activity_hook_exercise(&guild, &tab, &broker_socket),
                )
                .await
                .unwrap_or_else(|_| Err("codex activity hook exercise timed out".to_owned()));
                cleanup_real_codex_session_file(&test_home.root, &tab.pane_id);
                (Some(tab.tab_id), Some(cwd_dir), outcome)
            }
            Err(error) => (None, None, Err(error)),
        };
        let closed = tab_id.as_deref().map_or(Ok(()), close_tab);
        if let Some(cwd_dir) = cwd_dir {
            let _ = clear_directory_contents(&cwd_dir);
        }

        drop(test_home);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left =
            remaining_tabs(&label).expect("the hc layout lists tabs for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.tab", tab_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn codex_activity_hook_keeps_messages_inside_their_turn() {
        run_codex_activity_hook_test().await;
    }

    #[cfg(unix)]
    fn report_session(pane_id: &str, session_id: &str) -> Result<(), String> {
        herdr_connect_rs::label_terminal(
            &pane_id.into(),
            herdr_connect_rs::SESSION_LABEL,
            session_id,
        )
    }

    #[cfg(unix)]
    fn generate_claude_session_id() -> Result<String, String> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| error.to_string())?
            .as_nanos();
        Ok(format!(
            "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
            std::process::id(),
            (nanos >> 48) & 0xffff,
            (nanos >> 36) & 0xfff,
            (nanos >> 24) & 0xfff,
            nanos & 0xffff_ffff_ffff,
        ))
    }

    #[cfg(unix)]
    fn agent_name_nonce() -> Result<String, String> {
        Ok(SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| error.to_string())?
            .as_millis()
            .to_string())
    }

    #[cfg(unix)]
    fn cleanup_real_claude_session_dir(home: &Path, pane_id: &str) {
        let Ok(snapshot) = snapshot_for_pane(pane_id) else {
            return;
        };
        let Some(session) = snapshot.session.as_ref() else {
            return;
        };
        if let Ok(path) = resolve_session_path(home, &snapshot, session)
            && let Some(parent) = path.parent()
        {
            let _ = fs::remove_dir_all(parent);
        }
    }

    #[cfg(unix)]
    struct ContinuedLive {
        cwd_dir: PathBuf,
        logs_dir: PathBuf,
        new_log: PathBuf,
        snapshot: AgentSnapshot,
        spaces: Vec<HerdrSpace>,
        tabs: Vec<HerdrTab>,
    }

    #[cfg(unix)]
    fn open_continued_rex_tab(label: &str, cwd: &str) -> Result<(String, String, String), String> {
        let output = std::process::Command::new("rex")
            .args([
                "--autostart=false",
                "new",
                label,
                "-c",
                cwd,
                "--window",
                label,
                "--json",
                "--",
                "sleep",
                "3600",
            ])
            .env_remove("REX_SESSION")
            .env_remove("REX_BLOCK")
            .output()
            .map_err(|error| error.to_string())?;
        if !output.status.success() {
            return Err(format!(
                "rex new failed: {}",
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        let created: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
        let text = |pointer: &str| {
            created
                .pointer(pointer)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| format!("rex new returned no {pointer}: {created}"))
        };
        match (
            text("/session_id"),
            text("/initial_windows/0/window_id"),
            text("/initial_windows/0/block_ids/0"),
        ) {
            (Ok(space), Ok(tab), Ok(terminal)) => Ok((space, tab, terminal)),
            (space, tab, terminal) => {
                if let Some(session) = created.pointer("/session_id").and_then(Value::as_str) {
                    let _ = bridge().close_space(session);
                }
                Err(space
                    .err()
                    .or_else(|| tab.err())
                    .or_else(|| terminal.err())
                    .unwrap_or_else(|| "rex new ids missing".to_owned()))
            }
        }
    }

    #[cfg(unix)]
    fn start_continued_claude_workspace(label: &str) -> Result<ContinuedLive, String> {
        let home = PathBuf::from(std::env::var("HOME").map_err(|error| error.to_string())?);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| error.to_string())?
            .as_nanos();
        let cwd_dir = std::env::temp_dir().join(format!("{label}-{nanos}"));
        fs::create_dir_all(&cwd_dir).map_err(|error| error.to_string())?;
        let cwd = cwd_dir
            .to_str()
            .ok_or_else(|| "cwd is valid UTF-8".to_owned())?
            .to_owned();
        let (space_id, tab_id, terminal_id) = match open_continued_rex_tab(label, &cwd) {
            Ok(ids) => ids,
            Err(error) => {
                let _ = fs::remove_dir_all(&cwd_dir);
                return Err(error);
            }
        };
        let old_id = match generate_claude_session_id() {
            Ok(id) => id,
            Err(error) => {
                let _ = bridge().close_space(&space_id);
                let _ = fs::remove_dir_all(&cwd_dir);
                return Err(error);
            }
        };
        let new_id = match generate_claude_session_id() {
            Ok(id) => id,
            Err(error) => {
                let _ = bridge().close_space(&space_id);
                let _ = fs::remove_dir_all(&cwd_dir);
                return Err(error);
            }
        };
        let logs_dir = claude_project_dir(&home, ".claude", &cwd);
        if let Err(error) = fs::create_dir_all(&logs_dir) {
            let _ = bridge().close_space(&space_id);
            let _ = fs::remove_dir_all(&cwd_dir);
            return Err(error.to_string());
        }
        let (_, new_log) = write_named_continued_claude_logs(&logs_dir, &old_id, &new_id);
        Ok(ContinuedLive {
            cwd_dir,
            logs_dir,
            new_log,
            snapshot: AgentSnapshot {
                agent: Some(VENDOR_CLAUDE.to_owned()),
                terminal_id: terminal_id.into(),
                agent_status: STATUS_IDLE.to_owned(),
                tab_id: tab_id.clone().into(),
                space_id: space_id.clone().into(),
                cwd: Some(cwd),
                session: Some(AgentSession {
                    agent: VENDOR_CLAUDE.to_owned(),
                    value: old_id,
                }),
            },
            spaces: vec![HerdrSpace {
                space_id: space_id.clone().into(),
                label: label.to_owned(),
            }],
            tabs: vec![HerdrTab {
                tab_id: tab_id.into(),
                space_id: space_id.into(),
                label: label.to_owned(),
            }],
        })
    }

    #[cfg(unix)]
    fn finish_continued_claude_workspace(live: &ContinuedLive) {
        let _ = bridge().close_space(live.snapshot.space_id.as_str());
        let _ = fs::remove_dir_all(&live.logs_dir);
        let _ = fs::remove_dir_all(&live.cwd_dir);
    }

    #[cfg(unix)]
    async fn archive_testrun_slack<H: Host>(
        slack: &Slack<H>,
        prefix: &str,
    ) -> Result<usize, String> {
        use slack_morphism::prelude::{
            SlackApiConversationsArchiveRequest, SlackApiToken, SlackClient,
            SlackClientHyperConnector,
        };
        let token = SlackApiToken::new(
            std::env::var("SLACK_TEST_BOT_TOKEN")
                .map_err(|_| "SLACK_TEST_BOT_TOKEN is unset".to_owned())?
                .into(),
        );
        let client =
            SlackClient::new(SlackClientHyperConnector::new().map_err(|error| error.to_string())?);
        for channel in slack.channels().await.map_err(String::from)? {
            if channel
                .name
                .as_deref()
                .is_some_and(|name| name.starts_with(prefix))
            {
                client
                    .open_session(&token)
                    .conversations_archive(&SlackApiConversationsArchiveRequest::new(channel.id))
                    .await
                    .map_err(|error| error.to_string())?;
            }
        }
        Ok(slack
            .channels()
            .await
            .map_err(String::from)?
            .into_iter()
            .filter(|channel| {
                channel
                    .name
                    .as_deref()
                    .is_some_and(|name| name.starts_with(prefix))
            })
            .count())
    }

    #[cfg(unix)]
    fn slack_texts(messages: &[slack_morphism::prelude::SlackHistoryMessage]) -> Vec<String> {
        messages
            .iter()
            .filter_map(|message| message.content.text.clone())
            .collect()
    }

    #[cfg(unix)]
    fn copied_texts_absent(contents: &[String]) -> Result<(), String> {
        if contents.iter().any(|text| text.contains("copied prompt"))
            || contents.iter().any(|text| text.contains("copied reply"))
        {
            return Err(format!("copied records were posted again: {contents:?}"));
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn discord_continued_contents(
        guild: &BlockedCaptureGuild,
        live: &ContinuedLive,
    ) -> Result<Vec<String>, String> {
        let route = route_topology(
            &live.spaces,
            std::slice::from_ref(&live.snapshot),
            &live.tabs,
            &live.snapshot.terminal_id,
        )?;
        let channel =
            guild_channel_with_topic(guild, &format!("herdr workspace [{}]", route.space_id))
                .await?;
        let suffix = format!(" [{}]", route.tab_id);
        let thread = active_threads_for_guild(guild)
            .await?
            .into_iter()
            .find(|thread| {
                thread.parent_id == Some(channel.id)
                    && thread
                        .name
                        .as_deref()
                        .is_some_and(|name| name.ends_with(&suffix))
            })
            .ok_or_else(|| "continued log did not create a Discord thread".to_owned())?;
        Ok(thread_full_messages(guild, thread.id)
            .await?
            .into_iter()
            .flat_map(|message| {
                std::iter::once(message.content).chain(
                    message
                        .embeds
                        .into_iter()
                        .flat_map(|embed| [embed.title, embed.description].into_iter().flatten()),
                )
            })
            .collect())
    }

    #[cfg(unix)]
    async fn slack_continued_texts(
        slack: &super::ChatConnection<Slack<Bridge>>,
        live: &ContinuedLive,
    ) -> Result<Vec<String>, String> {
        let route = route_topology(
            &live.spaces,
            std::slice::from_ref(&live.snapshot),
            &live.tabs,
            &live.snapshot.terminal_id,
        )?;
        let channel = slack
            .0
            .sync_route(&route)
            .await
            .map_err(String::from)?
            .channel;
        slack
            .0
            .history(&channel)
            .await
            .map(|messages| slack_texts(&messages))
            .map_err(String::from)
    }

    #[cfg(unix)]
    async fn drive_continued_live<C: Chat>(
        connection: &super::ChatConnection<C>,
        live: &ContinuedLive,
        yield_first: bool,
        post_card: bool,
    ) -> Result<BridgeState<C>, String> {
        let (live_tx, mut live_events) = tokio::sync::mpsc::unbounded_channel();
        let mut state = BridgeState {
            live_tx: Some(live_tx),
            ..BridgeState::<C>::default()
        };
        let agents = std::slice::from_ref(&live.snapshot);
        process_scoped_snapshot(
            &live.snapshot,
            agents,
            &live.spaces,
            &live.tabs,
            connection,
            &mut state,
        )
        .await;
        let terminal = live.snapshot.terminal_id.to_string();
        let (path, _, _) = state
            .terminal_prompt_positions
            .get(&terminal)
            .ok_or_else(|| "continued log was not followed".to_owned())?;
        if path != &live.new_log {
            return Err(format!(
                "followed {}, want {}",
                path.display(),
                live.new_log.display()
            ));
        }
        if yield_first {
            return Ok(state);
        }
        while let Ok(terminal_id) = live_events.try_recv() {
            handle_live_event(connection, &terminal_id, &mut state).await;
        }
        handle_live_event(connection, &terminal, &mut state).await;
        if post_card {
            let mut working = live.snapshot.clone();
            working.agent_status = STATUS_WORKING.to_owned();
            process_scoped_snapshot(
                &working,
                std::slice::from_ref(&working),
                &live.spaces,
                &live.tabs,
                connection,
                &mut state,
            )
            .await;
            let mut blocked = live.snapshot.clone();
            blocked.agent_status = STATUS_BLOCKED.to_owned();
            process_scoped_snapshot(
                &blocked,
                std::slice::from_ref(&blocked),
                &live.spaces,
                &live.tabs,
                connection,
                &mut state,
            )
            .await;
        }
        Ok(state)
    }

    #[cfg(unix)]
    async fn slack_connection() -> Result<super::ChatConnection<Slack<Bridge>>, String> {
        let chat = Arc::new(
            Slack::new(
                std::env::var("SLACK_TEST_BOT_TOKEN")
                    .map_err(|_| "SLACK_TEST_BOT_TOKEN is unset".to_owned())?,
                std::env::var("SLACK_TEST_OWNER_ID")
                    .map_err(|_| "SLACK_TEST_OWNER_ID is unset".to_owned())?,
            )
            .await
            .map_err(String::from)?
            .with_scope(ChatScope::Service)
            .with_host(bridge()),
        );
        let identity = chat.owner_identity().clone();
        Ok((
            Arc::clone(&chat),
            Arc::new(PermissionResponder::new(Arc::clone(&chat))),
            identity,
        ))
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn continued_claude_session_follows_the_newest_log_on_test_chats() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        let label = format!("testrun-continued-follow-{}", std::process::id());
        let slack = slack_connection().await;
        let started = start_continued_claude_workspace(&label);
        let result = async {
            let live = started.as_ref().map_err(Clone::clone)?;
            let discord = discord_service_tuple(&guild);
            drive_continued_live(&discord, live, false, true).await?;
            let contents = discord_continued_contents(&guild, live).await?;
            copied_texts_absent(&contents)?;
            if !contents.iter().any(|text| text.contains("missed prompt"))
                || !contents.iter().any(|text| text.contains("missed reply"))
                || !contents.iter().any(|text| text.contains("Which color?"))
            {
                return Err(format!("newest log was not mirrored: {contents:?}"));
            }
            let slack = slack.as_ref().map_err(Clone::clone)?;
            drive_continued_live(slack, live, false, true).await?;
            let texts = slack_continued_texts(slack, live).await?;
            copied_texts_absent(&texts)?;
            if !texts.iter().any(|text| text.contains("missed prompt"))
                || !texts.iter().any(|text| text.contains("missed reply"))
                || !texts.iter().any(|text| text.contains("Which color?"))
            {
                return Err(format!("newest log was not mirrored on slack: {texts:?}"));
            }
            Ok::<_, String>(())
        }
        .await;
        if let Ok(live) = &started {
            finish_continued_claude_workspace(live);
        }
        let slack_left = match slack {
            Ok(connection) => {
                archive_testrun_slack(connection.0.as_ref(), "testrun-continued-follow").await
            }
            Err(error) => Err(error),
        };
        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(slack_left.unwrap_or(1), 0, "named zero-leftover check");
        assert_eq!(channels_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn continued_claude_log_posts_missed_messages_once_on_test_chats() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        let label = format!("testrun-continued-start-{}", std::process::id());
        let slack = slack_connection().await;
        let started = start_continued_claude_workspace(&label);
        let result = async {
            let live = started.as_ref().map_err(Clone::clone)?;
            let discord = discord_service_tuple(&guild);
            let mut state = drive_continued_live(&discord, live, true, false).await?;
            let first = discord_continued_contents(&guild, live).await?;
            copied_texts_absent(&first)?;
            let posted = first
                .iter()
                .filter(|text| text.contains("missed prompt") || text.contains("missed reply"))
                .count();
            if posted != 1 {
                return Err(format!("catch-up did not yield after one item: {first:?}"));
            }
            let terminal = live.snapshot.terminal_id.to_string();
            while poll_live_event(&discord, &terminal, &mut state).await {}
            let contents = discord_continued_contents(&guild, live).await?;
            copied_texts_absent(&contents)?;
            if !contents.iter().any(|text| text.contains("missed prompt"))
                || !contents.iter().any(|text| text.contains("missed reply"))
            {
                return Err(format!("missed messages were not posted: {contents:?}"));
            }
            let slack = slack.as_ref().map_err(Clone::clone)?;
            drive_continued_live(slack, live, false, false).await?;
            let texts = slack_continued_texts(slack, live).await?;
            copied_texts_absent(&texts)?;
            if !texts.iter().any(|text| text.contains("missed prompt"))
                || !texts.iter().any(|text| text.contains("missed reply"))
            {
                return Err(format!("slack missed messages were not posted: {texts:?}"));
            }
            Ok(())
        }
        .await;
        if let Ok(live) = &started {
            finish_continued_claude_workspace(live);
        }
        let slack_left = match slack {
            Ok(connection) => {
                archive_testrun_slack(connection.0.as_ref(), "testrun-continued-start").await
            }
            Err(error) => Err(error),
        };
        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(slack_left.unwrap_or(1), 0, "named zero-leftover check");
        assert_eq!(channels_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    const STARTUP_TOPOLOGY_LABEL: &str = "testrun-startup-topology";

    #[cfg(unix)]
    async fn startup_topology_sync_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
    ) -> Result<(), String> {
        wait_for_idle_session(&workspace.pane_id)?;
        let listed = snapshot_for_pane(&workspace.pane_id)?;
        let matching = matching_tab(&workspace.tab_id)?;
        let tabs = std::slice::from_ref(&matching);
        let agents = std::slice::from_ref(&listed);

        let route = route_topology(&space_list_result()?, agents, tabs, &listed.terminal_id)?;
        let topic = format!("herdr workspace [{}]", route.space_id);
        if !channel_with_topic_is_absent(guild, &topic).await? {
            return Err("the workspace channel existed before the startup sync".to_owned());
        }
        let connection = discord_tuple(guild);
        let production = production_topology(guild).await?;
        checked_startup_topology(guild, connection.1.chat().as_ref(), agents, tabs).await?;
        expect_production_topology_survives(guild, &production).await?;

        let channel = guild
            .client
            .guild_channels(guild.id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .into_iter()
            .find(|channel| channel.topic.as_deref() == Some(topic.as_str()))
            .ok_or_else(|| "startup sync did not create the workspace channel".to_owned())?;

        let thread_suffix = format!(" [{}]", route.tab_id);
        let threads = guild
            .client
            .active_threads(guild.id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .threads;
        let has_thread = threads.iter().any(|thread| {
            thread.parent_id == Some(channel.id)
                && thread
                    .name
                    .as_deref()
                    .is_some_and(|name| name.ends_with(&thread_suffix))
        });
        if has_thread {
            Ok(())
        } else {
            Err("startup sync did not create the tab thread".to_owned())
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn startup_topology_sync_creates_channel_and_thread() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(STARTUP_TOPOLOGY_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(STARTUP_TOPOLOGY_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-cwd-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create startup-topology test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let created = create_workspace(STARTUP_TOPOLOGY_LABEL, cwd);
        let (space_id, result) = match created {
            Ok(workspace) => {
                let outcome = startup_topology_sync_exercise(&guild, &workspace).await;
                (Some(workspace.id), outcome)
            }
            Err(error) => (None, Err(error)),
        };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(STARTUP_TOPOLOGY_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(STARTUP_TOPOLOGY_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    const PREFETCH_REUSE_LABEL: &str = "testrun-startup-prefetch-reuse";

    #[cfg(unix)]
    async fn startup_topology_prefetch_reuse_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
        tab_b: &Tab,
    ) -> Result<(), String> {
        wait_for_idle_session(&workspace.pane_id)?;
        wait_for_idle_session(&tab_b.pane_id)?;
        let agent_a = snapshot_for_pane(&workspace.pane_id)?;
        let agent_b = snapshot_for_pane(&tab_b.pane_id)?;
        let tabs = [
            matching_tab(&workspace.tab_id)?,
            matching_tab(&tab_b.tab_id)?,
        ];
        let agents = [agent_a.clone(), agent_b.clone()];

        let route_a = route_topology(&space_list_result()?, &agents, &tabs, &agent_a.terminal_id)?;
        let route_b = route_topology(&space_list_result()?, &agents, &tabs, &agent_b.terminal_id)?;
        let topic = format!("herdr workspace [{}]", route_a.space_id);
        if !channel_with_topic_is_absent(guild, &topic).await? {
            return Err("the workspace channel existed before the startup sync".to_owned());
        }
        let connection = discord_tuple(guild);
        let production = production_topology(guild).await?;
        checked_startup_topology(guild, connection.1.chat().as_ref(), &agents, &tabs).await?;
        expect_production_topology_survives(guild, &production).await?;
        let matching_channels: Vec<_> = guild
            .client
            .guild_channels(guild.id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .into_iter()
            .filter(|channel| channel.topic.as_deref() == Some(topic.as_str()))
            .collect();
        let [channel] = matching_channels.as_slice() else {
            return Err(format!(
                "expected exactly one prefetched workspace channel, found {}",
                matching_channels.len()
            ));
        };

        let threads = guild
            .client
            .active_threads(guild.id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .threads;
        let suffix_a = format!(" [{}]", route_a.tab_id);
        let suffix_b = format!(" [{}]", route_b.tab_id);
        let thread_a = threads
            .iter()
            .find(|thread| {
                thread
                    .name
                    .as_deref()
                    .is_some_and(|name| name.ends_with(&suffix_a))
            })
            .ok_or_else(|| "startup sync did not create tab a's thread".to_owned())?;
        let thread_b = threads
            .iter()
            .find(|thread| {
                thread
                    .name
                    .as_deref()
                    .is_some_and(|name| name.ends_with(&suffix_b))
            })
            .ok_or_else(|| "startup sync did not create tab b's thread".to_owned())?;
        if thread_a.parent_id != Some(channel.id) || thread_b.parent_id != Some(channel.id) {
            return Err(
                "both tabs' threads must share the one prefetched workspace channel".to_owned(),
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn startup_topology_prefetch_reuses_one_channel_across_two_tabs() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(PREFETCH_REUSE_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(PREFETCH_REUSE_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-cwd-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create prefetch-reuse test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let created = match create_workspace(PREFETCH_REUSE_LABEL, cwd) {
            Ok(workspace) => match create_tab(PREFETCH_REUSE_LABEL, &workspace.id, cwd) {
                Ok(tab_b) => Ok((workspace, tab_b)),
                Err(error) => Err((Some(workspace.id), error)),
            },
            Err(error) => Err((None, error)),
        };
        let (space_id, result) = match created {
            Ok((workspace, tab_b)) => {
                let space_id = workspace.id.clone();
                let outcome =
                    startup_topology_prefetch_reuse_exercise(&guild, &workspace, &tab_b).await;
                (Some(space_id), outcome)
            }
            Err((space_id, error)) => (space_id, Err(error)),
        };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(PREFETCH_REUSE_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(PREFETCH_REUSE_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[test]
    fn failed_tab_names_are_pruned_with_their_closed_tab() {
        let mut state = BridgeState::<Discord>::default();
        for tab_id in [
            "tb9a2e7c51f03d4b88a1e6c4f7d2b09e15",
            "tbd47b0e3a91c64f25e8b3a7c0f19d6e42",
        ] {
            state
                .failed_tab_names
                .insert(tab_id.to_owned(), TabNamingState::default());
        }
        let current_tabs = HashSet::from(["tbd47b0e3a91c64f25e8b3a7c0f19d6e42".to_owned()]);
        let none = HashSet::new();
        super::prune_departed_state(&mut state, &none, &current_tabs);
        assert_eq!(
            state.failed_tab_names.keys().collect::<Vec<_>>(),
            ["tbd47b0e3a91c64f25e8b3a7c0f19d6e42"]
        );
    }

    #[cfg(unix)]
    const STARTUP_RACE_LABEL: &str = "testrun-startup-race";

    #[cfg(unix)]
    async fn startup_and_delivery_race_exercise(
        guild: &BlockedCaptureGuild,
        tab: &Tab,
    ) -> Result<(), String> {
        wait_for_idle_session(&tab.pane_id)?;
        let listed = snapshot_for_pane(&tab.pane_id)?;
        let matching = matching_tab(&tab.tab_id)?;
        let tabs = std::slice::from_ref(&matching);
        let agents = std::slice::from_ref(&listed);
        let route = route_topology(&space_list_result()?, agents, tabs, &listed.terminal_id)?;

        let shared_cache: herdr_connect_rs::TopologyCache = Arc::new(tokio::sync::Mutex::new(None));
        let connection = discord_tuple_with_cache(guild, Arc::clone(&shared_cache));

        let production = production_topology(guild).await?;
        let startup = checked_startup_topology(guild, connection.1.chat().as_ref(), agents, tabs);
        let delivery = sync_route(
            guild.client.as_ref(),
            guild.id,
            &route,
            &shared_cache,
            &guild.owner_id,
        );
        let (startup_result, delivery_result) = tokio::join!(startup, delivery);
        startup_result?;
        expect_production_topology_survives(guild, &production).await?;
        delivery_result?;

        let threads = guild
            .client
            .active_threads(guild.id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .threads;
        let suffix = format!(" [{}]", route.tab_id);
        let matching_threads: Vec<_> = threads
            .iter()
            .filter(|thread| {
                thread
                    .name
                    .as_deref()
                    .is_some_and(|name| name.ends_with(&suffix))
            })
            .collect();
        if matching_threads.len() == 1 {
            Ok(())
        } else {
            Err(format!(
                "expected exactly one thread for tab {}, found {}",
                route.tab_id,
                matching_threads.len()
            ))
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn startup_and_delivery_sync_race_creates_one_thread() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(STARTUP_RACE_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-cwd-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create startup-race test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let created = create_space_tab(STARTUP_RACE_LABEL, "claude", cwd).await;
        let (tab_id, result) = match created {
            Ok(tab) => {
                let outcome = startup_and_delivery_race_exercise(&guild, &tab).await;
                (Some(tab.tab_id), outcome)
            }
            Err(error) => (None, Err(error)),
        };
        let closed = tab_id.as_deref().map_or(Ok(()), close_tab);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(STARTUP_RACE_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.tab", tab_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    const STALE_CACHE_LABEL: &str = "testrun-stale-cache";

    #[cfg(unix)]
    async fn startup_sweep_stale_cache_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
    ) -> Result<(), String> {
        wait_for_idle_session(&workspace.pane_id)?;
        let listed = snapshot_for_pane(&workspace.pane_id)?;
        let matching = matching_tab(&workspace.tab_id)?;
        let tabs = std::slice::from_ref(&matching);
        let agents = std::slice::from_ref(&listed);
        let route = route_topology(&space_list_result()?, agents, tabs, &listed.terminal_id)?;
        let topic = format!("herdr workspace [{}]", route.space_id);
        if !channel_with_topic_is_absent(guild, &topic).await? {
            return Err("the workspace channel existed before the stale fetch".to_owned());
        }

        let stale = fetch_topology_lists(guild.client.as_ref(), guild.id).await?;
        sync_route(
            guild.client.as_ref(),
            guild.id,
            &route,
            &Arc::new(tokio::sync::Mutex::new(None)),
            &guild.owner_id,
        )
        .await?;
        let shared: herdr_connect_rs::TopologyCache =
            Arc::new(tokio::sync::Mutex::new(Some(stale)));
        let production = production_topology(guild).await?;
        checked_startup_topology(
            guild,
            discord_tuple_with_cache(guild, Arc::clone(&shared))
                .1
                .chat()
                .as_ref(),
            agents,
            tabs,
        )
        .await?;
        expect_production_topology_survives(guild, &production).await?;

        let matching_channels = guild
            .client
            .guild_channels(guild.id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .into_iter()
            .filter(|channel| channel.topic.as_deref() == Some(topic.as_str()))
            .count();
        let suffix = format!(" [{}]", route.tab_id);
        let matching_threads = guild
            .client
            .active_threads(guild.id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .threads
            .into_iter()
            .filter(|thread| {
                thread
                    .name
                    .as_deref()
                    .is_some_and(|name| name.ends_with(&suffix))
            })
            .count();
        if matching_channels == 1 && matching_threads == 1 {
            Ok(())
        } else {
            Err(format!(
                "expected exactly one channel and one thread for workspace {} tab {}, \
                 found {matching_channels} channels and {matching_threads} threads",
                route.space_id, route.tab_id
            ))
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn startup_sweep_with_a_stale_cache_creates_one_channel_and_one_thread() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(STALE_CACHE_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(STALE_CACHE_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-cwd-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create stale-cache test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let created = create_workspace(STALE_CACHE_LABEL, cwd);
        let (space_id, result) = match created {
            Ok(workspace) => {
                let outcome = startup_sweep_stale_cache_exercise(&guild, &workspace).await;
                (Some(workspace.id), outcome)
            }
            Err(error) => (None, Err(error)),
        };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(STALE_CACHE_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(STALE_CACHE_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    async fn guild_channels_for_guild(
        guild: &BlockedCaptureGuild,
    ) -> Result<Vec<twilight_model::channel::Channel>, String> {
        guild
            .client
            .guild_channels(guild.id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())
    }

    #[cfg(unix)]
    async fn sync_test_routes<C: Chat>(
        chat: &C,
        agents: &[AgentSnapshot],
        tabs: &[herdr_connect_rs::HerdrTab],
    ) -> Result<(), String> {
        let mut synced = HashSet::new();
        for agent in agents.iter().filter(|agent| agent.session.is_some()) {
            if synced.insert(&agent.tab_id) {
                let route =
                    route_topology(&space_list_result()?, agents, tabs, &agent.terminal_id)?;
                chat.sync_route(&route).await?;
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn checked_startup_topology<C: Chat>(
        guild: &BlockedCaptureGuild,
        chat: &C,
        agents: &[AgentSnapshot],
        tabs: &[herdr_connect_rs::HerdrTab],
    ) -> Result<(), String> {
        let herdr_connect_rs::Layout {
            spaces: workspaces,
            tabs: live_tabs,
        } = herdr_connect_rs::Host::layout(&herdr_connect_rs::bridge())?;
        let workspace_ids: HashSet<&str> = workspaces
            .iter()
            .map(|workspace| workspace.space_id.as_str())
            .collect();
        let tab_ids: HashSet<&str> = live_tabs.iter().map(|tab| tab.tab_id.as_str()).collect();
        let (channels, threads) = fetch_topology_lists(guild.client.as_ref(), guild.id).await?;
        let absent = herdr_connect_rs::topology_absent_from_herdr(
            guild.client.as_ref(),
            &channels,
            &threads,
            &workspace_ids,
            &tab_ids,
        )
        .await?;
        let protected: Vec<_> = absent
            .iter()
            .filter(|channel| !is_test_channel(channel))
            .map(|channel| {
                format!(
                    "{} ({})",
                    channel.name.as_deref().unwrap_or("<unnamed>"),
                    channel.id
                )
            })
            .collect();
        if !protected.is_empty() {
            return Err(format!(
                "startup sweep refused before deletion of non-testrun topology: {protected:?}"
            ));
        }
        sync_startup_topology(chat, agents, &space_list_result()?, tabs).await;
        Ok(())
    }

    #[cfg(unix)]
    async fn production_topology(
        guild: &BlockedCaptureGuild,
    ) -> Result<HashSet<Id<ChannelMarker>>, String> {
        let channels = guild_channels_for_guild(guild).await?;
        let test_channels: HashSet<Id<ChannelMarker>> = channels
            .iter()
            .filter(|channel| is_test_channel(channel))
            .map(|channel| channel.id)
            .collect();
        let mut threads = active_threads_for_guild(guild).await?;
        for workspace in channels.iter().filter(|channel| {
            !test_channels.contains(&channel.id)
                && channel
                    .topic
                    .as_deref()
                    .is_some_and(|topic| topic.starts_with("herdr workspace ["))
        }) {
            threads.extend(
                herdr_connect_rs::archived_threads(guild.client.as_ref(), workspace.id).await?,
            );
        }
        let production_threads = threads.iter().filter(|thread| {
            !is_test_channel(thread)
                && thread
                    .parent_id
                    .is_none_or(|parent| !test_channels.contains(&parent))
        });
        Ok(channels
            .iter()
            .filter(|channel| !is_test_channel(channel))
            .chain(production_threads)
            .map(|channel| channel.id)
            .collect())
    }

    #[cfg(unix)]
    async fn expect_production_topology_survives(
        guild: &BlockedCaptureGuild,
        before: &HashSet<Id<ChannelMarker>>,
    ) -> Result<(), String> {
        let after = production_topology(guild).await?;
        let mut missing = Vec::new();
        for id in before.difference(&after) {
            if let Err(error) = guild.client.channel(*id).await {
                missing.push(format!("{id}: {error}"));
            }
        }
        if missing.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "the startup sweep removed non-testrun channels or threads: {missing:?}"
            ))
        }
    }

    #[cfg(unix)]
    async fn guild_channel_with_topic(
        guild: &BlockedCaptureGuild,
        topic: &str,
    ) -> Result<twilight_model::channel::Channel, String> {
        guild_channels_for_guild(guild)
            .await?
            .into_iter()
            .find(|channel| channel.topic.as_deref() == Some(topic))
            .ok_or_else(|| format!("no channel found with topic {topic}"))
    }

    #[cfg(unix)]
    async fn channel_with_topic_is_absent(
        guild: &BlockedCaptureGuild,
        topic: &str,
    ) -> Result<bool, String> {
        Ok(!guild_channels_for_guild(guild)
            .await?
            .iter()
            .any(|channel| channel.topic.as_deref() == Some(topic)))
    }

    #[cfg(unix)]
    async fn create_guild_thread(
        guild: &BlockedCaptureGuild,
        channel_id: Id<ChannelMarker>,
        name: &str,
    ) -> Result<twilight_model::channel::Channel, String> {
        guild
            .client
            .create_thread(
                channel_id,
                name,
                twilight_model::channel::ChannelType::PublicThread,
            )
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())
    }

    #[cfg(unix)]
    async fn active_threads_for_guild(
        guild: &BlockedCaptureGuild,
    ) -> Result<Vec<twilight_model::channel::Channel>, String> {
        Ok(guild
            .client
            .active_threads(guild.id)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?
            .threads)
    }

    #[cfg(unix)]
    async fn thread_with_suffix_survives(
        guild: &BlockedCaptureGuild,
        channel_id: Id<ChannelMarker>,
        suffix: &str,
    ) -> Result<bool, String> {
        let has_suffix = |thread: &twilight_model::channel::Channel| {
            thread
                .name
                .as_deref()
                .is_some_and(|name| name.ends_with(suffix))
        };
        if active_threads_for_guild(guild)
            .await?
            .iter()
            .any(|thread| thread.parent_id == Some(channel_id) && has_suffix(thread))
        {
            return Ok(true);
        }
        let archived =
            herdr_connect_rs::archived_threads(guild.client.as_ref(), channel_id).await?;
        Ok(archived.iter().any(has_suffix))
    }

    #[cfg(unix)]
    async fn active_tab_thread(
        guild: &BlockedCaptureGuild,
        channel_id: Id<ChannelMarker>,
        suffix: &str,
    ) -> Result<twilight_model::channel::Channel, String> {
        active_threads_for_guild(guild)
            .await?
            .into_iter()
            .find(|thread| {
                thread.parent_id == Some(channel_id)
                    && thread
                        .name
                        .as_deref()
                        .is_some_and(|name| name.ends_with(suffix))
            })
            .ok_or_else(|| "sync did not create the second tab's thread".to_owned())
    }

    #[cfg(unix)]
    const CLOSED_TOPOLOGY_LABEL: &str = "testrun-closed-topology";

    #[cfg(unix)]
    enum ClosureBatchPresence {
        Active,
        Archived,
        Absent,
    }

    #[cfg(unix)]
    struct ClosureBatchCase {
        name: &'static str,
        presence: ClosureBatchPresence,
        closed: bool,
        expect_survives: Option<bool>,
    }

    #[cfg(unix)]
    async fn closed_topology_exercise(guild: &BlockedCaptureGuild) -> Result<(), String> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is after unix epoch")
            .as_nanos();
        let nonce = format!("{}-{nanos}", std::process::id());
        let space_id = format!("{CLOSED_TOPOLOGY_LABEL}-{nonce}");
        let channel = guild
            .client
            .create_guild_channel(guild.id, &format!("{CLOSED_TOPOLOGY_LABEL}-{nonce}"))
            .topic(&format!("herdr workspace [{space_id}]"))
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?;

        let cases = [
            ClosureBatchCase {
                name: "an active thread whose closure is in the batch is deleted",
                presence: ClosureBatchPresence::Active,
                closed: true,
                expect_survives: Some(false),
            },
            ClosureBatchCase {
                name: "an archived thread whose closure is in the batch is deleted",
                presence: ClosureBatchPresence::Archived,
                closed: true,
                expect_survives: Some(false),
            },
            ClosureBatchCase {
                name: "a closure with no matching thread is a harmless no-op",
                presence: ClosureBatchPresence::Absent,
                closed: true,
                expect_survives: None,
            },
            ClosureBatchCase {
                name: "a live tab outside the batch survives",
                presence: ClosureBatchPresence::Active,
                closed: false,
                expect_survives: Some(true),
            },
        ];

        let mut closures = Vec::new();
        let mut suffixes = Vec::new();
        for (index, case) in cases.iter().enumerate() {
            let tab_id = format!("tb{:032x}", nanos + index as u128);
            let suffix = format!(" [{tab_id}]");
            match case.presence {
                ClosureBatchPresence::Active => {
                    create_guild_thread(guild, channel.id, &format!("tab-{index}{suffix}")).await?;
                }
                ClosureBatchPresence::Archived => {
                    let thread =
                        create_guild_thread(guild, channel.id, &format!("tab-{index}{suffix}"))
                            .await?;
                    guild
                        .client
                        .update_thread(thread.id)
                        .archived(true)
                        .await
                        .map_err(|error| error.to_string())?;
                }
                ClosureBatchPresence::Absent => {}
            }
            if case.closed {
                closures.push(TopologyClosure::Tab {
                    space_id: space_id.clone(),
                    tab_id,
                });
            }
            suffixes.push(suffix);
        }

        let connection = discord_tuple(guild);
        for closure in &closures {
            connection.1.chat().close_topology(closure).await?;
        }

        for (case, suffix) in cases.iter().zip(suffixes.iter()) {
            let Some(expected) = case.expect_survives else {
                continue;
            };
            let survives = thread_with_suffix_survives(guild, channel.id, suffix).await?;
            if survives != expected {
                return Err(format!(
                    "{}: expected survives={expected}, got {survives}",
                    case.name
                ));
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn closed_topology_deletes_matching_threads_and_spares_live_ones() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );

        let result = closed_topology_exercise(&guild).await;

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    const OWNER_THREAD_MEMBER_LABEL: &str = "testrun-owner-thread-member";

    #[cfg(unix)]
    async fn owner_thread_member_exercise(guild: &BlockedCaptureGuild) -> Result<(), String> {
        let label = format!("{OWNER_THREAD_MEMBER_LABEL}-{}", agent_name_nonce()?);
        let (workspace, cwd) = temporary_workspace_fixture(&label)?;
        let result = async {
            let route = TopologyRoute {
                thread_name: format!("{OWNER_THREAD_MEMBER_LABEL} [{}]", workspace.tab_id),
                channel_name: label,
                pane_id: workspace.pane_id.clone(),
                space_id: workspace.id.clone(),
                tab_id: workspace.tab_id.clone(),
                carry_over: herdr_connect_rs::CarryOver::default(),
            };
            let connection = discord_tuple(guild);
            let thread = connection.0.sync_route(&route).await?;
            let owner = connection
                .0
                .owner_id()
                .parse::<Id<UserMarker>>()
                .map_err(|error| error.to_string())?;
            guild
                .client
                .thread_member(thread, owner)
                .await
                .map_err(|error| format!("owner is not a member of the new thread: {error}"))?;
            Ok(())
        }
        .await;
        cleanup_workspace_fixture(&workspace, &cwd)?;
        result
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn a_new_tab_thread_adds_the_owner_as_a_member() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );

        let result = owner_thread_member_exercise(&guild).await;

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    const BOT_DELETE_LABEL: &str = "testrun-bot-delete";

    #[cfg(unix)]
    const GATEWAY_READY_WAIT: Duration = Duration::from_secs(8);

    #[cfg(unix)]
    async fn start_owner_deletion_gateway(
        connection: &super::ChatConnection<Discord>,
    ) -> Result<
        (
            tokio::task::JoinHandle<Result<(), String>>,
            std::sync::mpsc::Receiver<String>,
        ),
        String,
    > {
        let (notices_tx, notices_rx) = std::sync::mpsc::channel();
        let (activity, _) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(herdr_connect_rs::drive_gateway(
            Arc::clone(&connection.1),
            notices_tx,
            activity,
        ));
        tokio::time::sleep(GATEWAY_READY_WAIT).await;
        Ok((task, notices_rx))
    }

    #[cfg(unix)]
    fn expect_no_deletion_errors(errors: &[String]) -> Result<(), String> {
        if errors.is_empty() {
            Ok(())
        } else {
            Err(format!("gateway reported deletion errors: {errors:?}"))
        }
    }

    #[cfg(unix)]
    async fn deletion_notices(
        notices: std::sync::mpsc::Receiver<String>,
        dispatch: &str,
    ) -> Result<(Vec<String>, Vec<String>), String> {
        let mut seen = Vec::new();
        let deadline = tokio::time::Instant::now() + DELETION_DISPATCH_WAIT;
        while !seen.iter().any(|notice| notice == dispatch) {
            if tokio::time::Instant::now() >= deadline {
                return Err(format!("no `{dispatch}` notice arrived; saw {seen:?}"));
            }
            seen.extend(notices.try_iter());
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        tokio::time::sleep(DELETION_ERROR_WINDOW).await;
        seen.extend(notices.try_iter());
        let dispatched = seen
            .iter()
            .filter(|notice| notice.starts_with("chat gateway deletion:"))
            .cloned()
            .collect();
        let errors = seen
            .into_iter()
            .filter(|notice| notice.contains("error"))
            .collect();
        Ok((dispatched, errors))
    }

    #[cfg(unix)]
    async fn bot_token_thread_delete_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
        second_tab: &Tab,
    ) -> Result<(), String> {
        wait_for_idle_session(&workspace.pane_id)?;
        wait_for_idle_session(&second_tab.pane_id)?;
        let root_agent = snapshot_for_pane(&workspace.pane_id)?;
        let second_agent = snapshot_for_pane(&second_tab.pane_id)?;
        let tabs = [
            matching_tab(&workspace.tab_id)?,
            matching_tab(&second_tab.tab_id)?,
        ];
        let agents = [root_agent.clone(), second_agent.clone()];

        let connection = discord_tuple(guild);
        let production = production_topology(guild).await?;
        sync_test_routes(connection.1.chat().as_ref(), &agents, &tabs).await?;
        expect_production_topology_survives(guild, &production).await?;
        let second_route = route_topology(
            &space_list_result()?,
            &agents,
            &tabs,
            &second_agent.terminal_id,
        )?;
        let root_route = route_topology(
            &space_list_result()?,
            &agents,
            &tabs,
            &root_agent.terminal_id,
        )?;
        let topic = format!("herdr workspace [{}]", second_route.space_id);
        let channel = guild_channel_with_topic(guild, &topic).await?;
        let second_suffix = format!(" [{}]", second_route.tab_id);
        let root_suffix = format!(" [{}]", root_route.tab_id);
        let thread = active_tab_thread(guild, channel.id, &second_suffix).await?;

        let (gateway, notices) = start_owner_deletion_gateway(&connection).await?;
        let deleted = guild
            .client
            .delete_channel(thread.id)
            .await
            .map_err(|error| error.to_string());
        let seen = deletion_notices(notices, "chat gateway deletion: THREAD_DELETE").await;
        gateway.abort();
        deleted?;
        expect_no_deletion_errors(&seen?.1)?;
        matching_tab(&second_tab.tab_id)
            .map_err(|error| format!("a bot token thread delete closed the herdr tab: {error}"))?;
        matching_tab(&workspace.tab_id)
            .map_err(|error| format!("the sibling tab did not survive: {error}"))?;

        let replacement = connection.0.sync_route(&second_route).await?;
        let text = format!("testrun-recreated-thread-after-{}", thread.id);
        connection
            .0
            .post_live(&replacement, &text, &thread.id.to_string())
            .await?;
        if replacement == thread.id {
            return Err("the next message reused the deleted thread".to_owned());
        }
        let messages = guild
            .client
            .channel_messages(replacement)
            .limit(10)
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?;
        if !messages.iter().any(|message| message.content == text) {
            return Err("the next message did not arrive in the recreated thread".to_owned());
        }

        if !thread_with_suffix_survives(guild, channel.id, &root_suffix).await? {
            return Err("the sibling tab's thread did not survive".to_owned());
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn bot_token_thread_delete_leaves_the_herdr_tab_open() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(BOT_DELETE_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(BOT_DELETE_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-bot-delete-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create bot-delete test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let created = match create_workspace(BOT_DELETE_LABEL, cwd) {
            Ok(workspace) => match create_tab(BOT_DELETE_LABEL, &workspace.id, cwd) {
                Ok(second_tab) => Ok((workspace, second_tab)),
                Err(error) => Err((Some(workspace.id), error)),
            },
            Err(error) => Err((None, error)),
        };
        let (space_id, result) = match created {
            Ok((workspace, second_tab)) => {
                let space_id = workspace.id.clone();
                let outcome =
                    bot_token_thread_delete_exercise(&guild, &workspace, &second_tab).await;
                (Some(space_id), outcome)
            }
            Err((space_id, error)) => (space_id, Err(error)),
        };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(BOT_DELETE_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(BOT_DELETE_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    async fn bot_token_archived_thread_delete_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
        second_tab: &Tab,
    ) -> Result<(), String> {
        wait_for_idle_session(&workspace.pane_id)?;
        wait_for_idle_session(&second_tab.pane_id)?;
        let agents = [
            snapshot_for_pane(&workspace.pane_id)?,
            snapshot_for_pane(&second_tab.pane_id)?,
        ];
        let tabs = [
            matching_tab(&workspace.tab_id)?,
            matching_tab(&second_tab.tab_id)?,
        ];
        let setup = discord_tuple(guild);
        sync_test_routes(setup.0.as_ref(), &agents, &tabs).await?;
        let channel =
            guild_channel_with_topic(guild, &format!("herdr workspace [{}]", workspace.id)).await?;
        let suffix = format!(" [{}]", second_tab.tab_id);
        let thread = active_tab_thread(guild, channel.id, &suffix).await?;
        guild
            .client
            .update_thread(thread.id)
            .archived(true)
            .await
            .map_err(|error| error.to_string())?;
        herdr_connect_rs::register_archived_tab_threads(guild.client.as_ref(), guild.id).await?;
        if herdr_connect_rs::resolve_owner_deleted_tab(thread.id).map(|owned| owned.tab_id)
            != Some(second_tab.tab_id.clone())
        {
            return Err("the archived registration did not record the thread".to_owned());
        }

        let connection = discord_tuple(guild);
        let (gateway, notices) = start_owner_deletion_gateway(&connection).await?;
        let deleted = guild
            .client
            .delete_channel(thread.id)
            .await
            .map_err(|error| error.to_string());
        let seen = deletion_notices(notices, "chat gateway deletion: THREAD_DELETE").await;
        gateway.abort();
        deleted?;
        expect_no_deletion_errors(&seen?.1)?;
        matching_tab(&second_tab.tab_id).map_err(|error| {
            format!("a bot token delete of an archived thread closed the herdr tab: {error}")
        })?;
        matching_tab(&workspace.tab_id)
            .map_err(|error| format!("the sibling tab did not survive: {error}"))?;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn bot_token_archived_thread_delete_leaves_the_herdr_tab_open() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(BOT_DELETE_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(BOT_DELETE_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-bot-delete-archived-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create bot-delete test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let created = match create_workspace(BOT_DELETE_LABEL, cwd) {
            Ok(workspace) => match create_tab(BOT_DELETE_LABEL, &workspace.id, cwd) {
                Ok(second_tab) => Ok((workspace, second_tab)),
                Err(error) => Err((Some(workspace.id), error)),
            },
            Err(error) => Err((None, error)),
        };
        let (space_id, result) = match created {
            Ok((workspace, second_tab)) => {
                let space_id = workspace.id.clone();
                let outcome =
                    bot_token_archived_thread_delete_exercise(&guild, &workspace, &second_tab)
                        .await;
                (Some(space_id), outcome)
            }
            Err((space_id, error)) => (space_id, Err(error)),
        };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(BOT_DELETE_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(BOT_DELETE_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    async fn bot_token_channel_delete_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
    ) -> Result<(), String> {
        wait_for_idle_session(&workspace.pane_id)?;
        let agent = snapshot_for_pane(&workspace.pane_id)?;
        let tabs = [matching_tab(&workspace.tab_id)?];
        let agents = [agent.clone()];

        let connection = discord_tuple(guild);
        let production = production_topology(guild).await?;
        sync_test_routes(connection.1.chat().as_ref(), &agents, &tabs).await?;
        expect_production_topology_survives(guild, &production).await?;
        let route = route_topology(&space_list_result()?, &agents, &tabs, &agent.terminal_id)?;
        let topic = format!("herdr workspace [{}]", route.space_id);
        let channel = guild_channel_with_topic(guild, &topic).await?;

        let (gateway, notices) = start_owner_deletion_gateway(&connection).await?;
        let deleted = guild
            .client
            .delete_channel(channel.id)
            .await
            .map_err(|error| error.to_string());
        let seen = deletion_notices(notices, "chat gateway deletion: CHANNEL_DELETE").await;
        gateway.abort();
        deleted?;
        expect_no_deletion_errors(&seen?.1)?;
        if !herdr_connect_rs::space_list_result()?
            .iter()
            .any(|listed| listed.space_id == workspace.id)
        {
            return Err("a bot token channel delete closed the herdr workspace".to_owned());
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn bot_token_channel_delete_leaves_the_herdr_workspace_open() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(BOT_DELETE_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(BOT_DELETE_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-bot-delete-channel-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create bot-delete test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let (space_id, result) = match create_workspace(BOT_DELETE_LABEL, cwd) {
            Ok(workspace) => {
                let outcome = bot_token_channel_delete_exercise(&guild, &workspace).await;
                (Some(workspace.id), outcome)
            }
            Err(error) => (None, Err(error)),
        };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(BOT_DELETE_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(BOT_DELETE_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    async fn wait_for_owner_deletion_close(
        notices: &tokio::sync::Mutex<std::sync::mpsc::Receiver<String>>,
        closed: &str,
        id: &str,
    ) -> Result<(), String> {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let errors: Vec<_> = notices
                .lock()
                .await
                .try_iter()
                .filter(|notice| notice.contains("error"))
                .collect();
            expect_no_deletion_errors(&errors)?;
            let layout = tokio::task::spawn_blocking(herdr_connect_rs::layout)
                .await
                .map_err(|error| error.to_string())??;
            let open = if closed == "tab" {
                layout.tabs.iter().any(|tab| tab.tab_id == id)
            } else {
                layout.spaces.iter().any(|space| space.space_id == id)
            };
            if !open {
                return Ok(());
            }
            if Instant::now() > deadline {
                return Err(format!("the Herdr {closed} {id} stayed open"));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    #[cfg(unix)]
    async fn owner_deletions_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
        second_tab: &Tab,
    ) -> Result<(), String> {
        wait_for_idle_session(&workspace.pane_id)?;
        wait_for_idle_session(&second_tab.pane_id)?;
        let agents = [
            snapshot_for_pane(&workspace.pane_id)?,
            snapshot_for_pane(&second_tab.pane_id)?,
        ];
        let tabs = [
            matching_tab(&workspace.tab_id)?,
            matching_tab(&second_tab.tab_id)?,
        ];
        let connection = discord_tuple(guild);
        sync_test_routes(connection.0.as_ref(), &agents, &tabs).await?;
        let channel =
            guild_channel_with_topic(guild, &format!("herdr workspace [{}]", workspace.id)).await?;
        let thread =
            active_tab_thread(guild, channel.id, &format!(" [{}]", second_tab.tab_id)).await?;
        let channel_name = channel
            .name
            .as_deref()
            .ok_or("the test channel has no name")?;
        let thread_name = thread
            .name
            .as_deref()
            .ok_or("the test thread has no name")?;
        let (gateway, notices) = start_owner_deletion_gateway(&connection).await?;
        let notices = tokio::sync::Mutex::new(notices);
        let result = async {
            let cases = [
                (
                    "thread",
                    thread_name,
                    thread.id,
                    "tab",
                    second_tab.tab_id.as_str(),
                ),
                (
                    "channel",
                    channel_name,
                    channel.id,
                    "space",
                    workspace.id.as_str(),
                ),
            ];
            for (kind, name, target, closed, id) in cases {
                println!("OWNER ACTION: the owner deletes {kind} {name}.");
                guild
                    .client
                    .delete_channel(target)
                    .await
                    .map_err(|error| format!("delete {kind} {name}: {error}"))?;
                wait_for_owner_deletion_close(&notices, closed, id).await?;
                if closed == "tab" {
                    matching_tab(&workspace.tab_id)
                        .map_err(|error| format!("the sibling tab did not survive: {error}"))?;
                }
            }
            Ok::<(), String>(())
        }
        .await;
        tokio::time::sleep(DELETION_ERROR_WINDOW).await;
        gateway.abort();
        let errors: Vec<_> = notices
            .lock()
            .await
            .try_iter()
            .filter(|notice| notice.contains("error"))
            .collect();
        let no_errors = expect_no_deletion_errors(&errors);
        result?;
        no_errors
    }

    #[cfg(unix)]
    async fn owner_deletions_cleanup(
        guild: &BlockedCaptureGuild,
        label: &str,
        space_id: Option<&str>,
    ) -> Result<(), String> {
        let mut ids: HashSet<String> = space_id.into_iter().map(str::to_owned).collect();
        let mut errors = Vec::new();
        match space_list_result() {
            Ok(workspaces) => {
                for workspace in workspaces
                    .iter()
                    .filter(|workspace| workspace.label == label)
                {
                    ids.insert(workspace.space_id.to_string());
                }
                for workspace in workspaces
                    .iter()
                    .filter(|workspace| ids.contains(workspace.space_id.as_str()))
                {
                    if let Err(error) = herdr_connect_rs::space_close(&workspace.space_id) {
                        errors.push(error);
                    }
                }
            }
            Err(error) => errors.push(error),
        }
        for id in &ids {
            if let Err(error) = remove_finished_terminals("herdr.space", id) {
                errors.push(error);
            }
        }
        let topics: HashSet<_> = ids
            .iter()
            .map(|id| format!("herdr workspace [{id}]"))
            .collect();
        match guild_channels_for_guild(guild).await {
            Ok(channels) => {
                for channel in channels.iter().filter(|channel| {
                    is_test_channel(channel)
                        && channel
                            .topic
                            .as_ref()
                            .is_some_and(|topic| topics.contains(topic))
                }) {
                    if let Err(error) = blocked_capture_delete_thread(guild, channel.id).await {
                        errors.push(error);
                    }
                }
            }
            Err(error) => errors.push(error),
        }
        let mut terminals_left = 0;
        for id in &ids {
            terminals_left += leftover_terminals("herdr.space", Some(id))?;
        }
        if terminals_left > 0
            || space_list_result()?
                .iter()
                .any(|workspace| ids.contains(workspace.space_id.as_str()))
            || guild_channels_for_guild(guild)
                .await?
                .iter()
                .any(|channel| {
                    channel
                        .topic
                        .as_ref()
                        .is_some_and(|topic| topics.contains(topic))
                })
        {
            errors
                .push("named zero-leftover check: owner-deletion test topology remains".to_owned());
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(format!("owner-deletion cleanup failed: {errors:?}"))
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn owner_deletions_close_the_herdr_tab_and_workspace() {
        let mut guild =
            blocked_capture_guild().expect("Discord real-guild environment is configured");
        guild.owner_id = guild
            .client
            .current_user()
            .await
            .expect("Discord returns the bot user")
            .model()
            .await
            .expect("the bot user deserializes")
            .id
            .to_string();
        let label = format!(
            "testrun-owner-delete-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        );
        assert_eq!(
            remaining_workspaces(&label).expect("the hc layout lists spaces"),
            0
        );
        let cwd_dir = std::env::temp_dir().join(&label);
        fs::create_dir(&cwd_dir).expect("create owner-deletion test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");
        let mut space_id = None;
        let result = async {
            let workspace = create_workspace(&label, cwd)?;
            space_id = Some(workspace.id.clone());
            let second_tab = create_tab(&label, &workspace.id, cwd)?;
            owner_deletions_exercise(&guild, &workspace, &second_tab).await
        }
        .await;
        let cleanup = owner_deletions_cleanup(&guild, &label, space_id.as_deref()).await;
        let cwd_cleanup = fs::remove_dir_all(&cwd_dir);
        assert!(cleanup.is_ok(), "named zero-leftover check: {cleanup:?}");
        assert!(cwd_cleanup.is_ok(), "{cwd_cleanup:?}");
        assert!(result.is_ok(), "{result:?}");
    }

    #[cfg(unix)]
    const DELETION_DISPATCH_WAIT: Duration = Duration::from_secs(30);

    #[cfg(unix)]
    const DELETION_ERROR_WINDOW: Duration = Duration::from_secs(4);

    #[cfg(unix)]
    const STARTUP_RECONCILE_LABEL: &str = "testrun-startup-reconcile";

    #[cfg(unix)]
    async fn startup_reconciliation_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
    ) -> Result<(), String> {
        wait_for_idle_session(&workspace.pane_id)?;
        let listed = snapshot_for_pane(&workspace.pane_id)?;
        let matching = matching_tab(&workspace.tab_id)?;
        let tabs = std::slice::from_ref(&matching);
        let agents = std::slice::from_ref(&listed);
        let route = route_topology(&space_list_result()?, agents, tabs, &listed.terminal_id)?;

        let connection = discord_tuple(guild);
        let production = production_topology(guild).await?;
        sync_test_routes(connection.1.chat().as_ref(), agents, tabs).await?;
        expect_production_topology_survives(guild, &production).await?;

        let topic = format!("herdr workspace [{}]", route.space_id);
        let live_channel = guild_channel_with_topic(guild, &topic).await?;

        let nonce = format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        );
        let orphan_channel = guild
            .client
            .create_guild_channel(guild.id, &format!("testrun-orphan-{nonce}"))
            .topic("herdr workspace [sp00000000000000000000000000000000]")
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?;
        create_guild_thread(
            guild,
            orphan_channel.id,
            "testrun-orphan [tb00000000000000000000000000000001]",
        )
        .await?;
        let live_orphan_thread = create_guild_thread(
            guild,
            live_channel.id,
            "testrun-orphan [tb00000000000000000000000000000000]",
        )
        .await?;
        let bystander_thread =
            create_guild_thread(guild, live_channel.id, "testrun-notes [staging]").await?;

        let production = production_topology(guild).await?;
        checked_startup_topology(guild, connection.1.chat().as_ref(), agents, tabs).await?;
        expect_production_topology_survives(guild, &production).await?;

        let channels_after = guild_channels_for_guild(guild).await?;
        if channels_after
            .iter()
            .any(|channel| channel.id == orphan_channel.id)
        {
            return Err("startup sweep did not delete the orphan workspace channel".to_owned());
        }
        if !channels_after
            .iter()
            .any(|channel| channel.topic.as_deref() == Some(topic.as_str()))
        {
            return Err("startup sweep deleted the live workspace channel".to_owned());
        }

        let active_after = active_threads_for_guild(guild).await?;
        if active_after
            .iter()
            .any(|thread| thread.id == live_orphan_thread.id)
        {
            return Err(
                "startup sweep did not delete the orphaned thread under the live workspace channel"
                    .to_owned(),
            );
        }
        let suffix = format!(" [{}]", route.tab_id);
        if !active_after.iter().any(|thread| {
            thread.parent_id == Some(live_channel.id)
                && thread
                    .name
                    .as_deref()
                    .is_some_and(|name| name.ends_with(&suffix))
        }) {
            return Err("startup sweep deleted the live tab's thread".to_owned());
        }
        if !active_after
            .iter()
            .any(|thread| thread.id == bystander_thread.id)
        {
            return Err(
                "startup sweep deleted a non-tab thread that happened to end in brackets"
                    .to_owned(),
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn startup_sweep_deletes_topology_absent_from_herdr() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(STARTUP_RECONCILE_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(STARTUP_RECONCILE_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-startup-reconcile-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create startup-reconcile test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let created = create_workspace(STARTUP_RECONCILE_LABEL, cwd);
        let (space_id, result) = match created {
            Ok(workspace) => {
                let space_id = workspace.id.clone();
                let outcome = startup_reconciliation_exercise(&guild, &workspace).await;
                (Some(space_id), outcome)
            }
            Err(error) => (None, Err(error)),
        };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(STARTUP_RECONCILE_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(STARTUP_RECONCILE_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    struct ConcurrentClearCase {
        name: &'static str,
        race_the_clear: bool,
    }

    #[cfg(unix)]
    async fn startup_sweep_survives_concurrent_clear_exercise(
        guild: &BlockedCaptureGuild,
        race_the_clear: bool,
    ) -> Result<(), String> {
        use std::sync::atomic::{AtomicBool, Ordering};

        let nonce = format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        );
        let orphan_channel = guild
            .client
            .create_guild_channel(guild.id, &format!("testrun-orphan-{nonce}"))
            .topic("herdr workspace [sp00000000000000000000000000000000]")
            .await
            .map_err(|error| error.to_string())?
            .model()
            .await
            .map_err(|error| error.to_string())?;
        create_guild_thread(
            guild,
            orphan_channel.id,
            "testrun-orphan [tb00000000000000000000000000000001]",
        )
        .await?;

        let shared_cache: herdr_connect_rs::TopologyCache = Arc::new(tokio::sync::Mutex::new(None));
        let connection = discord_tuple_with_cache(guild, Arc::clone(&shared_cache));

        let production = production_topology(guild).await?;
        let agents = list_agents()?;
        let tabs = tab_list_result()?;
        let racer = if race_the_clear {
            let done = Arc::new(AtomicBool::new(false));
            let handle = tokio::spawn({
                let cache = Arc::clone(&shared_cache);
                let done = Arc::clone(&done);
                async move {
                    while !done.load(Ordering::Relaxed) {
                        *cache.lock().await = None;
                    }
                }
            });
            Some((handle, done))
        } else {
            None
        };
        let startup_result =
            checked_startup_topology(guild, connection.1.chat().as_ref(), &agents, &tabs).await;

        if let Some((handle, done)) = racer {
            done.store(true, Ordering::Relaxed);
            handle.await.map_err(|error| error.to_string())?;
        }

        expect_production_topology_survives(guild, &production).await?;
        startup_result?;
        let channels_after = guild_channels_for_guild(guild).await?;
        if channels_after
            .iter()
            .any(|channel| channel.id == orphan_channel.id)
        {
            return Err("startup sweep did not delete the orphan workspace channel".to_owned());
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn startup_sweep_survives_a_concurrent_cache_clear() {
        let cases = [
            ConcurrentClearCase {
                name: "cache cleared between the create and delete pass",
                race_the_clear: true,
            },
            ConcurrentClearCase {
                name: "cache left untouched",
                race_the_clear: false,
            },
        ];

        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");

        for case in cases {
            assert_eq!(
                blocked_capture_cleanup(&guild).await.unwrap(),
                0,
                "named zero-leftover check: {}",
                case.name
            );

            let result =
                startup_sweep_survives_concurrent_clear_exercise(&guild, case.race_the_clear).await;

            let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
            assert!(result.is_ok(), "{}: {result:?}", case.name);
            assert_eq!(channels_left, 0, "named zero-leftover check: {}", case.name);
        }
    }

    #[cfg(unix)]
    const NO_SESSION_LABEL: &str = "testrun-no-session";

    #[cfg(unix)]
    const SESSION_LESS_PROMPT: &str =
        "Write the numbers from 1 to 200 separated by spaces. Use no tools.";

    #[cfg(unix)]
    async fn drive_working_then_settled(
        workspace: &Workspace,
        tabs: &[herdr_connect_rs::HerdrTab],
        connection: &super::ChatConnection<Discord>,
        state: &mut BridgeState<Discord>,
    ) -> Result<AgentSnapshot, String> {
        hc_bridge::hc(&["send", &workspace.pane_id, SESSION_LESS_PROMPT])?;
        let working =
            wait_for_status(&workspace.pane_id, &["working"], Duration::from_secs(30)).await?;
        process_snapshot(
            &working,
            std::slice::from_ref(&working),
            tabs,
            connection,
            state,
        )
        .await;

        let settled = wait_for_status(
            &workspace.pane_id,
            &["done", "idle"],
            Duration::from_secs(120),
        )
        .await?;
        process_snapshot(
            &settled,
            std::slice::from_ref(&settled),
            tabs,
            connection,
            state,
        )
        .await;
        Ok(settled)
    }

    #[cfg(unix)]
    async fn drive_idle_working_done(
        workspace: &Workspace,
        connection: &super::ChatConnection<Discord>,
        state: &mut BridgeState<Discord>,
    ) -> Result<(TopologyRoute, AgentSnapshot), String> {
        let idle = wait_for_status(&workspace.pane_id, &["idle"], Duration::from_secs(60)).await?;
        let matching = matching_tab(&workspace.tab_id)?;
        let tabs = std::slice::from_ref(&matching);
        let route = route_topology(
            &space_list_result()?,
            std::slice::from_ref(&idle),
            tabs,
            &idle.terminal_id,
        )?;
        process_snapshot(&idle, std::slice::from_ref(&idle), tabs, connection, state).await;

        let settled = drive_working_then_settled(workspace, tabs, connection, state).await?;
        Ok((route, settled))
    }

    #[cfg(unix)]
    async fn session_less_pane_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
    ) -> Result<(), String> {
        let mut state = BridgeState::<Discord>::default();
        let connection = discord_tuple(guild);
        let (route, _settled) = drive_idle_working_done(workspace, &connection, &mut state).await?;
        let topic = format!("herdr workspace [{}]", route.space_id);
        let thread_suffix = format!(" [{}]", route.tab_id);

        if !channel_with_topic_is_absent(guild, &topic).await? {
            return Err("session-less pane's workspace channel was created".to_owned());
        }
        if active_threads_for_guild(guild).await?.iter().any(|thread| {
            thread
                .name
                .as_deref()
                .is_some_and(|name| name.ends_with(&thread_suffix))
        }) {
            return Err("session-less pane's tab thread was created".to_owned());
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn session_less_pane_idle_working_done_posts_nothing() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(NO_SESSION_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(NO_SESSION_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-no-session-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create no-session test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let created = create_session_less_workspace(NO_SESSION_LABEL, cwd);
        let (space_id, result) = match created {
            Ok(workspace) => {
                let space_id = workspace.id.clone();
                let outcome = session_less_pane_exercise(&guild, &workspace).await;
                (Some(space_id), outcome)
            }
            Err(error) => (None, Err(error)),
        };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(NO_SESSION_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(NO_SESSION_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    const STARTUP_SESSION_SKIP_LABEL: &str = "testrun-startup-session-skip";

    #[cfg(unix)]
    async fn startup_topology_session_skip_exercise(
        guild: &BlockedCaptureGuild,
        workspace: &Workspace,
        second_tab: &Tab,
    ) -> Result<(), String> {
        let no_session_agent =
            wait_for_status(&workspace.pane_id, &["idle"], Duration::from_secs(60)).await?;

        let session_agent = wait_for_idle_session(&second_tab.pane_id)?;
        let session_id = hc_bridge::hc(&["get", &second_tab.pane_id])?
            .pointer(&format!("/labels/{SESSION_LABEL}"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| format!("terminal {} has no session label", second_tab.pane_id))?;
        let expected_session = AgentSession {
            agent: "claude".to_owned(),
            value: session_id,
        };
        if session_agent.session.as_ref() != Some(&expected_session) {
            return Err(format!(
                "expected session {expected_session:?} on terminal {}, terminal.list reported {session_agent:?}",
                second_tab.pane_id
            ));
        }

        let tabs = [
            matching_tab(&workspace.tab_id)?,
            matching_tab(&second_tab.tab_id)?,
        ];
        let agents = [no_session_agent.clone(), session_agent.clone()];

        let connection = discord_tuple(guild);
        let production = production_topology(guild).await?;
        checked_startup_topology(guild, connection.1.chat().as_ref(), &agents, &tabs).await?;
        expect_production_topology_survives(guild, &production).await?;

        let no_session_route = route_topology(
            &space_list_result()?,
            &agents,
            &tabs,
            &no_session_agent.terminal_id,
        )?;
        let session_route = route_topology(
            &space_list_result()?,
            &agents,
            &tabs,
            &session_agent.terminal_id,
        )?;
        let no_session_suffix = format!(" [{}]", no_session_route.tab_id);
        let session_suffix = format!(" [{}]", session_route.tab_id);

        let threads = active_threads_for_guild(guild).await?;
        if threads.iter().any(|thread| {
            thread
                .name
                .as_deref()
                .is_some_and(|name| name.ends_with(&no_session_suffix))
        }) {
            return Err("startup sweep created a thread for the session-less agent".to_owned());
        }
        if !threads.iter().any(|thread| {
            thread
                .name
                .as_deref()
                .is_some_and(|name| name.ends_with(&session_suffix))
        }) {
            return Err(
                "startup sweep did not create a thread for the session-carrying agent".to_owned(),
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn startup_sweep_skips_session_less_agent_creates_for_session_carrying_agent() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(STARTUP_SESSION_SKIP_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(STARTUP_SESSION_SKIP_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-startup-session-skip-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&cwd_dir).expect("create startup-session-skip test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let (space_id, result) =
            match create_session_less_workspace(STARTUP_SESSION_SKIP_LABEL, cwd) {
                Ok(workspace) => {
                    let outcome = match create_tab(STARTUP_SESSION_SKIP_LABEL, &workspace.id, cwd) {
                        Ok(second_tab) => {
                            startup_topology_session_skip_exercise(&guild, &workspace, &second_tab)
                                .await
                        }
                        Err(error) => Err(error),
                    };
                    (Some(workspace.id), outcome)
                }
                Err(error) => (None, Err(error)),
            };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(STARTUP_SESSION_SKIP_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(STARTUP_SESSION_SKIP_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    const LATE_SESSION_TOPOLOGY_LABEL: &str = "testrun-late-session-topology";

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn late_session_idle_retry_syncs_topology_once_after_a_session_less_observation() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(LATE_SESSION_TOPOLOGY_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(LATE_SESSION_TOPOLOGY_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is after unix epoch")
            .as_nanos();
        let cwd_dir = std::env::temp_dir().join(format!(
            "testrun-late-session-topology-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&cwd_dir).expect("create late-session-topology test cwd");
        let cwd = cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let created = create_session_less_workspace(LATE_SESSION_TOPOLOGY_LABEL, cwd);
        let (space_id, result) = match created {
            Ok(workspace) => {
                let space_id = workspace.id.clone();
                let outcome = async {
                    let mut state = BridgeState::<Discord>::default();
                    let connection = discord_tuple(&guild);
                    let session_less = wait_for_status(
                        &workspace.pane_id,
                        &[STATUS_IDLE],
                        Duration::from_secs(60),
                    )
                    .await?;
                    if session_less.session.is_some() {
                        return Err(
                            "session-less snapshot unexpectedly carried a session".to_owned()
                        );
                    }
                    let matching = matching_tab(&workspace.tab_id)?;
                    let tabs = std::slice::from_ref(&matching);
                    process_snapshot(
                        &session_less,
                        std::slice::from_ref(&session_less),
                        tabs,
                        &connection,
                        &mut state,
                    )
                    .await;

                    report_session(&workspace.pane_id, &generate_claude_session_id()?)?;
                    let idle = wait_for_status(
                        &workspace.pane_id,
                        &[STATUS_IDLE, STATUS_DONE],
                        Duration::from_secs(30),
                    )
                    .await?;
                    if idle.session.as_ref().map(|session| session.agent.as_str())
                        != Some(VENDOR_CLAUDE)
                    {
                        return Err(format!(
                            "idle snapshot did not carry a real Claude session: {:?}",
                            idle.session
                        ));
                    }

                    let route = route_topology(
                        &space_list_result()?,
                        std::slice::from_ref(&idle),
                        tabs,
                        &idle.terminal_id,
                    )?;
                    let topic = format!("herdr workspace [{}]", route.space_id);
                    if !channel_with_topic_is_absent(&guild, &topic).await? {
                        return Err(
                            "the session-less observation created the workspace channel".to_owned()
                        );
                    }
                    process_snapshot(
                        &idle,
                        std::slice::from_ref(&idle),
                        tabs,
                        &connection,
                        &mut state,
                    )
                    .await;

                    let channel = guild_channel_with_topic(&guild, &topic).await?;
                    let thread_suffix = format!(" [{}]", route.tab_id);
                    let threads = active_threads_for_guild(&guild).await?;
                    let matching_threads: Vec<_> = threads
                        .into_iter()
                        .filter(|thread| {
                            thread.parent_id == Some(channel.id)
                                && thread
                                    .name
                                    .as_deref()
                                    .is_some_and(|name| name.ends_with(&thread_suffix))
                        })
                        .collect();
                    if matching_threads.len() != 1 {
                        return Err(format!(
                            "expected one late-session topology thread, found {}",
                            matching_threads.len()
                        ));
                    }
                    let messages = thread_messages(&guild, matching_threads[0].id).await?;
                    if !messages.is_empty() {
                        return Err(format!(
                            "late-session topology created unexpected messages: {messages:?}"
                        ));
                    }

                    guild
                        .client
                        .delete_channel(matching_threads[0].id)
                        .await
                        .map_err(|error| error.to_string())?;
                    *connection.1.chat().topology_cache().lock().await = None;
                    process_snapshot(
                        &idle,
                        std::slice::from_ref(&idle),
                        tabs,
                        &connection,
                        &mut state,
                    )
                    .await;
                    if thread_with_suffix_survives(&guild, channel.id, &thread_suffix).await? {
                        return Err(
                            "a repeated idle snapshot synced the topology a second time".to_owned()
                        );
                    }
                    Ok::<(), String>(())
                }
                .await;
                (Some(space_id), outcome)
            }
            Err(error) => (None, Err(error)),
        };
        let closed = space_id.as_deref().map_or(Ok(()), close_workspace);
        let _ = fs::remove_dir_all(&cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(LATE_SESSION_TOPOLOGY_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(LATE_SESSION_TOPOLOGY_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left = leftover_terminals("herdr.space", space_id.as_deref())
            .expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }

    #[cfg(unix)]
    const SESSION_REPORTED_LATER_LABEL: &str = "testrun-session-reported-later";

    #[cfg(unix)]
    async fn session_less_pane_stays_silent_while_session_pane_is_mirrored_exercise(
        guild: &BlockedCaptureGuild,
        silent_workspace: &Workspace,
        claude_workspace: &Workspace,
    ) -> Result<(), String> {
        let (live_tx, mut live_events) = tokio::sync::mpsc::unbounded_channel();
        let mut state = BridgeState {
            live_tx: Some(live_tx),
            ..BridgeState::<Discord>::default()
        };
        let connection = discord_tuple(guild);
        drive_idle_working_done(silent_workspace, &connection, &mut state).await?;
        let silent_matching = matching_tab(&silent_workspace.tab_id)?;
        let silent_snapshot = snapshot_for_pane(&silent_workspace.pane_id)?;
        let silent_route = route_topology(
            &space_list_result()?,
            std::slice::from_ref(&silent_snapshot),
            std::slice::from_ref(&silent_matching),
            &silent_snapshot.terminal_id,
        )?;
        if !channel_with_topic_is_absent(
            guild,
            &format!("herdr workspace [{}]", silent_route.space_id),
        )
        .await?
        {
            return Err("session-less pane's workspace channel was created".to_owned());
        }

        let with_session = wait_for_idle_session(&claude_workspace.pane_id)?;
        let session = with_session.session.as_ref().ok_or_else(|| {
            format!(
                "terminal {} has no reported session after Claude started",
                claude_workspace.pane_id
            )
        })?;
        if session.agent != "claude" {
            return Err(format!(
                "expected a claude session on terminal {}, terminal.list reported {session:?}",
                claude_workspace.pane_id
            ));
        }
        let claude_terminal = with_session.terminal_id.clone();
        let claude_matching = matching_tab(&claude_workspace.tab_id)?;
        let claude_tabs = std::slice::from_ref(&claude_matching);
        let claude_agents = std::slice::from_ref(&with_session);
        let spaces = space_list_result()?;
        let claude_route = route_topology(&spaces, claude_agents, claude_tabs, &claude_terminal)?;
        let claude_topic = format!("herdr workspace [{}]", claude_route.space_id);
        let claude_suffix = format!(" [{}]", claude_route.tab_id);

        process_snapshot(
            &with_session,
            std::slice::from_ref(&with_session),
            claude_tabs,
            &connection,
            &mut state,
        )
        .await;

        send_and_wait(
            &claude_workspace.pane_id,
            "Reply with exactly the word ready.",
        )?;
        let settled = snapshot_for_pane(&claude_workspace.pane_id)?;
        process_snapshot(
            &settled,
            std::slice::from_ref(&settled),
            claude_tabs,
            &connection,
            &mut state,
        )
        .await;
        while let Ok(terminal_id) = live_events.try_recv() {
            handle_live_event(&connection, &terminal_id, &mut state).await;
        }
        handle_live_event(&connection, &claude_terminal, &mut state).await;

        let channel = guild_channel_with_topic(guild, &claude_topic)
            .await
            .map_err(|_| "reporting a session did not create the workspace channel".to_owned())?;
        let thread = active_threads_for_guild(guild)
            .await?
            .into_iter()
            .find(|thread| {
                thread.parent_id == Some(channel.id)
                    && thread
                        .name
                        .as_deref()
                        .is_some_and(|name| name.ends_with(&claude_suffix))
            })
            .ok_or_else(|| "reporting a session did not create the tab thread".to_owned())?;
        let messages = thread_full_messages(guild, thread.id).await?;
        if messages.iter().any(|message| {
            message.webhook_id.is_none()
                && message.embeds.is_empty()
                && message.content.to_lowercase().contains("ready")
        }) {
            Ok(())
        } else {
            let contents: Vec<_> = messages.iter().map(|message| &message.content).collect();
            Err(format!(
                "reporting a session did not post the reply as live text, thread has {contents:?}"
            ))
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn session_less_pane_stays_silent_while_session_pane_is_mirrored() {
        let guild = blocked_capture_guild().expect("Discord real-guild environment is configured");
        assert_eq!(
            blocked_capture_cleanup(&guild).await.unwrap(),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_tabs(SESSION_REPORTED_LATER_LABEL).expect("the hc layout lists tabs"),
            0,
            "named zero-leftover check"
        );
        assert_eq!(
            remaining_workspaces(SESSION_REPORTED_LATER_LABEL).expect("the hc layout lists spaces"),
            0,
            "named zero-leftover check"
        );

        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .expect("HOME is set by the real agent terminal environment");
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is after unix epoch")
            .as_nanos();
        let silent_cwd_dir = std::env::temp_dir().join(format!(
            "testrun-session-reported-later-silent-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&silent_cwd_dir).expect("create session-reported-later silent cwd");
        let silent_cwd = silent_cwd_dir.to_str().expect("temp cwd is valid UTF-8");
        let claude_cwd_dir = claude_testrun_dir(&home);
        clear_directory_contents(&claude_cwd_dir).expect("clear session-reported-later claude cwd");
        let claude_cwd = claude_cwd_dir.to_str().expect("temp cwd is valid UTF-8");

        let (workspace_ids, result) =
            match create_session_less_workspace(SESSION_REPORTED_LATER_LABEL, silent_cwd) {
                Ok(silent_workspace) => {
                    match create_workspace(SESSION_REPORTED_LATER_LABEL, claude_cwd) {
                        Ok(claude_workspace) => {
                            let workspace_ids =
                                vec![silent_workspace.id.clone(), claude_workspace.id.clone()];
                            let outcome =
                            session_less_pane_stays_silent_while_session_pane_is_mirrored_exercise(
                                &guild,
                                &silent_workspace,
                                &claude_workspace,
                            )
                            .await;
                            cleanup_real_claude_session_dir(&home, &claude_workspace.pane_id);
                            (workspace_ids, outcome)
                        }
                        Err(error) => (vec![silent_workspace.id.clone()], Err(error)),
                    }
                }
                Err(error) => (vec![], Err(error)),
            };
        let mut closed = Ok(());
        for space_id in &workspace_ids {
            let result = close_workspace(space_id);
            closed = closed.and(result);
        }
        let _ = fs::remove_dir_all(&silent_cwd_dir);
        let _ = clear_directory_contents(&claude_cwd_dir);

        let channels_left = blocked_capture_cleanup(&guild).await.unwrap();
        let tabs_left = remaining_tabs(SESSION_REPORTED_LATER_LABEL)
            .expect("the hc layout lists tabs for the zero-leftover check");
        let workspaces_left = remaining_workspaces(SESSION_REPORTED_LATER_LABEL)
            .expect("the hc layout lists spaces for the zero-leftover check");
        let terminals_left: Result<usize, String> = workspace_ids
            .iter()
            .map(|space_id| leftover_terminals("herdr.space", Some(space_id)))
            .sum();
        let terminals_left =
            terminals_left.expect("hc lists terminals for the zero-leftover check");
        assert!(closed.is_ok(), "{closed:?}");
        assert_eq!(terminals_left, 0, "named zero-leftover check");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(channels_left, 0, "named zero-leftover check");
        assert_eq!(tabs_left, 0, "named zero-leftover check");
        assert_eq!(workspaces_left, 0, "named zero-leftover check");
    }
}
