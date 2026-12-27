# herdr-connect-rs

Two-way Rust bridge between Discord or Slack and coding agents in local herdr-core (`hc`) terminals, through a shared chat interface. herdr-app arranges those terminals into spaces and tabs; Discord mirrors each space as a workspace channel and each tab as a thread, and Slack mirrors each tab as a channel. The owner reads agent replies and answers prompts, permission requests, and questions from chat.

The bridge reads agent session IDs from Rex. A Rex session is a space and a Rex window is a tab. The Claude hook installed by `rex skill setup --agent claude` supplies its ID in a `--resume` command from `program_resume_records`, including records Rex marks as wrapped. The Codex SessionStart hook writes the ID to the terminal as the `msg` of the named OSC 7501 record `herdr-connect.session`. A tab stays visible to the bridge without a session when Rex has no valid ID for it. The hc host below is used by its live tests, which need hc installed.

The Slack adapter uses `slack-morphism`. The `slack` bridge reads `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN`, and `SLACK_OWNER_ID`; tests read the Slack test app's `SLACK_TEST_BOT_TOKEN`, `SLACK_TEST_APP_TOKEN`, and `SLACK_TEST_OWNER_ID`. The team ID comes from `auth.test`. Each mirrored tab has one public Slack channel named `<space label>-<space id prefix>-<tab label>-<tab id prefix>` in lowercase Slack channel-name format, retaining Unicode letters and numbers. Each id prefix is the last 10 characters of the Rex session or window uuid, such as `643f54fa8f`. Labels are shortened to fit 80 characters; the id prefixes are preserved. The topic stores the full ids as `herdr workspace [<space id>] tab [<tab id>]`. The owner is invited when the channel is created. There are no workspace channels or bot thread-parent messages.

Owner messages, agent replies, activity, permission cards, and question cards use the tab channel. Terminal prompts use the owner's display name and avatar, fetched once at startup through `users.info`; profile lookup failure stops startup. An accepted owner prompt appears as a `Prompt submitted` task in the agent's activity plan block instead of an ephemeral reply. Free-text-answer acknowledgements are ephemeral messages to the owner. Working status uses `assistant.threads.setStatus` on the latest accepted owner message; it is visible in the channel view. It remains set while any agent in the tab works. Every working status call, including the 60-second keepalive, sends one `loading_messages` entry in place of Slack's default loading texts: the title of the newest task in the channel's activity plan block, such as `Prompt submitted` or `Bash: cargo test`, or `Working…` when the channel has no plan block; a title longer than 50 characters is cut to its first 49 characters and `…`. Each new task refreshes the status. slack-morphism has no `loading_messages` field, so the bridge sends this call through its generic HTTP session API. Status errors are logged without failing accepted prompts or successful posts.

Socket Mode uses one connection. Only owner messages, owner channel renames, and button taps are accepted. An archive event naming the owner closes its tab with `herdr-app do tab.close`, not its space; a refused close is logged, because an archived channel takes no messages. Other actors and deletion events without owner proof close nothing. Closing a tab renames and archives its channel to release the original name. Space and tab renames reconcile channel names; startup also reconciles names, removes obsolete topology with hc ids, and carries channels with old Herdr ids over (see [Deploy](#deploy)). When the `channel_name` message names the owner as the user who renamed a tab channel, the bridge renames the tab: a new name that keeps the bridge's `<space label>-<space id prefix>-` prefix and `-<tab id prefix>` suffix sets the tab label to the part between them, and any other name becomes the whole tab label. The tab rename then renames the channel back to the bridge format. A refused rename is posted in the channel as `refused: <error>`. A rename by anyone else, or to the name the bridge sets, changes nothing. Renames and channel closure run in background tasks; rate limits do not block message delivery.

The `slack` subcommand runs the shared bridge loop with the same `testrun-` exclusion as the no-argument Discord run. The service uses Discord only. Permission cards have Allow and Deny buttons; question cards show headers and option descriptions. Single-choice questions have buttons; multiple-choice questions have a menu followed by Submit choices. Empty submissions receive an ephemeral refusal and keep the card open. When a question card is retired after the agent leaves `blocked`, Slack preserves the question text and removes its buttons with a Resolved label. Tests run serially in the configured Slack test workspace and count only unarchived `testrun-` channels in their zero-leftover check.

The ignored owner acceptance driver prints each `OWNER ACTION:` and waits up to 20 minutes: message, terminal prompt owner profile and visible working status, working status cleared after settling, Deny, Allow, single choice, multiple choice, free text, then channel archive. Permission cards expire after 45 seconds; the working task runs an allowed three-minute Python wait. The driver owns a `testrun-` space with Claude, an isolated broker, and one Socket Mode connection, and cleans up its resources. It needs the test prerequisites in [Tests](#tests). Take production snapshots separately before and after.

```bash
set -a; . ./.env >/dev/null 2>&1; set +a
HERDR_APP_HOME=/tmp/herdr-app-test cargo test tests::slack_owner::owner_acceptance_runs_in_order -- --ignored --exact --nocapture --test-threads=1
```

## Architecture

Each bridge process connects hc to Discord or Slack through the shared chat interface. Discord events arrive over its Gateway WebSocket; Slack events and button taps arrive over Socket Mode. Both adapters use their service's HTTP API for delivery. Discovery, events, prompts, and keys go through the herdr-core `hc` server's Unix socket. Tab and space renames and closes run `herdr-app do` as a subprocess, so they need a running herdr-app window; the window then rewrites its layout in the `herdr-app` hc doc.

```mermaid
flowchart LR
  owner[Owner]
  discord[Discord]
  slack[Slack]
  bridge[herdr-connect-rs]
  hc[hc server]
  app[herdr-app window]
  terminals[Agent terminals]

  owner -->|message in a tab thread| discord
  owner -->|message in a tab channel| slack
  discord -->|"Gateway WebSocket<br/>MESSAGE_CREATE"| bridge
  slack -->|Socket Mode: events and button taps| bridge
  bridge -->|HTTP: cards, channels, threads| discord
  bridge -->|HTTP: messages, cards, channels, status| slack
  bridge -->|"hc JSON-RPC events.subscribe doorbell"| hc
  bridge -->|"hc JSON-RPC: doc.get herdr-app, terminal.list, terminal.label, terminal.read"| hc
  bridge -->|"hc JSON-RPC: terminal.send, terminal.keys, terminal.get, terminal.interrupt"| hc
  bridge -->|"herdr-app do: tab.rename, space.rename, tab.close, space.close"| app
  app -->|"writes the herdr-app layout doc"| hc
  hc --> terminals
```

### herdr-core and herdr-app

The bridge sends newline-delimited JSON-RPC 2.0 requests to the hc socket at `HC_SOCKET`, or at `$XDG_RUNTIME_DIR/herdr-core/default.sock` when `HC_SOCKET` is unset. Each call opens its own connection and waits up to 10 seconds for its result, 75 seconds for `terminal.send`, because hc holds a send for up to 60 seconds after the last key of a draft typed in the terminal, and 20 seconds for `terminal.interrupt`, which watches for 10 seconds. An hc error becomes `hc <method> failed: <kind>: <message>`.

| hc method | Use |
|-----------|-----|
| `doc.get` with name `herdr-app` | Spaces and tabs, from herdr-app's layout doc |
| `terminal.list` | Agents: app, status, labels, and foreground process |
| `terminal.label` | The Claude session label |
| `terminal.read` | The displayed Claude dialog, for question and blocked cards |
| `events.subscribe` | The doorbell stream |
| `terminal.send` | Owner prompts and free-text answers |
| `terminal.keys` | Question answers, and Enter and Ctrl+U for a stalled prompt |
| `terminal.get` | Status and turn number while a stalled prompt is retried |
| `terminal.interrupt` | The Stop button |

- **Topology:** herdr-app writes its spaces and tabs to the hc doc named `herdr-app`. Space ids are `sp` and tab ids are `tb`, each followed by 32 hex digits. A space without a name is labeled with the last component of its folder, or with the folder itself when it has none, such as `/`, as hc's `where` label shows it; a space with neither a name nor a folder is an error. A tab without a name is labeled with its 1-based position, such as `2`. A doc at version 0 is an error, because herdr-app has never written its layout; a doc that does not parse is an error too.
- **Agents:** a terminal is an agent when hc lists it as `live`, its `status.app` is `claude-code` or `codex`, and its `herdr.tab` label names a tab in the layout doc. The agent's status is hc's `status.state`: `idle`, `working`, `blocked`, or `done`. Its working directory is that of its foreground process.
- **Sessions:** a Claude session is the `sessionId` in `~/.claude/sessions/<pid>.json` that Claude writes for the terminal's foreground process. Live hc tests still set the `herdr-connect.session` terminal label. A Codex session is the `session_meta` id in the first line of the rollout file, a `rollout-*.jsonl` file under a `sessions` directory, that the terminal's foreground Codex process holds open, read through `/proc/<pid>/fd`. Codex creates that file when the first prompt is submitted. An unfinished first record leaves that terminal without a reported session until the record is complete; it does not stop discovery of other agents.
- **Events:** the bridge keeps one `events.subscribe` stream. Every frame except `heartbeat` and `size` makes it read the layout doc and `terminal.list` again and compare the new snapshot with the previous one. When the stream ends, the bridge subscribes again with backoff from 250 ms to 30 s.
- **Terminal ids:** the bridge tracks each agent by its hc terminal id, such as `t7`. hc sets `HC_TERMINAL_ID` in every terminal it runs, so vendor hooks send that id with permission requests and activity frames, and the bridge finds the space and tab through the agent with that id.
- **herdr-app:** renames and closes run `herdr-app do tab.rename`, `space.rename`, `tab.close`, or `space.close` with a JSON argument; closes pass `confirmed: true`. `herdr-app` must be on the bridge's `PATH`. The command reaches the window whose home is `HERDR_APP_HOME`, or `~/.config/herdr-app` when it is unset, and fails when no window is open there. The window then rewrites the layout doc, and the next doorbell reconciles chat names or deletes chat topology.

### Discord adapter

The following topology and delivery rules describe Discord. Slack uses the tab channels described above; both adapters share the session watchers and agent interaction logic.

- **hc → Discord:** at startup, the bridge reads spaces, tabs, and agents as described above and syncs eligible workspace channels and tab threads in a task beside the event loop. It then deletes obsolete topology with hc ids within its scope: production preserves `testrun-` resources, and test bridges preserve production resources. hc sends no close or rename events, so a space or tab missing from the next snapshot closes its chat topology, and a changed label renames it. The mirror is four rules, one watcher per agent terminal:

  1. **An agent terminal with a session appears:** create its tab thread and open one watcher on its vendor log at the saved reading position, or at the current end when this bridge has no saved position -- or at position 0 if the log does not exist on disk yet, so the whole log it later writes is posted. A session whose log is created after the bridge first saw the terminal without a session is also followed from position 0, so the first prompt and its reply are mirrored. For a Codex session with several rollout files, follow the file with the newest filename timestamp; continuation files belong to the same session, and older files are not merged. A Claude session log is `{session-id}.jsonl` under a Claude config `projects` directory, found by that id, so a later tab cwd does not hide it; when the same id also exists under the current cwd slug, follow that file. Once a terminal follows that file, a later cwd keeps it while it still exists, keyed by session id, so doorbells do not walk every Claude project directory. An agent terminal without a session is not mirrored: no tab thread and no card of any kind, until a later snapshot reports one (its workspace channel is per space and may still exist because another agent in it has a session). A tab with an agent session whose label is still its position number is renamed with `herdr-app do tab.rename` to a readable `word-word-word` name derived from its tab id, and its thread is named from that label like any owner-given label; owner-given labels are never touched, and a tab already carrying a generated name is not renamed again. A tab whose rename fails keeps its numeric label, is not mirrored, and is retried on every pass; its error is logged once per tab until a rename succeeds. The first snapshot after start emits no transition cards; saved log backlog is still posted.
  2. **The log gains a complete assistant text:** post it as its own plain message (never a tool call), in log order. This is per log position, and status plays no part -- a text written while the agent is `working`, `done`, or `idle` is posted the same way. A bridge restart resumes saved prompt and assistant reading positions, so messages written while the bridge was down are posted once. Discord and Slack save their positions separately in the state directory that [Configuration](#configuration) describes; separately, each message's nonce is derived from its log position, so if the same position were ever posted twice within Discord's nonce window it would be suppressed as an exact repeat. Content comes from the reported session's vendor log, not from the terminal screen.
  3. **The agent goes `blocked`:** post the blocked, permission, or question card. `working` and `done` post nothing -- a settled turn's reply, and a failed turn's error, both reach Discord as the agent's own live text under rule 2, not as a turn-end card. On the initial transition to a Claude question dialog containing the `Type something` option, the bridge polls the terminal screen with hc `terminal.read` and the vendor log for up to three seconds before building its card. Later checks of that dialog read each once without waiting. Permission and other dialogs skip the question wait.
  4. **The agent terminal leaves the snapshot, or its session resolves to a different log:** close the watcher. A closed tab deletes its Discord thread; a closed space deletes its Discord workspace channel (Discord removes its threads with it). Whenever the bridge deletes a tab thread, or the audit log shows that the owner deleted one, the "started a thread" system message Discord posted for it in the workspace channel is deleted too, which carries the thread's own id. Deletion is two-way: when the owner deletes a tab thread in Discord, the bridge runs `herdr-app do tab.close` for the tab named in the thread's `[tab_id]` suffix, and when the owner deletes a workspace channel it runs `herdr-app do space.close` for the space mapped to that channel by the bridge's channel registry. A refused tab close or space close is logged, because its thread or channel is gone. The bridge closes something only when the guild audit log has a `THREAD_DELETE` or `CHANNEL_DELETE` entry for that thread or channel whose user is `DISCORD_OWNER_ID`. A deletion by anyone else, including the bot's own token, a deletion with no matching entry, and a failed audit-log request close nothing; a failed request is logged. Reading the audit log needs the bot's View Audit Log permission; without it the request fails with HTTP 403, so a deletion of a bridge thread or workspace channel logs that error and closes nothing. The tab is resolved from a durable registry of bridge-owned thread ids that cache invalidation and refetches never clear (filled from in-scope fetches, creates, and archived listings), so a thread that auto-archived or left the cache is still resolved; a deleted thread the registry does not hold is not a live tab's thread and is ignored, with no herdr-app call and no notice. Each in-scope workspace channel's archived threads are registered at startup in a task independent of the hc snapshot and the delete pass, so the thread of a sessionless tab that auto-archived is still resolved; a listing that fails is logged as an error. The close runs `herdr-app do` while holding the topology cache lock, so a delivery or sync that takes the lock afterwards finds the tab gone; a delivery that raced ahead of the gateway event can create one replacement thread first, and the close then ends the tab and the bridge's tab-closed handling deletes that replacement. When the bridge deletes a thread or channel itself, it drops that id from the registry. That is the only time a watcher closes.
- **Terminal prompts → Discord:** the owner's display name and avatar are fetched once at startup from `GET /users/{DISCORD_OWNER_ID}`. For every agent terminal with a session and a resolved tab thread, following its vendor log for new user prompts starts the moment the bridge first sees the terminal, using the same `notify` watch that drives live text: each new prompt is posted once into the tab thread, in log order, before any assistant text it produced, through a bridge-owned webhook (`herdr-connect owner`, one per workspace channel, found by name or created) executed with the owner's identity and `thread_id`. Without a saved reading position, a prompt already in the log at that first sight is never replayed. A prompt the bridge itself just submitted from Discord is recognized once and dropped rather than mirrored back into the thread it came from. No thread or no session: dropped silently; a delivery error against an unknown channel or unknown webhook clears the cached route or webhook and logs, and the next mirrored prompt resolves both again through the cache-first path -- there is no in-call retry.
- **Discord → hc:** gateway events. An owner message in a thread named `… [tab_id]` under topic `herdr workspace [space_id]` is sent to its terminal with hc `terminal.send` when exactly one matching agent is `idle`, `done`, or `working`; a `blocked` agent is refused because its dialog would receive the text, except a reply in the thread of an open question card, which is that question's free-text answer. The bridge keeps no queue. Claude can queue a prompt sent while working; Codex can incorporate an accepted prompt into its current turn. A failed submission receives a refusal reply. The bridge suppresses the submitted prompt’s echo. When hc reports that a prompt sent to an `idle` or `done` terminal did not start a turn, the bridge presses Enter, and if the terminal is still neither `working` nor on a later turn after five seconds, it presses Ctrl+U and sends the prompt once more. Other surfaces stay silent.

For Discord, identity is the topic and the `[tab_id]` suffix. A workspace channel is named after its space label in lowercase Discord channel-name format, and a thread `<tab label> [<tab id>]`. Space and tab renames, and startup, rename every channel and thread whose name differs from the layout doc. Renames run in background tasks; Discord's rename limit does not block message delivery. Renames also run the other way. When the owner renames a tab thread, the bridge renames the tab to the new name without a trailing ` [<tab id>]`; when the owner renames a workspace channel, it renames the space to the new name. Both run `herdr-app do`. A refused tab rename is posted in the renamed thread as `refused: <error>`; a refused space rename is logged, because refusal replies go only in tab threads. The bridge acts only when the guild audit log has a `THREAD_UPDATE` or `CHANNEL_UPDATE` entry for that thread or channel whose user is `DISCORD_OWNER_ID` and whose new name is the current name. A rename by anyone else, or to the name the bridge sets, changes nothing. The changed layout then renames the thread back to `<tab label> [<tab id>]`; Discord allows two name changes per channel in 10 minutes, so this rename can wait for that limit.

### Shared agent behavior

Claude terminal prompts require a human origin or an older record without an origin; plugin messages and other non-human origins are not mirrored. Queued Claude prompts require a human origin. Both forms remove Claude's pasted-content wrappers and restore escaped inner pasted-content tags before mirroring or echo suppression.

- **Permissions (optional):** `herdr-connect-rs hook` uses `HERDR_CLAUDE_BROKER_SOCKET`, or each `--socket <path>` you pass; with several sockets it sends the request to every broker and the first decision wins, so one hook shows cards in both chat services. The hook process treats `REX_BLOCK` as the terminal signal: Rex sets it in every block, and vendor hooks inherit it. When `REX_BLOCK` is unset, the session is not in a Rex terminal and the hook returns allow in that vendor's hook format without contacting a broker. When it is set, the hook sends the block id with the request, and the broker shows the cards in the chat route of the tab that holds that terminal's agent. A request from a terminal that holds no agent is refused with `permission request terminal <id> has no agent in hc`. Cursor is not an agent. Install the matching [Claude](examples/claude-hooks.json), [Codex](examples/codex-hooks.json), or [Cursor](examples/cursor-hooks.json) hook configuration to enable Allow/Deny cards in either chat service. Live hc tests still send `HC_TERMINAL_ID` to the same binary; that path is unused by the bridge entry points.
- **Activity (optional):** `herdr-connect-rs activity --vendor claude` and `--vendor codex` use the same broker socket and hook configurations. Each tool call updates one message per agent terminal per turn in its Discord thread or Slack channel. The first call posts it, later calls edit it, and a new turn starts a new message. Slack displays its activity message as a plan block with one task per tool call, the total call count, completed earlier tasks, and the newest task in progress. An accepted owner prompt adds a `Prompt submitted` task, posting the message if the agent has none; the call count excludes it, and a block with no tool calls is titled `Prompt submitted`. The block keeps the latest 50 tasks and retains the text field used for notifications and restart cleanup. The message also carries a Stop button. When the owner taps it, the bridge sends Esc to the agent's Rex terminal and waits up to 10 seconds for it to leave `working` or `blocked`; it logs an error if the terminal is still in one of those states. A tap from anyone else, or a tap after the agent is no longer `working` or `blocked`, does nothing. Slack deletes the message when the agent goes `idle` or `done`, when an agent returning from `blocked` to `working` starts a new message, or when Claude's `Stop` hook reports the end of the main turn. A Claude agent can stay `working` while a background agent or task runs, so the `Stop` entry in the Claude example deletes the message as soon as Claude replies; later background tool calls post a new message, which the next `Stop` or the `idle` or `done` status deletes. At startup, Slack also deletes its own activity messages that a previous run left in the newest 100 messages of each mapped channel. The activity hook sends the `REX_BLOCK` of its terminal and sends nothing outside a Rex terminal. The bridge finds the space and tab of that terminal in its latest Rex snapshot, and drops a frame if the snapshot has no such agent, the tab has no chat route, or the agent is not `working` with a session.
- **Questions (Claude only):** `AskUserQuestion` opens Claude's terminal dialog and puts the agent in `blocked`. The owner can answer there or through either chat service; no hook or deadline applies. Cards mention the owner and use the pending vendor log plus the displayed dialog. Single-select questions have option buttons. Multiple-choice questions use a Discord select menu or a Slack menu followed by Submit choices. A message in the mapped thread or channel supplies a single-select free-text answer; multi-select free text is refused.

  Answers type the native dialog keys through hc `terminal.keys`, with free text sent through `terminal.send`: an option number for single select; option numbers, `right`, and a final `enter` for multiple choice; the free-text option number, text, and `enter` for free text. A multi-question call updates one card as each answer advances the dialog, with an extra `enter` to submit the final single-select or free-text answer on its review screen. Before typing, the bridge rechecks the dialog. A terminal answer retires the card or advances it to the next question; failed input asks the owner to answer in the terminal. When the agent leaves `blocked`, Discord shows `resolved: agent terminal left blocked`; Slack retains the question with a Resolved label. Partially toggled terminal choices remain in place when a chat answer is typed.

The no-argument Discord bridge and the `slack` bridge exclude `testrun-` spaces, tabs, chat channels, and Discord threads or threads under test channels. Their messages, buttons, and close events are ignored, and cleanup preserves their topology. Both adapters default to test-only scope: inbound messages, buttons, deletions, and archives require both a test chat resource and a `testrun-` space or tab. Production events receive no response; Discord test deletion registries contain only test topology. Test cleanup deletes every `testrun-` Discord channel and thread in the configured guild. Run tests serially with the Discord service up; allow only one Socket Mode connection to the Slack test app. The service stays Discord-only.

## Configuration

`.env` (mode `600`, gitignored) contains the credentials for the selected adapter:

- `DISCORD_TOKEN`
- `DISCORD_GUILD_ID`
- `DISCORD_OWNER_ID`
- `SLACK_BOT_TOKEN`
- `SLACK_APP_TOKEN`
- `SLACK_OWNER_ID`
- `SLACK_TEST_BOT_TOKEN`, `SLACK_TEST_APP_TOKEN`, and `SLACK_TEST_OWNER_ID` for the Slack test app; tests never read the production Slack variables

Set `HC_SOCKET` if the hc socket is not `$XDG_RUNTIME_DIR/herdr-core/default.sock`. Renames and closes reach the herdr-app window at `HERDR_APP_HOME`, or at herdr-app's default home when it is unset. Saved reading positions go in `$BOT_ORG_HOME/herdr-connect`, or in `$XDG_STATE_HOME/herdr-connect` (default `~/.local/state/herdr-connect`) when `BOT_ORG_HOME` is unset. Slack discovers its team through `auth.test`. Its bot needs `users:read` and `chat:write.customize` to mirror prompts with the owner profile. Never print or commit `.env`. Keep one production bridge per chat destination. Both adapters default to test-only scope; the no-argument, `slack`, and `broker` entry points select service scope. Standalone `broker` keeps test-run exclusion disabled.

The no-argument command selects Discord. Use `cargo run -- slack` for Slack. Tests connect only to the Slack test app, so the production Slack bridge can stay connected while tests run.

```bash
set -a; . ./.env >/dev/null 2>&1; set +a; cargo run
```

## Deploy

1. Run the Rex server; `rex whoami` reports it.
2. Install the binary the service runs with `cargo install --path .`; the [systemd user service example](examples/herdr-connect.service) runs `~/.cargo/bin/herdr-connect-rs`. The bridge no longer reads `HERDR_SOCKET_PATH`, so remove it from an installed unit.
3. Add the SessionStart entry from the [Codex hook example](examples/codex-hooks.json) and review it in Codex. Keep existing `activity` and `hook` entries, including their `--socket` arguments. Install the Claude resume hook with `rex skill setup --agent claude` and remove any legacy `session --vendor claude` hook. Start Codex as shown in [Codex terminals](#codex-terminals).
4. Restart each bridge service.
5. Copy the [stopped-bridge alert](examples/bridge-stopped-alert.timer) units into `~/.config/systemd/user/` and enable the timer with `systemctl --user daemon-reload && systemctl --user enable --now bridge-stopped-alert.timer`. It posts one Slack message to `bridge-alerts` for each of `herdr-connect.service` and `herdr-connect-slack.service` that stays stopped, then at most once a day until that unit is active again.

The bridge carries the chat topology created for old Herdr over to hc instead of deleting or archiving it. Old Herdr ids, such as `w1` and `w1:t3`, stored in Discord workspace channel topics, Discord tab thread names, and Slack tab channel topics are rewritten to hc ids when exactly one hc space or tab has the same name:

- **Discord workspace channel:** its name equals the channel name of exactly one hc space.
- **Discord tab thread:** it is in that channel and its label equals the name of exactly one tab in that space. An archived thread is unarchived.
- **Slack tab channel:** its name combines the names of exactly one hc space and tab with the old ids. Archived Slack channels are not candidates.

Carry-over runs wherever the bridge would otherwise create a channel or thread, at startup and later, so a tab renamed after the deploy still carries over. An old-format item that matches nothing, or matches more than one space or tab, stays as it is and is not mirrored; the startup sweep deletes or archives only items with hc ids. In test-only scope, carry-over touches only `testrun-` items. Closing an hc space still deletes its Discord workspace channel with all its threads, including old threads that matched no tab.

## Tests

Run the offline integration suite with `cargo test --test offline`. The live integration suites are `discord_live` and `slack_live`.

The suite runs against the real hc server, a running herdr-app window, the real Discord guild, and the Slack test app. Run a hidden herdr-app window for tests so their `testrun-` spaces stay out of the window you use, and point `HERDR_APP_HOME` at its home; tests that create spaces refuse to start when `HERDR_APP_HOME` is unset.

```bash
HERDR_APP_HOME=/tmp/herdr-app-test xvfb-run -a -s "-screen 0 1600x1000x24" herdr-app &
HERDR_APP_HOME=/tmp/herdr-app-test herdr-app status
set -a; . ./.env >/dev/null 2>&1; set +a
HERDR_APP_HOME=/tmp/herdr-app-test cargo test -- --test-threads=1
```

- Fixtures create each `testrun-` space with `herdr-app do space.new` in a folder under `~/.cache/herdr-connect-testrun/`, wait for it in the layout doc, and clean up with `herdr-app do space.close` and `hc rm` for the finished terminals before a named zero-leftover check.
- Claude agents run `$HOME/.local/bin/claude`; a version manager's `claude` shim can fail inside an hc terminal. Codex agents run `codex --no-daemon -c check_for_update_on_startup=false`.
- Fixtures pass `PATH`, `CLAUDE_CONFIG_DIR` and `CODEX_HOME`, when set, to the agents they start, so agents run the `claude` and `codex` that the test's `PATH` finds. The Codex activity test needs `CODEX_HOME` set to the home of the active Codex account.
- Slack owner rename/archive checks and the socket delivery check wait up to 90 seconds for their matching events. A live rename event arrived after 60.66 seconds while the connection remained healthy.
- The Discord startup-sweep tests refuse with `startup sweep refused before deletion of non-testrun topology` while the guild holds production topology with hc ids that the layout doc does not list. Channels and threads with old Herdr ids are never sweep candidates and do not cause the refusal.

## Codex terminals

In Rex, start Codex with `codex --no-daemon`. The SessionStart hook finds the terminal through its parent processes and writes the session ID there. Rex records belong to the foreground process that reported them, so a leftover record from a previous Codex process cannot identify its replacement.

Codex dispatches SessionStart on the first turn, including after `/new`. A process restart leaves the replacement without a session until that hook runs. With `/new`, the same process retains its last reported ID until Codex starts the first turn of the new thread. When the bridge sees a fresh session replace a log it was already following, it reads the new log from the start so the first prompt and reply can be mirrored.

## Docs

- [AGENTS.md](AGENTS.md) — how to work in this repo
- [CONTEXT.md](CONTEXT.md) — terms
- [ROADMAP.md](ROADMAP.md) — remaining work
