# Herdr Chat Bridge

The bridge connects coding agents in local herdr-core (`hc`) terminals to Discord or Slack for a single owner. herdr-app arranges the terminals into spaces and tabs. Discord represents spaces as workspace channels and tabs as threads. Slack represents each mirrored tab as a channel, with no workspace channel or bot thread-parent message.

## Language

**Space**:
A herdr-app group of tabs, with an `sp` id and a name or folder, recorded in the layout doc.
_Avoid_: Herdr workspace, project

**Tab**:
A herdr-app tab inside one space, with a `tb` id and an optional name. An unnamed tab is labeled with its 1-based position.
_Avoid_: Window, page

**Layout doc**:
The hc doc named `herdr-app` in which the herdr-app window records its spaces and tabs. The bridge reads topology only from it; a doc at version 0 has never been written and is an error.
_Avoid_: Workspace list, tab list

**Agent terminal**:
A live Rex block whose app is Claude Code or Codex, in a Rex window that is a tab of a Rex session that is a space. The bridge keys it by its Rex block id, which hooks read from `REX_BLOCK`. Live hc tests still use an hc terminal keyed by `HC_TERMINAL_ID`.
_Avoid_: Pane, agent pane

**Workspace channel**:
The Discord channel representing exactly one space. Its topic stores the space id.
Slack has no workspace channels.
_Avoid_: Project channel, repository channel

**Tab thread**:
The Discord thread representing exactly one tab and its agent conversation.
Slack uses a tab channel instead.
_Avoid_: Pane thread, agent thread

**Tab channel**:
The public Slack channel representing one mirrored tab and its agent conversation. Its topic stores the space and tab IDs, and its name combines their labels and ID prefixes. Messages and cards go directly in this channel; no bot thread-parent message is created. Discord uses a tab thread instead.
_Avoid_: Workspace channel, tab thread

**Carry-over**:
Rewriting the old Herdr ids in a Discord workspace channel topic, Discord tab thread name, or Slack tab channel topic to the hc ids of exactly one space or tab with the same name, so the bridge keeps that item instead of creating a new one. Unmatched or ambiguous old items stay untouched.
_Avoid_: Migration, legacy cleanup

**Generated tab name**:
The readable `word-word-word` label the bridge gives an unnamed tab, still labeled with its position number, once an agent in it reports a session. It is derived from the tab ID, so the same tab always gets the same name, and owner-given labels are never replaced.
_Avoid_: Random name, default name

**Owner**:
The single person authorized to prompt agents and resolve permission requests, identified by `DISCORD_OWNER_ID` on Discord and `SLACK_OWNER_ID` on Slack.
_Avoid_: Admin, operator, allowed user

**Agent transition**:
An observed change in an agent's hc status: `idle`, `working`, `blocked`, or `done`.
_Avoid_: Status event, pane event

**Blocked card**:
The non-interactive Discord card or Slack message posted when an agent goes blocked and no live permission request or question card covers it, carrying the pending question or the agent's last context and mentioning the owner. Working and done post no card; Slack working status is separate.
_Avoid_: Transition card, end card, notification, log dump

**Reported session**:
The vendor session identity of an agent terminal, read from Rex. For Claude, it is the ID after `--resume` in a `program_resume_records` entry, including wrapped entries. For Codex, it is the `msg` of the foreground process’s `herdr-connect.session` status record. The SessionStart hook reports the new ID on the first turn, including after `/new` within the same process. An agent terminal without a valid Rex record has no session. Live hc tests still use the `herdr-connect.session` label for Claude and the open rollout for Codex.
_Avoid_: Terminal session, inferred session

**Owner prompt**:
Text authored by the owner in a Discord tab thread or Slack tab channel for semantic submission to its mapped agent through hc `terminal.send`. Submitted the same way to an idle, done, or working agent. Claude can queue a mid-turn prompt; Codex can incorporate it into the current turn. A failed submission receives a refusal reply.
_Avoid_: Key injection, terminal input

**Terminal prompt**:
Text the owner types directly into an agent terminal, mirrored into its Discord tab thread through the workspace webhook under the owner's identity, or into its Slack tab channel as a bot message customized with the owner's display name and avatar. Both adapters fetch that profile once at startup. An agent's echo of an owner prompt the bridge just submitted is suppressed.
_Avoid_: Owner prompt, terminal input, key injection

**Permission request**:
A synchronous vendor request that requires an allow or deny decision before the vendor continues.
_Avoid_: Blocked agent, menu prompt

**Permission card**:
The interactive Discord or Slack representation of a live permission request, with Allow and Deny buttons. Slack uses Block Kit.
_Avoid_: Blocked card, approval message

**Question card**:
The interactive representation of the `AskUserQuestion` question Claude's terminal dialog shows, including its header and option descriptions: option buttons for a single-select question, a Discord select menu or Slack menu with Submit choices for a multi-select question. An empty Slack submission leaves the card open and gives the owner an ephemeral refusal. Answering it types into that dialog; the owner can equally answer in the terminal.
_Avoid_: Permission card, blocked card, poll

**Live message**:
A plain message posted in the Discord tab thread or Slack tab channel for new complete assistant text in an agent's vendor log, whatever the agent's status. Assistant replies arrive this way; there is no turn-end card.
_Avoid_: Streaming message, partial reply, live card
