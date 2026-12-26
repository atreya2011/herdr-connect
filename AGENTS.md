# Agent instructions

How to change this crate. Architecture is in [README.md](README.md). Terms are in [CONTEXT.md](CONTEXT.md). Remaining work is in [ROADMAP.md](ROADMAP.md). Current Rust tests override historical TypeScript issues.

## Commands

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --test offline
set -a; . ./.env >/dev/null 2>&1; set +a; HERDR_APP_HOME=/tmp/herdr-app-test cargo test -- --test-threads=1
```

While you work, run only the tests that cover your change, and run the full suite once at the end. When several agents or worktrees build at once, start each cargo command with `flock /tmp/herdr-connect-cargo.lock`; parallel builds overloaded the machine and made every one of them slower.

The full test run needs the hc server and a herdr-app window at `HERDR_APP_HOME`; [README.md](README.md#tests) shows how to run a hidden one with `xvfb-run`. Never print or commit `.env`. Live tests create only `testrun-` spaces and chat channels, clean up on every path, and end with a named zero-leftover check.

## Laws

- **Behavior first**: build the behavior, verify it on the real services, then write tests that assert what you observed. Never write tests first.
- **Real services only**: no mocked, stubbed, faked, or emulated service clients or responses, and no test-run servers posing as a service. Socket tests connect to the real running hc socket; live hc tests also need `HERDR_APP_HOME` set to the home of a running herdr-app window, and the Codex activity test needs `CODEX_HOME` set to the home of the active Codex account. Discord tests run against the real guild. Vendor-log tests read native agent logs or temporary local records and databases.
- **Barebones**: overengineering is evil. No abstractions beyond what tests force, no speculative configurability.
- **No fallbacks**: mandatory behavior that fails must fail fast through the error surface. Placeholder values, invented defaults, and silent recovery are forbidden.
- **No reinvented wheels**: use battle-tested crates where they replace real hand-rolled complexity — and only then. A crate earns its place; speculative dependencies are overengineering.
- **Strictest lints**: no lint `allow` anywhere in source. The manifest has two exceptions: `multiple_crate_versions`, justified by a comment, and `missing_errors_doc`, because this repository has no code comments.
- **Idiomatic Rust**: `Result` errors, no panics in library paths, no `block_on` in library code, references where callers keep using values.
- **Reproduction or rejection**: a bug claim without a reproducing failing test or exact command evidence is rejected unread.
- **Honest reporting**: no green claim without pasting the run that proves it. The orchestrator independently re-runs all gates; false green claims are treated as defects.
- **Bounded change**: one commit changes at most 1,000 hand-written lines; generated files such as `Cargo.lock` are excluded from the count.
- **No ghost cases**: code and tests exist only for behavior with evidence — a reproduced defect, a real log, or a stated requirement. Hypothetical situations get neither code nor tests.

## Repo conventions

- Commits go to `main` in small atomic chunks.
- Source is modules under `src/` with crate-root re-exports.
- Prompts may stall at the terminal level for any vendor. The bridge acknowledges submission with state unconfirmed and, when hc `terminal.send` reports that the prompt did not start a turn, recovers with a two-rung ladder: Enter first; only if the terminal is still neither `working` nor on a later turn after five seconds, Ctrl+U then one fresh resubmission. The ladder never runs for an agent that was `working` at submission: the agent queues that prompt. It never runs for a prompt that starts with `/`: a local slash command such as Claude's `/cost` opens a dialog without starting a turn, and the ladder would type into that dialog.
- Refusal replies exist only inside mapped Discord tab threads or Slack tab channels.
- Use the terms in `CONTEXT.md`. Read `ROADMAP.md` before selecting new implementation work.
