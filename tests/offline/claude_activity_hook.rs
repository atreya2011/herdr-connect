use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use herdr_connect_rs::ENV_REX_BLOCK;
use serde_json::Value;
use tokio::io::AsyncReadExt;
use tokio::net::UnixListener;

fn socket_path(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "herdr-connect-rs-activity-{label}-{}-{}.sock",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is after unix epoch")
            .as_nanos()
    ))
}

const REX_TERMINAL: &str = "block:01a23056-79c7-7bad-bfff-5d4e027ee397";

fn invoke_activity(payload: &str, socket: &Path) -> std::process::Output {
    invoke_activity_for_vendor(payload, "claude", socket, Some(REX_TERMINAL))
}

fn invoke_activity_for_vendor(
    payload: &str,
    vendor: &str,
    socket: &Path,
    terminal: Option<&str>,
) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_herdr-connect-rs"));
    command
        .args(["activity", "--vendor", vendor, "--socket"])
        .arg(socket)
        .env_remove("HC_TERMINAL_ID")
        .env_remove(ENV_REX_BLOCK);
    if let Some(terminal) = terminal {
        command.env(ENV_REX_BLOCK, terminal);
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn activity subcommand");
    child
        .stdin
        .take()
        .expect("activity stdin is piped")
        .write_all(payload.as_bytes())
        .expect("write activity payload");
    child
        .wait_with_output()
        .expect("wait for activity subcommand")
}

async fn recv_frame(listener: &UnixListener) -> Option<Value> {
    let (mut stream, _) = tokio::time::timeout(Duration::from_millis(500), listener.accept())
        .await
        .ok()?
        .expect("accept activity connection");
    let mut buffer = Vec::new();
    tokio::time::timeout(Duration::from_millis(200), stream.read_to_end(&mut buffer))
        .await
        .expect("read activity frame within bound")
        .expect("read activity frame");
    serde_json::from_slice(&buffer).ok()
}

const CURSOR_PRE_TOOL_USE: &str = r#"{
    "conversation_id": "cursor-conversation",
    "generation_id": "cursor-generation",
    "hook_event_name": "preToolUse",
    "workspace_roots": ["/tmp/cursor-workspace"],
    "tool_name": "Shell",
    "tool_input": {"command": "git status --short"},
    "tool_use_id": "cursor-tool-use",
    "cwd": "/tmp/cursor-workspace",
    "agent_message": "Inspect the repository state"
}"#;

#[tokio::test]
async fn cursor_activity_subcommand_writes_the_documented_frame_only_inside_a_rex_terminal() {
    let cases = [
        ("inside a Rex terminal", Some(REX_TERMINAL), true),
        ("outside a Rex terminal", None, false),
    ];
    for (name, terminal, framed) in cases {
        let path = socket_path("cursor");
        let listener = UnixListener::bind(&path).expect("bind test listener");
        let output = tokio::task::spawn_blocking({
            let path = path.clone();
            move || invoke_activity_for_vendor(CURSOR_PRE_TOOL_USE, "cursor", &path, terminal)
        })
        .await
        .expect("activity process task completes");
        let frame = recv_frame(&listener).await;
        let _ = std::fs::remove_file(&path);

        assert!(output.status.success(), "{name}: {output:?}");
        assert!(output.stdout.is_empty(), "{name}: unexpected stdout");
        if !framed {
            assert_eq!(frame, None, "{name}: unexpected frame");
            continue;
        }
        let frame = frame.unwrap_or_else(|| panic!("{name}: no frame received"));
        assert_eq!(frame["kind"], "activity", "{name}");
        assert_eq!(frame["vendor"], "cursor", "{name}");
        assert_eq!(frame["terminal_id"], REX_TERMINAL, "{name}");
        assert_eq!(frame["session_id"], "cursor-conversation", "{name}");
        assert_eq!(frame["tool"], "Shell", "{name}");
        assert_eq!(frame["summary"], "Inspect the repository state", "{name}");
    }
}

fn invoke_activity_with_args(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_herdr-connect-rs"))
        .arg("activity")
        .args(args)
        .env_remove("HERDR_CLAUDE_BROKER_SOCKET")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("run activity subcommand")
}

#[test]
fn activity_subcommand_exits_zero_with_no_output_for_every_argument_error() {
    let cases: [(&str, &[&str]); 5] = [
        ("unsupported vendor", &["--vendor", "gemini"]),
        ("unknown flag", &["--vendor", "claude", "--oops"]),
        ("no arguments", &[]),
        ("--vendor with no value", &["--vendor"]),
        (
            "--socket with no value",
            &["--vendor", "claude", "--socket"],
        ),
    ];
    for (name, args) in cases {
        let output = invoke_activity_with_args(args);
        assert!(output.status.success(), "{name}: {output:?}");
        assert!(output.stdout.is_empty(), "{name}: unexpected stdout");
        assert!(output.stderr.is_empty(), "{name}: unexpected stderr");
    }
}

#[tokio::test]
async fn activity_subcommand_writes_nothing_for_malformed_input() {
    let path = socket_path("malformed");
    let listener = UnixListener::bind(&path).expect("bind test listener");
    let output = tokio::task::spawn_blocking({
        let path = path.clone();
        move || invoke_activity("{ malformed", &path)
    })
    .await
    .expect("activity process task completes");
    assert!(output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        recv_frame(&listener).await.is_none(),
        "malformed input must not write a frame"
    );
    let _ = std::fs::remove_file(&path);
}
