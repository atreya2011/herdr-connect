use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

fn run_with_empty_environment(args: &[&str]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_herdr-connect-rs"))
        .args(args)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn herdr-connect-rs");
    let deadline = Instant::now() + Duration::from_secs(3);
    while child.try_wait().expect("poll child").is_none() {
        if Instant::now() >= deadline {
            child.kill().expect("kill child that did not exit");
            child.wait().expect("reap killed child");
            panic!("herdr-connect-rs {args:?} was still running after 3 seconds");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    child.wait_with_output().expect("collect child output")
}

#[test]
fn bridge_fails_at_startup_when_discord_variables_are_missing() {
    let output = run_with_empty_environment(&[]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "Missing required environment variables: DISCORD_TOKEN, DISCORD_GUILD_ID, DISCORD_OWNER_ID"
        ),
        "stderr was: {stderr}"
    );
}

#[test]
fn state_dir_flag_is_not_a_subcommand() {
    let output = run_with_empty_environment(&["--state-dir", "/tmp/explicit-override"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("unknown subcommand: --state-dir"),
        "evidence-bot-org-chat-default-herdr-connect-state-dir-to-bot-org-home-d18b42.md stderr was: {stderr}"
    );
}

#[test]
fn unknown_subcommand_is_an_error_and_starts_no_bridge() {
    let output = run_with_empty_environment(&["bogus"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("unknown subcommand: bogus"),
        "stderr was: {stderr}"
    );
}
