use herdr_connect_rs::decode_claude_permission_request;

#[test]
fn observed_read_permission_request_decodes_into_a_nonempty_command() {
    let payload = r#"{
  "session_id": "55555555-5555-4555-8555-555555555555",
  "transcript_path": "<home>/.claude/projects/-tmp/read-session.jsonl",
  "cwd": "/tmp/read-session",
  "prompt_id": "66666666-6666-4666-8666-666666666666",
  "permission_mode": "default",
  "hook_event_name": "PermissionRequest",
  "tool_name": "Read",
  "tool_input": {
    "file_path": "/etc/hostname"
  },
  "permission_suggestions": []
}"#;

    let interaction = decode_claude_permission_request(payload.as_bytes())
        .expect("observed Claude Read PermissionRequest decodes");
    assert_eq!(interaction.tool_name, "Read");
    assert_eq!(interaction.tool_input.command, "/etc/hostname");
}

#[test]
fn descriptionless_permission_requests_keep_the_tool_and_input() {
    use serde_json::json;

    for (tool, input, command) in [
        ("Bash", json!({"command": "pwd"}), Some("pwd")),
        (
            "Edit",
            json!({"file_path": "test.txt", "old_string": "before", "new_string": "after"}),
            None,
        ),
        (
            "Write",
            json!({"file_path": "test.txt", "content": "hello"}),
            None,
        ),
        (
            "WebFetch",
            json!({"url": "https://example.com", "prompt": "Read title"}),
            None,
        ),
        ("mcp__server__list", json!({}), None),
    ] {
        let payload = json!({
            "session_id": "session",
            "prompt_id": "prompt",
            "hook_event_name": "PermissionRequest",
            "tool_name": tool,
            "tool_input": input,
        });
        let interaction = decode_claude_permission_request(payload.to_string().as_bytes()).unwrap();
        assert_eq!(interaction.tool_name, tool);
        if let Some(command) = command {
            assert_eq!(interaction.tool_input.command, command);
        } else {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&interaction.tool_input.command).unwrap(),
                input,
            );
        }
    }
}

#[test]
fn question_and_plan_tools_keep_their_existing_permission_handling() {
    use serde_json::json;

    for (tool, input) in [
        ("AskUserQuestion", json!({"questions": []})),
        ("ExitPlanMode", json!({})),
    ] {
        let payload = json!({
            "session_id": "session",
            "prompt_id": "prompt",
            "hook_event_name": "PermissionRequest",
            "tool_name": tool,
            "tool_input": input,
        });
        assert!(decode_claude_permission_request(payload.to_string().as_bytes()).is_err());
    }
}
