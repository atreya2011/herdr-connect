use serde_json::{Value, json};

use herdr_connect_rs::hc_call;

#[test]
fn hc_lists_terminals_and_reports_its_error_envelope() {
    let listed = hc_call("terminal.list", &json!({})).expect("real hc lists terminals");
    assert!(listed.get("terminals").is_some_and(Value::is_array));
    assert_eq!(
        hc_call("method.invalid.for.test", &json!({})),
        Err(
            "hc method.invalid.for.test failed: unknown_method: unknown method \"method.invalid.for.test\""
                .to_owned()
        )
    );
}
