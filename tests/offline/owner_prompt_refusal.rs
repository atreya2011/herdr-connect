use herdr_connect_rs::should_handle_owner_message;

#[test]
fn owner_filter_cases() {
    let cases = [
        ("42", false, "42", true),
        ("41", false, "42", false),
        ("42", true, "42", false),
    ];
    for (author_id, is_bot, owner_id, expected) in cases {
        assert_eq!(
            should_handle_owner_message(author_id, is_bot, owner_id),
            expected,
            "author_id={author_id}, is_bot={is_bot}, owner_id={owner_id:?}"
        );
    }
}
