use crate::herdr::{STATUS_BLOCKED, is_numeric_label};
use crate::question::Question;
use crate::watcher::Transition;

const MAX_PART_LENGTH: usize = 1_900;
const MAX_THREAD_NAME_LENGTH: usize = 100;

#[derive(Debug, PartialEq, Eq)]
pub struct TransitionMessage {
    pub description: String,
    pub color: u32,
    pub mention_user: Option<String>,
}
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct AgentLogCapture {
    pub message: String,
    pub failure: Option<String>,
    pub question: Option<String>,
    pub pending_questions: Vec<Question>,
}

#[must_use]
pub fn create_transition_messages(
    transition: &Transition,
    capture: &AgentLogCapture,
    owner: &str,
) -> Vec<TransitionMessage> {
    let mut body = capture
        .question
        .as_deref()
        .unwrap_or(&capture.message)
        .to_owned();
    if let Some(failure) = &capture.failure {
        if !body.is_empty() {
            body.push_str("\n\n");
        }
        body.push_str(failure);
    }
    let color = if capture.failure.is_some() {
        0x00ed_4245
    } else {
        0x00fe_e75c
    };
    let mut parts = split_body(&body);
    let total = parts.len();
    if total > 1 {
        for (i, part) in parts.iter_mut().enumerate() {
            *part = format!("{}/{}\n{}", i + 1, total, part);
        }
    }
    parts
        .into_iter()
        .enumerate()
        .map(|(i, description)| TransitionMessage {
            description,
            color,
            mention_user: (transition.to == STATUS_BLOCKED && i == 0).then(|| owner.to_owned()),
        })
        .collect()
}
#[must_use]
pub fn split_live_message(text: &str) -> Vec<String> {
    split_body(text)
}

fn split_body(body: &str) -> Vec<String> {
    const PART_BUDGET: usize = MAX_PART_LENGTH - 10;
    let mut atoms = Vec::new();
    let mut index = 0;
    let lines: Vec<&str> = body.split('\n').collect();
    while index < lines.len() {
        if lines[index]
            .strip_prefix("```")
            .is_some_and(|info| !info.trim_start_matches('`').contains('`'))
        {
            let open = lines[index];
            let mut end = index + 1;
            while end < lines.len()
                && !lines[end]
                    .strip_prefix("```")
                    .is_some_and(|suffix| suffix.trim_start_matches('`').trim().is_empty())
            {
                end += 1;
            }
            let inner = lines[index + 1..end].join("\n");
            if open.len() + 7 >= PART_BUDGET {
                atoms.extend(chars_chunks(
                    &body_without_fences(open, &inner, end < lines.len()),
                    PART_BUDGET,
                ));
            } else if end >= lines.len() || format!("{open}\n{inner}\n```").len() > PART_BUDGET {
                let limit = PART_BUDGET - (open.len() + 7);
                atoms.extend(
                    chars_chunks(&inner, limit)
                        .into_iter()
                        .map(|part| format!("{open}\n{part}\n```")),
                );
            } else {
                atoms.push(format!("{open}\n{inner}\n```"));
            }
            index = end + 1;
        } else {
            atoms.push(lines[index].to_owned());
            index += 1;
        }
    }
    let mut out = Vec::new();
    let mut current = String::new();
    for atom in atoms {
        let next = if current.is_empty() {
            atom.clone()
        } else {
            format!("{current}\n{atom}")
        };
        if next.len() <= PART_BUDGET {
            current = next;
        } else {
            if !current.is_empty() {
                out.push(current);
            }
            if atom.len() <= PART_BUDGET {
                current = atom;
            } else {
                out.extend(chars_chunks(&atom, PART_BUDGET));
                current = String::new();
            }
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    if out.is_empty() {
        out.push(String::new());
    }
    out
}

fn body_without_fences(open: &str, inner: &str, terminated: bool) -> String {
    let close = if terminated { "\n```" } else { "" };
    format!("{open}\n{inner}{close}").replace("```", "")
}
fn chars_chunks(text: &str, limit: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    for c in text.chars() {
        if current.len() + c.len_utf8() > limit && !current.is_empty() {
            out.push(current);
            current = String::new();
        }
        current.push(c);
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

pub fn format_thread_name(label: &str, tab_id: &str) -> Result<String, String> {
    let base = label.trim();
    if base.is_empty() {
        return Err(format!("herdr tab {tab_id} has no label"));
    }
    if is_numeric_label(base) {
        return Err(format!(
            "herdr tab {tab_id} still has the numeric label {base}"
        ));
    }
    let suffix = format!(" [{tab_id}]");
    if suffix.chars().count() >= MAX_THREAD_NAME_LENGTH {
        return Err(format!(
            "herdr tab id {tab_id} is too long for a Discord thread"
        ));
    }
    let capacity = MAX_THREAD_NAME_LENGTH - suffix.chars().count();
    Ok(format!(
        "{}{}",
        base.chars().take(capacity).collect::<String>(),
        suffix
    ))
}

#[cfg(test)]
mod tests {
    use super::split_live_message;

    #[test]
    fn inline_triple_backticks_are_preserved() {
        for body in [
            "```inline```",
            "```inline```\nnext",
            "```rust\nlet text = 1;\n```inline```\n```",
            "```rust\nlet text = 1;\n```",
        ] {
            assert_eq!(split_live_message(body), [body]);
        }
    }
}
