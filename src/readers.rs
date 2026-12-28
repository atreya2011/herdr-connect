use std::collections::HashSet;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags};
use serde::de::Error as _;
use serde_json::Value;

use crate::herdr::AgentSession;
use crate::permission::{VENDOR_CLAUDE, VENDOR_CODEX, VENDOR_CURSOR};
use crate::question::Question;

const RECORD_TYPE_KEY: &str = "type";
const CONTENT_PART_TYPE_KEY: &str = "type";
const PAYLOAD_TYPE_KEY: &str = "type";
const CONTENT_KEY: &str = "content";
const TEXT_KEY: &str = "text";
const CONTENT_PART_TEXT_VALUE: &str = "text";
const MESSAGE_KEY: &str = "message";
const PAYLOAD_KEY: &str = "payload";
const ROLE_KEY: &str = "role";
const USER_ROLE_VALUE: &str = "user";
const ASSISTANT_ROLE_VALUE: &str = "assistant";
const ASSISTANT_RECORD_TYPE_VALUE: &str = "assistant";
const EVENT_MSG_RECORD_TYPE_VALUE: &str = "event_msg";
const USER_RECORD_TYPE_VALUE: &str = "user";

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct AgentLog {
    pub message: String,
    pub question: Option<String>,
    pub pending_questions: Vec<Question>,
    pub failure: Option<String>,
}

pub fn read_agent_log(session: &AgentSession, path: &Path) -> Result<AgentLog, String> {
    let failed = |error: &dyn std::fmt::Display| format!("{}: {error}", path.display());
    if session.agent == VENDOR_CURSOR {
        return parse_cursor_path(path).map_err(|error| failed(&error));
    }
    match session.agent.as_str() {
        VENDOR_CLAUDE => last_turn(path, is_qualifying_claude_user_record)
            .map_err(|error| failed(&error))
            .and_then(|turn| parse_claude(&turn).map_err(|error| failed(&error))),
        VENDOR_CODEX => last_turn(path, is_codex_turn_boundary_record)
            .map_err(|error| failed(&error))
            .and_then(|turn| parse_codex(&turn).map_err(|error| failed(&error))),
        agent => Err(failed(&format!("unsupported vendor {agent}"))),
    }
}

const FIRST_TAIL_CHUNK: u64 = 1 << 16;

fn last_turn(path: &Path, is_boundary: fn(&Value) -> bool) -> std::io::Result<Vec<Value>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path)?;
    let mut end = file.seek(SeekFrom::End(0))?;
    let mut chunk = FIRST_TAIL_CHUNK;
    let mut cut_line = Vec::new();
    let mut records = Vec::new();
    while end > 0 {
        let start = end.saturating_sub(chunk);
        file.seek(SeekFrom::Start(start))?;
        let mut bytes = Vec::new();
        (&mut file).take(end - start).read_to_end(&mut bytes)?;
        bytes.append(&mut cut_line);
        let first_line = if start == 0 {
            0
        } else {
            bytes
                .iter()
                .position(|&byte| byte == b'\n')
                .map_or(bytes.len(), |index| index + 1)
        };
        for line in bytes[first_line..].rsplit(|&byte| byte == b'\n') {
            let line = std::str::from_utf8(line).map_err(std::io::Error::other)?;
            let Ok(record) = serde_json::from_str(line) else {
                continue;
            };
            if is_boundary(&record) {
                records.reverse();
                return Ok(records);
            }
            records.push(record);
        }
        bytes.truncate(first_line);
        cut_line = bytes;
        end = start;
        chunk *= 2;
    }
    records.reverse();
    Ok(records)
}

fn read_new_bytes(path: &Path, offset: u64) -> Result<(Vec<u8>, usize), String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).map_err(|error| error.to_string())?;
    file.seek(SeekFrom::Start(offset))
        .map_err(|error| error.to_string())?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    let complete_len = bytes
        .iter()
        .rposition(|&byte| byte == b'\n')
        .map_or(0, |index| index + 1);
    Ok((bytes, complete_len))
}

struct PositionedLine<'a> {
    text: &'a str,
    end_offset: u64,
}

fn positioned_complete_lines(text: &str, start_offset: u64) -> Vec<PositionedLine<'_>> {
    let mut out = Vec::new();
    let mut consumed: u64 = 0;
    for line in text.split_terminator('\n') {
        consumed += line.len() as u64 + 1;
        if !line.trim().is_empty() {
            out.push(PositionedLine {
                text: line,
                end_offset: start_offset + consumed,
            });
        }
    }
    out
}

fn extract_tolerant(
    lines: &[PositionedLine<'_>],
    start_offset: u64,
    mut extract: impl FnMut(&Value) -> Vec<String>,
) -> (Vec<(String, u64)>, u64) {
    let mut texts = Vec::new();
    let mut new_offset = start_offset;
    for (index, line) in lines.iter().enumerate() {
        match serde_json::from_str::<Value>(line.text) {
            Ok(record) => {
                for text in extract(&record) {
                    texts.push((text, line.end_offset));
                }
                new_offset = line.end_offset;
            }
            Err(_) if index + 1 == lines.len() => break,
            Err(_) => new_offset = line.end_offset,
        }
    }
    (texts, new_offset)
}

fn read_new_texts(
    path: &Path,
    offset: u64,
    extract: impl FnMut(&Value) -> Vec<String>,
) -> Result<(Vec<(String, u64)>, u64), String> {
    let (bytes, complete_len) = read_new_bytes(path, offset)?;
    let text = std::str::from_utf8(&bytes[..complete_len]).map_err(|error| error.to_string())?;
    let lines = positioned_complete_lines(text, offset);
    Ok(extract_tolerant(&lines, offset, extract))
}

fn text_parts<'a>(parts: &'a [Value], kind: &'static str) -> impl Iterator<Item = &'a str> {
    parts
        .iter()
        .filter(move |part| part.get(CONTENT_PART_TYPE_KEY).and_then(Value::as_str) == Some(kind))
        .filter_map(|part| part.get(TEXT_KEY).and_then(Value::as_str))
        .filter(|text| !text.is_empty())
}

const LOG_END_WINDOW: u64 = 1 << 16;

pub fn read_log_end(path: &Path) -> Result<u64, String> {
    let len = std::fs::metadata(path)
        .map_err(|error| error.to_string())?
        .len();
    let mut window = LOG_END_WINDOW;
    loop {
        let start = len.saturating_sub(window);
        let (bytes, complete_len) = read_new_bytes(path, start)?;
        let complete = &bytes[..complete_len];
        let skipped = if start == 0 {
            0
        } else {
            complete
                .iter()
                .position(|&byte| byte == b'\n')
                .map_or(complete_len, |index| index + 1)
        };
        let text = std::str::from_utf8(&complete[skipped..]).map_err(|error| error.to_string())?;
        let lines = positioned_complete_lines(text, start + skipped as u64);
        let last_two = &lines[lines.len().saturating_sub(2)..];
        let (_, end) = extract_tolerant(last_two, start, |_| Vec::new());
        if start == 0 || end > start {
            return Ok(end);
        }
        window *= 2;
    }
}

pub fn read_claude_incremental(
    path: &Path,
    offset: u64,
) -> Result<(Vec<(String, u64)>, u64), String> {
    read_new_texts(path, offset, claude_reply_texts)
}

fn claude_reply_texts(record: &Value) -> Vec<String> {
    if record.get(RECORD_TYPE_KEY).and_then(Value::as_str) != Some(ASSISTANT_RECORD_TYPE_VALUE) {
        return Vec::new();
    }
    record
        .get(MESSAGE_KEY)
        .and_then(|message| message.get(CONTENT_KEY))
        .and_then(Value::as_array)
        .map(|parts| {
            text_parts(parts, CONTENT_PART_TEXT_VALUE)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

const CONTINUED_IN_RECORD_TYPE: &str = "continued-in";
const CONTINUED_IN_SESSION_ID_KEY: &str = "continuedInSessionId";
const UUID_KEY: &str = "uuid";

pub fn continued_in_session_id(path: &Path) -> Result<Option<String>, String> {
    let len = std::fs::metadata(path)
        .map_err(|error| error.to_string())?
        .len();
    if len == 0 {
        return Ok(None);
    }
    let mut window = LOG_END_WINDOW;
    loop {
        let start = len.saturating_sub(window);
        let (bytes, complete_len) = read_new_bytes(path, start)?;
        let complete = &bytes[..complete_len];
        let skipped = if start == 0 {
            0
        } else {
            complete
                .iter()
                .position(|&byte| byte == b'\n')
                .map_or(complete_len, |index| index + 1)
        };
        let text = std::str::from_utf8(&complete[skipped..]).map_err(|error| error.to_string())?;
        if let Some(last) = text
            .rsplit('\n')
            .find(|line| !line.trim().is_empty())
            .and_then(|line| serde_json::from_str::<Value>(line).ok())
        {
            return Ok((last.get(RECORD_TYPE_KEY).and_then(Value::as_str)
                == Some(CONTINUED_IN_RECORD_TYPE))
            .then(|| {
                last.get(CONTINUED_IN_SESSION_ID_KEY)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .flatten());
        }
        if start == 0 {
            return Ok(None);
        }
        window *= 2;
    }
}

pub fn follow_claude_continued_log(start: PathBuf) -> Result<(PathBuf, Option<PathBuf>), String> {
    let mut current = start;
    let mut parent = None;
    let mut seen = HashSet::new();
    loop {
        if !seen.insert(current.clone()) {
            return Err("claude session log continuation cycle".to_owned());
        }
        let Some(next_id) = continued_in_session_id(&current)? else {
            return Ok((current, parent));
        };
        let Some(directory) = current.parent() else {
            return Ok((current, parent));
        };
        let next = directory.join(format!("{next_id}.jsonl"));
        if !next.is_file() {
            return Ok((current, parent));
        }
        parent = Some(current);
        current = next;
    }
}

pub fn claude_continuation_parent(
    newest: &Path,
    session_id: &str,
) -> Result<Option<PathBuf>, String> {
    let Some(directory) = newest.parent() else {
        return Ok(None);
    };
    let origin = directory.join(format!("{session_id}.jsonl"));
    if origin.is_file() && origin != *newest {
        let (end, parent) = follow_claude_continued_log(origin)?;
        if end == *newest {
            return Ok(parent);
        }
    }
    let Some(stem) = newest.file_stem().and_then(|name| name.to_str()) else {
        return Ok(None);
    };
    let mut found = None;
    for entry in std::fs::read_dir(directory).map_err(|error| error.to_string())? {
        let path = entry.map_err(|error| error.to_string())?.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("jsonl") || path == *newest {
            continue;
        }
        if continued_in_session_id(&path)?.as_deref() == Some(stem) {
            if found.is_some() {
                return Err("multiple claude continuation parents were found".to_owned());
            }
            found = Some(path);
        }
    }
    Ok(found)
}

fn claude_record_uuids(path: &Path) -> Result<HashSet<String>, String> {
    use std::io::{BufRead, BufReader};
    let file = std::fs::File::open(path).map_err(|error| error.to_string())?;
    let mut uuids = HashSet::new();
    for line in BufReader::new(file).lines() {
        let line = line.map_err(|error| error.to_string())?;
        if line.trim().is_empty() {
            continue;
        }
        if let Some(uuid) = serde_json::from_str::<Value>(&line)
            .ok()
            .and_then(|record| record.get(UUID_KEY)?.as_str().map(str::to_owned))
        {
            uuids.insert(uuid);
        }
    }
    Ok(uuids)
}

pub fn first_claude_offset_absent_from(new_path: &Path, old_path: &Path) -> Result<u64, String> {
    use std::io::BufRead;
    let old_uuids = claude_record_uuids(old_path)?;
    let file = std::fs::File::open(new_path).map_err(|error| error.to_string())?;
    let mut reader = std::io::BufReader::new(file);
    let mut offset = 0;
    let mut buf = Vec::new();
    loop {
        buf.clear();
        let n = reader
            .read_until(b'\n', &mut buf)
            .map_err(|error| error.to_string())?;
        if n == 0 {
            return read_log_end(new_path);
        }
        if !buf.ends_with(b"\n") {
            return read_log_end(new_path);
        }
        let line = std::str::from_utf8(&buf[..n - 1]).map_err(|error| error.to_string())?;
        if !line.trim().is_empty()
            && let Ok(record) = serde_json::from_str::<Value>(line)
            && let Some(uuid) = record.get(UUID_KEY).and_then(Value::as_str)
            && !old_uuids.contains(uuid)
        {
            return Ok(offset);
        }
        offset += n as u64;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeLiveItem {
    Prompt(String),
    Reply(String),
}

type ClaudeLiveRead = (Vec<(ClaudeLiveItem, u64)>, u64, u64);

pub fn read_claude_live_items(
    path: &Path,
    prompt_offset: u64,
    live_offset: u64,
    limit: usize,
) -> Result<ClaudeLiveRead, String> {
    use std::io::{BufRead, Seek, SeekFrom};
    if limit == 0 {
        return Ok((Vec::new(), prompt_offset, live_offset));
    }
    let start = prompt_offset.min(live_offset);
    let mut file = std::fs::File::open(path).map_err(|error| error.to_string())?;
    file.seek(SeekFrom::Start(start))
        .map_err(|error| error.to_string())?;
    let mut reader = std::io::BufReader::new(file);
    let mut pos = start;
    let mut prompt_pos = prompt_offset;
    let mut live_pos = live_offset;
    let mut items = Vec::new();
    let mut submitted = None;
    let mut buf = Vec::new();
    loop {
        if items.len() >= limit {
            break;
        }
        buf.clear();
        let n = reader
            .read_until(b'\n', &mut buf)
            .map_err(|error| error.to_string())?;
        if n == 0 || !buf.ends_with(b"\n") {
            break;
        }
        let end = pos + n as u64;
        let line = std::str::from_utf8(&buf[..n - 1]).map_err(|error| error.to_string())?;
        pos = end;
        if line.trim().is_empty() {
            continue;
        }
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            if end > prompt_pos {
                prompt_pos = end;
            }
            if end > live_pos {
                live_pos = end;
            }
            continue;
        };
        if end > prompt_pos {
            for text in claude_prompt_texts(path, prompt_offset, &record, &mut submitted)? {
                items.push((ClaudeLiveItem::Prompt(text), end));
            }
            prompt_pos = end;
            if items.len() >= limit {
                break;
            }
        }
        if end > live_pos {
            for text in claude_reply_texts(&record) {
                items.push((ClaudeLiveItem::Reply(text), end));
            }
            live_pos = end;
        }
    }
    submitted.transpose()?;
    Ok((items, prompt_pos, live_pos))
}

pub fn read_codex_incremental(
    path: &Path,
    offset: u64,
) -> Result<(Vec<(String, u64)>, u64), String> {
    read_new_texts(path, offset, |record| {
        codex_reply_texts(record).map(str::to_owned).collect()
    })
}

fn codex_reply_texts(record: &Value) -> impl Iterator<Item = &str> {
    record
        .get(PAYLOAD_KEY)
        .filter(|payload| {
            record.get(RECORD_TYPE_KEY).and_then(Value::as_str) == Some("response_item")
                && payload.get(PAYLOAD_TYPE_KEY).and_then(Value::as_str) == Some("message")
                && payload.get(ROLE_KEY).and_then(Value::as_str) == Some(ASSISTANT_ROLE_VALUE)
        })
        .and_then(|payload| payload.get(CONTENT_KEY))
        .and_then(Value::as_array)
        .into_iter()
        .flat_map(|parts| text_parts(parts, "output_text"))
}

const COMPACT_SUMMARY_KEY: &str = "isCompactSummary";

const INJECTED_CLAUDE_TEXT_PREFIXES: &[&str] = &[
    "<command-name>",
    "<command-message>",
    "<bash-input>",
    "<local-command-stdout>",
    "<bash-stdout>",
    "<bash-stderr>",
    "<task-notification>",
    "Another Claude session sent a message:",
    "[Request interrupted",
];

fn is_owner_typed_claude_text(text: &str) -> bool {
    !INJECTED_CLAUDE_TEXT_PREFIXES
        .iter()
        .any(|prefix| text.starts_with(prefix))
}

fn owner_queued_claude_prompt(record: &Value) -> Option<&Value> {
    let attachment = record.get("attachment")?;
    (attachment.get(PAYLOAD_TYPE_KEY).and_then(Value::as_str) == Some("queued_command")
        && attachment.pointer("/origin/kind").and_then(Value::as_str) == Some("human")
        && attachment.get("isMeta") != Some(&Value::Bool(true)))
    .then(|| attachment.get("prompt"))
    .flatten()
}

fn unwrap_claude_pastes(text: &str) -> String {
    let opening = "<pasted_content id=\"";
    let mut remaining = text;
    let mut unwrapped = String::new();
    while let Some(start) = remaining.find(opening) {
        let Some((id, after_opening)) = remaining[start + opening.len()..].split_once("\">\n")
        else {
            break;
        };
        let closing = format!("\n</pasted_content id=\"{id}\">");
        let Some((inner, after_closing)) = after_opening.split_once(&closing) else {
            break;
        };
        unwrapped.push_str(&remaining[..start]);
        unwrapped.push_str(
            &inner
                .replace("<\\pasted_content", "<pasted_content")
                .replace("<\\/pasted_content", "</pasted_content"),
        );
        remaining = after_closing;
    }
    unwrapped.push_str(remaining);
    unwrapped
}

const PROMPT_LOOKBACK: u64 = 1 << 20;

fn owner_claude_user_content(record: &Value) -> Option<&Value> {
    (is_qualifying_claude_user_record(record)
        && record.get(COMPACT_SUMMARY_KEY) != Some(&Value::Bool(true))
        && (record.get("origin").is_none()
            || record.pointer("/origin/kind").and_then(Value::as_str) == Some("human")))
    .then(|| record.get(MESSAGE_KEY)?.get(CONTENT_KEY))
    .flatten()
}

fn owner_claude_prompt(record: &Value) -> Option<&Value> {
    owner_claude_user_content(record).or_else(|| owner_queued_claude_prompt(record))
}

fn submission_key(record: &Value, prompt: &Value) -> Option<(String, String)> {
    Some((
        record.get("parentUuid")?.as_str()?.to_owned(),
        prompt.as_str()?.to_owned(),
    ))
}

fn submissions_before(
    path: &Path,
    offset: u64,
) -> Result<std::collections::HashSet<(String, String)>, String> {
    use std::io::{Read, Seek, SeekFrom};
    let start = offset.saturating_sub(PROMPT_LOOKBACK);
    if start == offset {
        return Ok(std::collections::HashSet::new());
    }
    let mut file = std::fs::File::open(path).map_err(|error| error.to_string())?;
    file.seek(SeekFrom::Start(start))
        .map_err(|error| error.to_string())?;
    let mut bytes = Vec::new();
    file.take(offset - start)
        .read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    let text = String::from_utf8_lossy(&bytes);
    Ok(text
        .split('\n')
        .skip(usize::from(start > 0))
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|record| submission_key(&record, owner_claude_prompt(&record)?))
        .collect())
}

fn claude_prompt_texts(
    path: &Path,
    offset: u64,
    record: &Value,
    submitted: &mut Option<Result<HashSet<(String, String)>, String>>,
) -> Result<Vec<String>, String> {
    let Some(content) = owner_claude_prompt(record) else {
        return Ok(Vec::new());
    };
    if let Some(key) = submission_key(record, content) {
        let seen = match submitted
            .get_or_insert_with(|| submissions_before(path, offset))
            .as_mut()
        {
            Ok(seen) => seen,
            Err(error) => return Err(error.clone()),
        };
        if !seen.insert(key) {
            return Ok(Vec::new());
        }
    }
    let texts: Vec<String> = match content {
        Value::String(text) if !text.is_empty() => vec![text.clone()],
        Value::Array(parts) => text_parts(parts, CONTENT_PART_TEXT_VALUE)
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    };
    Ok(texts
        .into_iter()
        .filter(|text| is_owner_typed_claude_text(text))
        .map(|text| unwrap_claude_pastes(&text))
        .collect())
}

pub fn read_claude_prompts_incremental(
    path: &Path,
    offset: u64,
) -> Result<(Vec<(String, u64)>, u64), String> {
    let mut submitted = None;
    let extracted = read_new_texts(path, offset, |record| {
        claude_prompt_texts(path, offset, record, &mut submitted).unwrap_or_default()
    })?;
    submitted.transpose()?;
    Ok(extracted)
}

const INJECTED_CODEX_TEXT_PREFIXES: &[&str] = &[
    "<environment_context>",
    "# AGENTS.md",
    "<user_instructions>",
    "<subagent_notification>",
    "<turn_aborted>",
];

fn is_owner_typed_codex_text(text: &str) -> bool {
    !INJECTED_CODEX_TEXT_PREFIXES
        .iter()
        .any(|prefix| text.starts_with(prefix))
}

pub fn read_codex_prompts_incremental(
    path: &Path,
    offset: u64,
) -> Result<(Vec<(String, u64)>, u64), String> {
    read_new_texts(path, offset, |record| {
        let Some(payload) = record.get(PAYLOAD_KEY) else {
            return Vec::new();
        };
        if record.get(RECORD_TYPE_KEY).and_then(Value::as_str) != Some("response_item")
            || payload.get(PAYLOAD_TYPE_KEY).and_then(Value::as_str) != Some("message")
            || payload.get(ROLE_KEY).and_then(Value::as_str) != Some(USER_ROLE_VALUE)
        {
            return Vec::new();
        }
        payload
            .get(CONTENT_KEY)
            .and_then(Value::as_array)
            .map(|parts| {
                text_parts(parts, "input_text")
                    .filter(|text| is_owner_typed_codex_text(text))
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default()
    })
}

pub fn read_cursor_incremental(
    path: &Path,
    last_rowid: i64,
) -> Result<(Vec<(String, i64)>, i64), String> {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|error| error.to_string())?;
    let mut statement = connection
        .prepare("SELECT rowid, data FROM blobs WHERE rowid > ?1 ORDER BY rowid")
        .map_err(|error| error.to_string())?;
    let rows: Vec<(i64, Value)> = statement
        .query_map([last_rowid], |row| {
            let rowid: i64 = row.get(0)?;
            let bytes: Vec<u8> = row.get(1)?;
            Ok((
                rowid,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            ))
        })
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let mut new_last_rowid = last_rowid;
    let mut texts = Vec::new();
    for (rowid, record) in rows {
        new_last_rowid = rowid;
        let data = &record;
        if data.get(ROLE_KEY).and_then(Value::as_str) != Some(ASSISTANT_ROLE_VALUE) {
            continue;
        }
        let Some(parts) = data.get(CONTENT_KEY).and_then(Value::as_array) else {
            continue;
        };
        for part in parts {
            if part.get(CONTENT_PART_TYPE_KEY).and_then(Value::as_str)
                == Some(CONTENT_PART_TEXT_VALUE)
                && let Some(part_text) = part.get(TEXT_KEY).and_then(Value::as_str)
                && !part_text.is_empty()
            {
                texts.push((part_text.to_owned(), rowid));
            }
        }
    }
    Ok((texts, new_last_rowid))
}

fn strip_cursor_user_query_wrapper(text: &str) -> &str {
    const OPEN_TAG: &str = "<user_query>";
    const CLOSE_TAG: &str = "</user_query>";
    let Some(after_open) = text
        .find(OPEN_TAG)
        .map(|start| &text[start + OPEN_TAG.len()..])
    else {
        return text;
    };
    after_open
        .find(CLOSE_TAG)
        .map_or(text, |end| after_open[..end].trim())
}

pub fn read_cursor_prompts_incremental(
    path: &Path,
    last_rowid: i64,
) -> Result<(Vec<(String, i64)>, i64), String> {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|error| error.to_string())?;
    let mut statement = connection
        .prepare("SELECT rowid, data FROM blobs WHERE rowid > ?1 ORDER BY rowid")
        .map_err(|error| error.to_string())?;
    let rows: Vec<(i64, Value)> = statement
        .query_map([last_rowid], |row| {
            let rowid: i64 = row.get(0)?;
            let bytes: Vec<u8> = row.get(1)?;
            Ok((
                rowid,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            ))
        })
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let mut new_last_rowid = last_rowid;
    let mut prompts = Vec::new();
    for (rowid, record) in rows {
        new_last_rowid = rowid;
        let data = &record;
        if data.get(ROLE_KEY).and_then(Value::as_str) != Some(USER_ROLE_VALUE) {
            continue;
        }
        let Some(parts) = data.get(CONTENT_KEY).and_then(Value::as_array) else {
            continue;
        };
        for part in parts {
            if part.get(CONTENT_PART_TYPE_KEY).and_then(Value::as_str)
                == Some(CONTENT_PART_TEXT_VALUE)
                && let Some(part_text) = part.get(TEXT_KEY).and_then(Value::as_str)
            {
                let prompt_text = strip_cursor_user_query_wrapper(part_text);
                if !prompt_text.is_empty() {
                    prompts.push((prompt_text.to_owned(), rowid));
                }
            }
        }
    }
    Ok((prompts, new_last_rowid))
}

fn parse_cursor_path(path: &Path) -> Result<AgentLog, String> {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|error| error.to_string())?;
    let mut statement = connection
        .prepare("SELECT data FROM blobs ORDER BY rowid")
        .map_err(|error| error.to_string())?;
    let rows: Vec<Value> = statement
        .query_map([], |row| {
            let bytes: Vec<u8> = row.get(0)?;
            Ok(serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null))
        })
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    parse_cursor_rows(&rows).map_err(|error| error.to_string())
}

fn is_qualifying_claude_user_record(record: &Value) -> bool {
    if record.get(RECORD_TYPE_KEY).and_then(Value::as_str) != Some(USER_RECORD_TYPE_VALUE)
        || record.get("isMeta") == Some(&Value::Bool(true))
    {
        return false;
    }
    let content = record.get(MESSAGE_KEY).and_then(|m| m.get(CONTENT_KEY));
    content.is_some_and(|c| {
        c.is_string()
            || c.as_array().is_some_and(|parts| {
                parts.iter().any(|p| {
                    p.get(CONTENT_PART_TYPE_KEY).and_then(Value::as_str)
                        == Some(CONTENT_PART_TEXT_VALUE)
                })
            })
    })
}

fn parse_claude(tail: &[Value]) -> Result<AgentLog, serde_json::Error> {
    let answered: std::collections::HashSet<&str> = tail
        .iter()
        .flat_map(|record| {
            record
                .get(MESSAGE_KEY)
                .and_then(|message| message.get(CONTENT_KEY))
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .filter_map(|part| {
            (part.get(CONTENT_PART_TYPE_KEY).and_then(Value::as_str) == Some("tool_result"))
                .then(|| part.get("tool_use_id").and_then(Value::as_str))
                .flatten()
        })
        .collect();
    let mut message = None;
    let mut question = None;
    let mut pending_questions = Vec::new();
    let mut failure = None;
    for record in tail {
        if let Some(contents) = record
            .get(MESSAGE_KEY)
            .and_then(|m| m.get(CONTENT_KEY))
            .and_then(Value::as_array)
        {
            for part in contents {
                match part.get(CONTENT_PART_TYPE_KEY).and_then(Value::as_str) {
                    Some(CONTENT_PART_TEXT_VALUE) => {
                        failure = None;
                        message = part
                            .get(TEXT_KEY)
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                    }
                    Some("tool_use")
                        if part.get("name").and_then(Value::as_str) == Some("AskUserQuestion") =>
                    {
                        failure = None;
                        if !part
                            .get("id")
                            .and_then(Value::as_str)
                            .is_some_and(|id| answered.contains(id))
                        {
                            question = format_question(part.get("input"));
                            pending_questions = part
                                .get("input")
                                .and_then(|input| input.get("questions"))
                                .and_then(|questions| {
                                    serde_json::from_value(questions.clone()).ok()
                                })
                                .unwrap_or_default();
                        }
                    }
                    Some("tool_result") => {
                        failure = part
                            .get("is_error")
                            .and_then(Value::as_bool)
                            .filter(|is_error| *is_error)
                            .and_then(|_| part.get(CONTENT_KEY))
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                    }
                    Some("tool_use") => failure = None,
                    _ => {}
                }
            }
        }
    }
    let message = message
        .filter(|text| !text.is_empty())
        .or_else(|| question.clone())
        .ok_or_else(|| serde_json::Error::custom("empty assistant message"))?;
    Ok(AgentLog {
        message,
        question,
        pending_questions,
        failure,
    })
}
fn is_codex_turn_boundary_record(record: &Value) -> bool {
    record.get(RECORD_TYPE_KEY).and_then(Value::as_str) == Some("turn_context")
        || (record.get(RECORD_TYPE_KEY).and_then(Value::as_str)
            == Some(EVENT_MSG_RECORD_TYPE_VALUE)
            && record
                .get(PAYLOAD_KEY)
                .and_then(|p| p.get(PAYLOAD_TYPE_KEY))
                .and_then(Value::as_str)
                == Some("task_started"))
}

fn parse_codex(tail: &[Value]) -> Result<AgentLog, serde_json::Error> {
    let message = tail
        .iter()
        .rev()
        .find_map(|record| {
            if record.get(RECORD_TYPE_KEY).and_then(Value::as_str)
                != Some(EVENT_MSG_RECORD_TYPE_VALUE)
            {
                return None;
            }
            let payload = record.get(PAYLOAD_KEY)?;
            match payload.get(PAYLOAD_TYPE_KEY).and_then(Value::as_str) {
                Some("agent_message" | "error") => payload.get(MESSAGE_KEY),
                Some("task_complete") => payload.get("last_agent_message"),
                _ => None,
            }
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_owned)
        })
        .or_else(|| {
            tail.iter().rev().find_map(|record| {
                let text = codex_reply_texts(record).collect::<String>();
                (!text.is_empty()).then_some(text)
            })
        })
        .ok_or_else(|| serde_json::Error::custom("empty assistant message"))?;
    let failure = tail.iter().rev().find_map(|r| {
        let payload = r.get(PAYLOAD_KEY)?;
        (payload.get(PAYLOAD_TYPE_KEY).and_then(Value::as_str) == Some("turn_aborted"))
            .then(|| payload.get("reason").and_then(Value::as_str))?
            .map(str::to_owned)
    });
    Ok(AgentLog {
        message,
        question: None,
        pending_questions: Vec::new(),
        failure,
    })
}

fn parse_cursor_rows(rows: &[Value]) -> Result<AgentLog, serde_json::Error> {
    let start = rows
        .iter()
        .rposition(|row| {
            row.get("role").and_then(Value::as_str) == Some(USER_ROLE_VALUE)
                && row.get(CONTENT_KEY).is_some_and(Value::is_array)
        })
        .map_or(0, |i| i + 1);
    let tail = &rows[start..];
    let message = tail
        .iter()
        .rev()
        .find_map(|row| {
            row.get(CONTENT_KEY)
                .and_then(Value::as_array)
                .and_then(|parts| {
                    parts
                        .iter()
                        .rev()
                        .find_map(|part| part.get(TEXT_KEY).and_then(Value::as_str))
                })
        })
        .ok_or_else(|| serde_json::Error::custom("empty assistant message"))?;
    Ok(AgentLog {
        message: message.into(),
        question: None,
        pending_questions: Vec::new(),
        failure: None,
    })
}

#[must_use]
pub fn format_detection_question(text: &str) -> Option<String> {
    let lines: Vec<&str> = text.lines().collect();
    let rule_lines: Vec<usize> = lines
        .iter()
        .enumerate()
        .filter_map(|(index, line)| {
            let trimmed = line.trim();
            (!trimmed.is_empty() && trimmed.chars().all(|ch| ch == '─')).then_some(index)
        })
        .collect();
    let block: Vec<String> = match rule_lines.as_slice() {
        [] => return None,
        [only] => lines
            .get(only + 1..)?
            .iter()
            .map(|line| normalize_dialog_line(line))
            .collect(),
        [.., header_rule, last_rule] => lines
            .get(header_rule + 2..*last_rule)?
            .iter()
            .map(|line| normalize_dialog_line(line))
            .collect(),
    };
    let start = block.iter().position(|line| !line.trim().is_empty())?;
    let end = block.iter().rposition(|line| !line.trim().is_empty())? + 1;
    Some(block[start..end].join("\n"))
}

fn normalize_dialog_line(line: &str) -> String {
    if let Some(stripped) = line.strip_prefix("❯ ") {
        return stripped.to_owned();
    }
    let trimmed = line.trim_start();
    let leading_spaces = line.len() - trimmed.len();
    if leading_spaces == 2 && starts_with_option_number(trimmed) {
        trimmed.to_owned()
    } else {
        line.to_owned()
    }
}

fn starts_with_option_number(text: &str) -> bool {
    let digits_end = text.find(|ch: char| !ch.is_ascii_digit()).unwrap_or(0);
    digits_end > 0 && text[digits_end..].starts_with('.')
}

fn format_question(input: Option<&Value>) -> Option<String> {
    let rendered: Vec<String> = input?
        .get("questions")?
        .as_array()?
        .iter()
        .filter_map(|item| {
            let question = item.get("question").and_then(Value::as_str)?;
            let mut lines = vec![question.to_owned()];
            if let Some(options) = item.get("options").and_then(Value::as_array) {
                for (i, option) in options.iter().enumerate() {
                    let label = option.get("label").and_then(Value::as_str)?;
                    lines.push(format!("{}. {label}", i + 1));
                }
            }
            Some(lines)
        })
        .flatten()
        .collect();
    (!rendered.is_empty()).then(|| rendered.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::{
        AgentLog, continued_in_session_id, first_claude_offset_absent_from, read_agent_log,
        read_claude_incremental, read_claude_prompts_incremental, read_log_end,
    };
    use crate::herdr::AgentSession;
    use crate::question::{Question, QuestionOption};

    const PENDING_QUESTION_LOG: &str = concat!(
        r#"{"type":"user","message":{"role":"user","content":[{"type":"text","text":"ask"}]}}"#,
        "\n",
        r#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use","name":"AskUserQuestion","id":"t1","input":{"questions":[{"question":"Which toppings?","header":"Toppings","options":[{"label":"Cheese","description":"Add cheese"},{"label":"Olives","description":"Add olives"}],"multiSelect":true}]}}]}}"#,
        "\n",
    );

    fn read_log(agent: &str, name: &str, text: &str) -> AgentLog {
        let path = std::env::temp_dir().join(format!(
            "herdr-connect-{agent}-{name}-{}.jsonl",
            std::process::id()
        ));
        std::fs::write(&path, text).expect("write log");
        let session = AgentSession {
            agent: agent.to_owned(),
            value: "session".to_owned(),
        };
        let result = read_agent_log(&session, &path);
        std::fs::remove_file(&path).expect("remove log");
        result.expect("read log")
    }

    #[test]
    fn format_detection_question_reads_one_rule_and_two_rule_dialogs() {
        let rule = "─".repeat(40);
        let two_rule = format!(
            "❯ ask me a color\n{rule}\n ☐ Color\n\n│ Which color?\n\n❯ 1. Red\n     Pick Red\n  2. Blue\n     Pick Blue\n  3. Type something.\n{rule}\n  4. Chat about this\n"
        );
        let one_rule = format!(
            "❯ Use the AskUserQuestion tool\n\n{rule}\n  Ask · Color\n\n  Which color do you choose?\n  ❯ 1. Red\n       Choose red\n    2. Blue\n       Choose blue\n    3. Type something else\n\n  ↑/↓ to navigate · enter to select · esc to cancel\n"
        );
        let two = super::format_detection_question(&two_rule).expect("two-rule dialog");
        let one = super::format_detection_question(&one_rule).expect("one-rule dialog");
        assert!(two.contains("Which color?"), "{two}");
        assert!(two.contains("Type something"), "{two}");
        assert!(one.contains("Which color do you choose?"), "{one}");
        assert!(one.contains("Type something"), "{one}");
    }

    #[test]
    fn continued_claude_log_starts_at_the_first_record_absent_from_the_old_log() {
        let directory = std::env::temp_dir().join(format!(
            "herdr-connect-continued-offset-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).expect("create continued log dir");
        let old = directory.join("old.jsonl");
        let new = directory.join("new.jsonl");
        std::fs::write(
            &old,
            concat!(
                r#"{"type":"user","uuid":"copy-1","message":{"role":"user","content":[{"type":"text","text":"copied prompt"}]}}"#,
                "\n",
                r#"{"type":"continued-in","continuedInSessionId":"new"}"#,
                "\n",
            ),
        )
        .expect("write old log");
        let copied = concat!(
            r#"{"type":"user","uuid":"copy-1","message":{"role":"user","content":[{"type":"text","text":"copied prompt"}]}}"#,
            "\n",
        );
        let unique = concat!(
            r#"{"type":"user","uuid":"new-1","message":{"role":"user","content":[{"type":"text","text":"missed prompt"}]}}"#,
            "\n",
            r#"{"type":"assistant","uuid":"new-2","message":{"role":"assistant","content":[{"type":"text","text":"missed reply"}]}}"#,
            "\n",
        );
        std::fs::write(&new, format!("{copied}{unique}")).expect("write new log");
        assert_eq!(
            continued_in_session_id(&old).expect("read continued-in"),
            Some("new".to_owned())
        );
        let start = first_claude_offset_absent_from(&new, &old).expect("unique start");
        assert_eq!(start, copied.len() as u64);
        let (one, _, _) = super::read_claude_live_items(&new, start, start, 1).expect("one item");
        assert_eq!(one.len(), 1, "catch-up must yield after one live item");
        let (prompts, _) = read_claude_prompts_incremental(&new, start).expect("prompts");
        let (replies, _) = read_claude_incremental(&new, start).expect("replies");
        assert_eq!(
            prompts
                .into_iter()
                .map(|(text, _)| text)
                .collect::<Vec<_>>(),
            ["missed prompt"]
        );
        assert_eq!(
            replies
                .into_iter()
                .map(|(text, _)| text)
                .collect::<Vec<_>>(),
            ["missed reply"]
        );
        std::fs::remove_dir_all(&directory).expect("remove continued log dir");
    }

    #[test]
    fn a_last_turn_of_several_hundred_kilobytes_is_read_from_its_first_record() {
        let output = "ログ".repeat(20_000);
        let claude_result = serde_json::json!({"type": "user", "message": {"role": "user",
            "content": [{"type": "tool_result", "tool_use_id": "t2", "content": output}]}});
        let failed_turn = serde_json::json!({"type": "user", "message": {"role": "user",
            "content": [{"type": "tool_result", "tool_use_id": "t0", "is_error": true, "content": "exit 1"}]}});
        let claude_turn = vec![claude_result.to_string(); 4].join("\n");
        let claude = read_log(
            "claude",
            "long-turn",
            &format!("{failed_turn}\n{PENDING_QUESTION_LOG}{claude_turn}"),
        );
        assert_eq!(claude.message, "Which toppings?\n1. Cheese\n2. Olives");
        assert_eq!(claude.pending_questions.len(), 1);
        assert_eq!(claude.failure, None);

        let codex_output = serde_json::json!({"type": "response_item",
            "payload": {"type": "function_call_output", "call_id": "c1", "output": output}});
        let codex_turn = vec![codex_output.to_string(); 4].join("\n");
        let codex_start = concat!(
            r#"{"type":"event_msg","payload":{"type":"turn_aborted","reason":"interrupted"}}"#,
            "\n",
            r#"{"type":"event_msg","payload":{"type":"task_started"}}"#,
            "\n",
            r#"{"type":"event_msg","payload":{"type":"agent_message","message":"調査します"}}"#,
        );
        let codex = read_log(
            "codex",
            "long-turn",
            &format!("{codex_start}\n{codex_turn}"),
        );
        assert_eq!(codex.message, "調査します");
        assert_eq!(codex.failure, None);
    }

    #[test]
    fn capture_omits_old_claude_errors_and_keeps_codex_assistant_text() {
        let claude = concat!(
            r#"{"type":"user","message":{"content":"request"}}"#,
            "\n",
            r#"{"type":"user","message":{"content":[{"type":"tool_result","is_error":true,"content":"old error"}]}}"#,
            "\n",
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"continued"}]}}"#,
        );
        assert_eq!(read_log("claude", "continued", claude).failure, None);

        let assistant = r#"{"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}}"#;
        for (name, record, expected) in [
            (
                "developer",
                r#"{"type":"response_item","payload":{"type":"message","role":"developer","content":[{"type":"input_text","text":"instructions"}]}}"#,
                "answer",
            ),
            (
                "completion",
                r#"{"type":"event_msg","payload":{"type":"task_complete","last_agent_message":""}}"#,
                "answer",
            ),
            (
                "error",
                r#"{"type":"event_msg","payload":{"type":"error","message":"Request failed"}}"#,
                "Request failed",
            ),
        ] {
            assert_eq!(
                read_log("codex", name, &format!("{assistant}\n{record}")).message,
                expected
            );
        }
    }

    #[test]
    fn claude_prompt_origins_keep_human_and_legacy_records_and_skip_plugin_records() {
        let cases = [
            (
                "human",
                r#"{"type":"user","origin":{"kind":"human"},"promptSource":"typed","turnOrigin":"human","message":{"role":"user","content":"You are the verifier"}}"#,
                Some("You are the verifier"),
            ),
            (
                "plugin",
                r#"{"type":"user","origin":{"kind":"plugin","name":"reply-size-check"},"promptSource":"system","turnOrigin":"system","message":{"role":"user","content":"The reply-size-check plugin sent a message:\nReply check:"}}"#,
                None,
            ),
            (
                "legacy",
                r#"{"type":"user","message":{"role":"user","content":"You are the verifier"}}"#,
                Some("You are the verifier"),
            ),
            (
                "peer notification without origin",
                r#"{"type":"user","message":{"role":"user","content":"Another Claude session sent a message:\nPeer says hello"}}"#,
                None,
            ),
        ];
        for (name, record, expected) in cases {
            let path = std::env::temp_dir().join(format!(
                "herdr-connect-claude-prompt-origin-{}-{name}.jsonl",
                std::process::id()
            ));
            let mut record: serde_json::Value = serde_json::from_str(record).unwrap();
            let session = path.file_stem().and_then(|stem| stem.to_str()).unwrap();
            record["sessionId"] = serde_json::json!(session);
            let text = format!("{record}\n");
            let mut file = std::fs::File::create_new(&path).expect("create log");
            std::io::Write::write_all(&mut file, text.as_bytes()).expect("write log");
            drop(file);
            let result = read_claude_prompts_incremental(&path, 0);
            std::fs::remove_file(&path).expect("remove log");
            let (prompts, checkpoint) = result.expect("read prompts");
            let expected_prompts: Vec<_> = expected
                .into_iter()
                .map(|prompt| (prompt.to_owned(), text.len() as u64))
                .collect();
            assert_eq!(prompts, expected_prompts, "{name}");
            assert_eq!(checkpoint, text.len() as u64, "{name}");
        }
    }

    #[test]
    fn claude_prompt_logged_twice_from_the_same_parent_is_read_once_across_reads() {
        let prompt = "why are you checking nonsense and not fixing the problem";
        let parent = "3aef66c7-b6a2-4278-8581-2d4f97c0ef9c";
        let queued = serde_json::json!({
            "parentUuid": parent,
            "type": "attachment",
            "attachment": {"type": "queued_command", "prompt": prompt, "commandMode": "prompt",
                "origin": {"kind": "human"}, "humanTurn": true},
        });
        let typed = serde_json::json!({
            "parentUuid": parent,
            "type": "user", "promptSource": "typed", "origin": {"kind": "human"},
            "message": {"role": "user", "content": prompt},
        });
        let reply = serde_json::json!({
            "parentUuid": parent,
            "type": "assistant",
            "message": {"role": "assistant", "content": [{"type": "text", "text": "Fixing it."}]},
        });
        let next = serde_json::json!({
            "parentUuid": "b1f0c1de-5d0e-4c39-9f43-0c6a2f7d9e11",
            "type": "user", "promptSource": "typed", "origin": {"kind": "human"},
            "message": {"role": "user", "content": prompt},
        });
        for (name, first) in [("queued then typed", &queued), ("typed then typed", &typed)] {
            let path = std::env::temp_dir().join(format!(
                "herdr-connect-claude-logged-twice-{}.jsonl",
                std::process::id()
            ));
            let first = format!("{first}\n");
            let text = format!("{first}{typed}\n");
            std::fs::write(&path, &text).expect("write log");
            let whole = read_claude_prompts_incremental(&path, 0);
            let second_read = read_claude_prompts_incremental(&path, first.len() as u64);
            let grown = format!("{text}{reply}\n{typed}\n{next}\n");
            std::fs::write(&path, &grown).expect("grow log");
            let third_read = read_claude_prompts_incremental(&path, text.len() as u64);
            std::fs::remove_file(&path).expect("remove log");
            let (prompts, _) = whole.expect("read whole log");
            assert_eq!(
                prompts,
                vec![(prompt.to_owned(), first.len() as u64)],
                "{name}"
            );
            let (prompts, checkpoint) = second_read.expect("read after the first record");
            assert_eq!(prompts, Vec::new(), "{name}");
            assert_eq!(checkpoint, text.len() as u64, "{name}");
            let (prompts, checkpoint) = third_read.expect("read after the second record");
            assert_eq!(
                prompts,
                vec![(prompt.to_owned(), grown.len() as u64)],
                "{name}"
            );
            assert_eq!(checkpoint, grown.len() as u64, "{name}");
        }
    }

    #[test]
    fn claude_pasted_prompts_restore_owner_text_for_typed_and_queued_records() {
        let pasted = "\n\n<pasted_content id=\"7723\">\nThen why do I keep getting this echoed back in Slack?\n\n\n<\\pasted_content id=\"2d3a\">\nMessage \n<\\/pasted_content id=\"2d3a\">\n</pasted_content id=\"7723\">\n";
        let owner = "Then why do I keep getting this echoed back in Slack?\n\n\n<pasted_content id=\"2d3a\">\nMessage \n</pasted_content id=\"2d3a\">";
        let cases = [
            (
                "typed",
                serde_json::json!({
                    "type": "user",
                    "origin": {"kind": "human"},
                    "promptSource": "typed",
                    "message": {"role": "user", "content": pasted},
                }),
            ),
            (
                "queued",
                serde_json::json!({
                    "type": "attachment",
                    "attachment": {
                        "type": "queued_command",
                        "origin": {"kind": "human"},
                        "prompt": pasted,
                    },
                }),
            ),
        ];
        for (name, record) in cases {
            let path = std::env::temp_dir().join(format!(
                "herdr-connect-claude-pasted-prompt-{}-{name}.jsonl",
                std::process::id()
            ));
            let text = format!("{record}\n");
            let mut file = std::fs::File::create_new(&path).expect("create log");
            std::io::Write::write_all(&mut file, text.as_bytes()).expect("write log");
            drop(file);
            let result = read_claude_prompts_incremental(&path, 0);
            std::fs::remove_file(&path).expect("remove log");
            let (prompts, checkpoint) = result.expect("read prompts");
            assert_eq!(
                prompts,
                vec![(format!("\n\n{owner}\n"), text.len() as u64)],
                "{name}"
            );
            assert_eq!(checkpoint, text.len() as u64, "{name}");
        }
    }

    #[test]
    fn a_pending_ask_user_question_yields_its_structured_questions() {
        let log = read_log("claude", "pending-question", PENDING_QUESTION_LOG);
        assert_eq!(
            log.pending_questions,
            vec![Question {
                question: "Which toppings?".to_owned(),
                header: "Toppings".to_owned(),
                options: vec![
                    QuestionOption {
                        label: "Cheese".to_owned(),
                        description: "Add cheese".to_owned(),
                    },
                    QuestionOption {
                        label: "Olives".to_owned(),
                        description: "Add olives".to_owned(),
                    },
                ],
                multi_select: true,
            }]
        );
    }

    #[test]
    fn an_answered_ask_user_question_yields_no_structured_questions() {
        let answered = format!(
            "{PENDING_QUESTION_LOG}{}\n",
            r#"{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}}"#
        );
        let log = read_log(
            "claude",
            "answered-question",
            &format!(
                "{answered}{}\n",
                r#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"done"}]}}"#
            ),
        );
        assert_eq!(log.pending_questions, Vec::new());
    }

    #[test]
    fn log_end_is_the_last_complete_record_before_a_cut_line_or_blank_lines() {
        let prompt = format!(
            "{}\n",
            serde_json::json!({
                "type": "user",
                "message": {"role": "user", "content": "run the checks"},
            })
        );
        let output = serde_json::json!({
            "type": "user",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": "ok ".repeat(100_000)},
            ]},
        })
        .to_string();
        let cut = &output[..output.len() - 100];
        let whole = format!("{prompt}{output}\n");
        let cases = [
            ("whole", whole.clone(), whole.len()),
            ("cut", format!("{prompt}{cut}"), prompt.len()),
            ("cut-newline", format!("{prompt}{cut}\n"), prompt.len()),
            ("blank-lines", format!("{whole}\n\n"), whole.len()),
        ];
        for (name, text, expected) in cases {
            let path = std::env::temp_dir().join(format!(
                "herdr-connect-log-end-{}-{name}.jsonl",
                std::process::id()
            ));
            std::fs::write(&path, &text).expect("write log");
            let end = read_log_end(&path);
            std::fs::remove_file(&path).expect("remove log");
            assert_eq!(end, Ok(expected as u64), "{name}");
        }
    }
}
