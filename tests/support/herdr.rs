use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use herdr_connect_rs::{Layout, layout};
use serde_json::{Value, json};

pub struct Fixture {
    pub space_id: String,
    pub tab_id: String,
    pub terminals: Vec<String>,
    pub dir: PathBuf,
}

pub fn herdr_app(command: &str, params: &Value) -> Result<Value, String> {
    if std::env::var_os("HERDR_APP_HOME").is_none() {
        return Err(
            "HERDR_APP_HOME is unset: point it at the home of a running herdr-app window".into(),
        );
    }
    herdr_connect_rs::herdr_app(command, params)
}

fn created_id(created: &Value, key: &str) -> Result<String, String> {
    created
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("herdr-app returned no {key}: {created}"))
}

pub async fn wait_for_layout(
    what: &str,
    reached: impl Fn(&Layout) -> bool,
) -> Result<Layout, String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let layout = tokio::task::spawn_blocking(layout)
            .await
            .map_err(|error| error.to_string())??;
        if reached(&layout) {
            return Ok(layout);
        }
        if Instant::now() > deadline {
            return Err(format!("the hc layout never showed {what}"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn tab_listed(tab_id: &str) -> Result<(), String> {
    wait_for_layout(&format!("tab {tab_id}"), |layout| {
        layout.tabs.iter().any(|tab| tab.tab_id == tab_id)
    })
    .await
    .map(drop)
}

pub async fn create_fixture(label: &str, tab_label: &str) -> Result<Fixture, String> {
    let dir = PathBuf::from(std::env::var("HOME").map_err(|e| e.to_string())?)
        .join(".cache/herdr-connect-testrun")
        .join(label);
    std::fs::create_dir_all(&dir).map_err(|error| error.to_string())?;
    let created = herdr_app(
        "space.new",
        &json!({"name": label, "folder": dir, "tab": tab_label, "focus": false}),
    )?;
    let fixture = Fixture {
        space_id: created_id(&created, "space")?,
        tab_id: created_id(&created, "tab")?,
        terminals: vec![created_id(&created, "terminal")?],
        dir,
    };
    match tab_listed(&fixture.tab_id).await {
        Ok(()) => Ok(fixture),
        Err(error) => match remove_fixture(&fixture).await {
            Ok(()) => Err(error),
            Err(removed) => Err(format!("{error}; {removed}")),
        },
    }
}

pub async fn add_tab(fixture: &mut Fixture, tab_label: &str) -> Result<String, String> {
    let created = herdr_app(
        "tab.new",
        &json!({
            "space": fixture.space_id,
            "name": tab_label,
            "folder": fixture.dir,
            "focus": false,
        }),
    )?;
    let tab_id = created_id(&created, "tab")?;
    fixture.terminals.push(created_id(&created, "terminal")?);
    tab_listed(&tab_id).await?;
    Ok(tab_id)
}

fn hc_terminals() -> Result<Vec<Value>, String> {
    let output = Command::new("hc")
        .args(["ls", "--json", "--all"])
        .output()
        .map_err(|error| format!("hc ls: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "hc ls failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    serde_json::from_slice::<Value>(&output.stdout)
        .map_err(|error| error.to_string())?
        .get("terminals")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| "hc ls returned no terminals".to_owned())
}

async fn remove_terminal(terminal: &str) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let state = hc_terminals()?
            .into_iter()
            .find(|listed| listed.get("address").and_then(Value::as_str) == Some(terminal))
            .map(|listed| {
                listed
                    .get("state")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            });
        match state {
            None => return Ok(()),
            Some(_) if Instant::now() > deadline => {
                return Err(format!("hc terminal {terminal} did not finish"));
            }
            Some(Some(state)) if state == "finished" => {
                let output = Command::new("hc")
                    .args(["rm", terminal])
                    .output()
                    .map_err(|error| format!("hc rm {terminal}: {error}"))?;
                if !output.status.success() {
                    return Err(format!(
                        "hc rm {terminal} failed: {}",
                        String::from_utf8_lossy(&output.stderr)
                    ));
                }
            }
            Some(_) => {}
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

pub async fn remove_fixture(fixture: &Fixture) -> Result<(), String> {
    let spaces = tokio::task::spawn_blocking(layout)
        .await
        .map_err(|error| error.to_string())??
        .spaces;
    let closed = match spaces
        .iter()
        .find(|space| space.space_id == fixture.space_id.as_str())
    {
        None => Ok(()),
        Some(space) if space.label.starts_with("testrun-") => herdr_app(
            "space.close",
            &json!({"id": fixture.space_id, "confirmed": true}),
        )
        .map(drop),
        Some(_) => return Err("refused to close a non-testrun space".to_owned()),
    };
    let mut removed = Ok(());
    for terminal in &fixture.terminals {
        removed = removed.and(remove_terminal(terminal).await);
    }
    let dir = std::fs::remove_dir_all(&fixture.dir).map_err(|error| error.to_string());
    closed.and(removed).and(dir)?;
    let space_left = wait_for_layout(&format!("space {} closed", fixture.space_id), |layout| {
        layout
            .spaces
            .iter()
            .all(|space| space.space_id != fixture.space_id.as_str())
    })
    .await
    .is_err();
    let terminals_left = hc_terminals()?
        .iter()
        .filter_map(|listed| listed.get("address").and_then(Value::as_str))
        .any(|address| fixture.terminals.iter().any(|terminal| terminal == address));
    assert!(
        !space_left && !terminals_left,
        "named zero-leftover check: fixture space and hc terminals"
    );
    Ok(())
}

pub fn nonce() -> Result<String, String> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| error.to_string())?
        .subsec_nanos()
        .to_string())
}
