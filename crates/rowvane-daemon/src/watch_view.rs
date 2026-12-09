use crate::bag_prefix::{self, PreviewRow};
use crate::client_submit::{Client, open_private_directory, read_session, same_live_session};
use crate::live_workspace::{self, StatusFence, WaitFor};
use crate::view_cli::{Selector, check_expected_generation};
use http_body_util::BodyExt;
use rowvane_core::{
    Column, Error, Result, canonical,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, Write},
    path::Path,
    time::Duration,
};

const RETRY_DELAY: Duration = Duration::from_millis(250);
const EVENT_TIMEOUT: Duration = Duration::from_secs(40);
const MAX_EVENT_BYTES: usize = 4 * 1024;

#[derive(Deserialize)]
struct Status {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
    capabilities: Vec<String>,
}

#[derive(Deserialize, Serialize)]
struct Frame {
    instance_id: Id,
    run_id: Id,
    view_id: Id,
    published_commit: DecimalU64,
    generation: DecimalU64,
    total_rows: DecimalU64,
    total_multiplicity: String,
    columns: Vec<Column>,
    rows: Vec<PreviewRow>,
    #[serde(skip_serializing)]
    event_cursor: Cursor,
}

#[derive(Deserialize)]
struct Cursor {
    run_id: Id,
    sequence: DecimalU64,
}

#[derive(Deserialize)]
struct Event {
    instance_id: Id,
    run_id: Id,
    event_sequence: DecimalU64,
    commit_id: DecimalU64,
}

pub(crate) struct WatchOptions {
    pub(crate) preview: usize,
    pub(crate) limit: Option<u64>,
    pub(crate) consent: bool,
    pub(crate) expected_instance: Option<Id>,
    pub(crate) expected_generation: Option<DecimalU64>,
    pub(crate) after_commit: Option<DecimalU64>,
    pub(crate) wait_readable: Option<Duration>,
    pub(crate) minimum_commit: Option<DecimalU64>,
}

pub(crate) async fn watch(
    runtime_path: &Path,
    selector: &Selector,
    options: WatchOptions,
) -> Result<()> {
    tokio::select! {
        result = follow(runtime_path, selector, options) => result,
        () = wait_for_stdout_close() => Ok(()),
    }
}

async fn wait_for_stdout_close() {
    let mut output = libc::pollfd {
        fd: libc::STDOUT_FILENO,
        events: libc::POLLOUT,
        revents: 0,
    };
    loop {
        // SAFETY: output is valid writable storage for one descriptor. The poll never blocks.
        let ready = unsafe { libc::poll(&mut output, 1, 0) };
        if ready > 0 && output.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0 {
            return;
        }
        tokio::time::sleep(RETRY_DELAY).await;
    }
}

async fn follow(runtime_path: &Path, selector: &Selector, options: WatchOptions) -> Result<()> {
    let WatchOptions {
        preview,
        limit,
        consent,
        expected_instance,
        expected_generation,
        after_commit,
        wait_readable,
        minimum_commit,
    } = options;
    let runtime = open_private_directory(runtime_path)?;
    let fence = StatusFence {
        instance: expected_instance.clone(),
        minimum_commit: if wait_readable.is_some() {
            minimum_commit.max(after_commit)
        } else {
            minimum_commit
        },
    };
    let mut startup = if let Some(wait) = wait_readable {
        Some(
            live_workspace::wait_for_session(runtime_path, &runtime, wait, WaitFor::Read, &fence)
                .await?,
        )
    } else {
        None
    };
    let mut instance = None;
    let mut previous = None;
    let mut written = 0;
    let mut selection = None;
    loop {
        let connected = if let Some((client, status)) = startup.take() {
            Ok((
                client,
                Status {
                    api_major: status.api_major,
                    instance_id: status.instance_id,
                    published_commit: status.published_commit,
                    capabilities: status.capabilities,
                },
            ))
        } else {
            async {
                let client = Client::new(read_session(&runtime)?)?;
                let status: Status = client.checked_get("/api/v1/status").await?;
                Ok((client, status))
            }
            .await
        };
        let (client, status) = match connected {
            Ok(pair) => pair,
            Err(error) if instance.is_some() && retryable(&error) => {
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
            Err(error) => return Err(error),
        };
        if expected_instance
            .as_ref()
            .is_some_and(|id| id != &status.instance_id)
            || instance
                .as_ref()
                .is_some_and(|id| id != &status.instance_id)
        {
            return Err(Error::new(
                "WATCH_INSTANCE_CHANGED",
                "the session belongs to a different workspace",
            ));
        }
        fence.check(&status.instance_id, status.published_commit)?;
        if status.api_major != 1
            || !status
                .capabilities
                .iter()
                .any(|capability| capability == "view_summary")
        {
            return Err(Error::new(
                "WATCH_UNSUPPORTED",
                "the daemon does not provide view summaries",
            ));
        }
        if preview > 0
            && !consent
            && status
                .capabilities
                .iter()
                .any(|capability| capability == "encrypted_storage")
        {
            return Err(Error::new(
                "PLAINTEXT_EXPORT_CONFIRMATION",
                "the preview prints unencrypted rows; use --confirm-plaintext yes to proceed",
            ));
        }
        instance.get_or_insert_with(|| status.instance_id.clone());
        let view = match &selection {
            Some(view) => view,
            None => match selector
                .resolve(
                    &client,
                    &status.instance_id,
                    status.published_commit,
                    expected_generation,
                )
                .await
            {
                Ok(view) => selection.insert(view),
                Err(error) if retryable(&error) => {
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
                Err(error) => return Err(error),
            },
        };
        let route = format!("/api/v1/views/{}/summary/{preview}", view.id.as_str());
        let received = client.checked_get_large::<Frame>(&route).await;
        let frame = match received {
            Ok(frame) => frame,
            Err(error) if retryable(&error) => {
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
            Err(error) => return Err(error),
        };
        frame.check(&status, &client.run_id, &view.id, preview)?;
        if wait_readable.is_some()
            && previous.is_none()
            && !same_live_session(runtime_path, &runtime, &client)?
        {
            return Err(Error::new(
                "WORKSPACE_CHANGED",
                "the live session changed before the first watched result",
            ));
        }
        check_expected_generation(expected_generation, frame.generation)?;
        let position = (frame.published_commit, frame.generation);
        if after_commit.is_some_and(|checkpoint| position.0 < checkpoint) {
            return Err(Error::new(
                "WATCH_CHECKPOINT_AHEAD",
                "the selected view has not reached the supplied commit checkpoint",
            ));
        }
        if !view.includes(position.0, position.1)
            || previous.is_some_and(|(commit, generation)| {
                position.0 < commit
                    || position.1 < generation
                    || (position.0 == commit && position.1 != generation)
            })
        {
            return Err(Error::new(
                "WATCH_CUT_REGRESSION",
                "the published view moved behind its last reported cut",
            ));
        }
        if previous != Some(position) && after_commit != Some(position.0) {
            if !write_frame(&frame)? {
                return Ok(());
            }
            written += 1;
            if limit == Some(written) {
                return Ok(());
            }
        }
        previous = Some(position);
        match tokio::time::timeout(EVENT_TIMEOUT, wait_for_change(&client, &frame)).await {
            Ok(Ok(true)) => continue,
            Ok(Err(error)) if !retryable(&error) => return Err(error),
            _ => tokio::time::sleep(RETRY_DELAY).await,
        }
    }
}

impl Frame {
    fn check(&self, status: &Status, run: &Id, view: &Id, preview: usize) -> Result<()> {
        let rows = self.total_rows.get();
        let total = bag_prefix::count(&self.total_multiplicity).ok_or_else(protocol)?;
        if self.instance_id != status.instance_id
            || &self.run_id != run
            || &self.view_id != view
            || self.published_commit < status.published_commit
            || self.generation.get() == 0
            || self.generation > self.published_commit
            || self.event_cursor.run_id != self.run_id
            || self.event_cursor.sequence > self.published_commit
            || total < u128::from(rows)
            || (rows == 0 && total != 0)
            || self.rows.len() as u64 != rows.min(preview as u64)
        {
            return Err(protocol());
        }
        if preview == 0 {
            return if self.columns.is_empty() {
                Ok(())
            } else {
                Err(protocol())
            };
        }
        bag_prefix::check(&self.columns, &self.rows, rows, total).ok_or_else(protocol)
    }
}

async fn wait_for_change(client: &Client, frame: &Frame) -> Result<bool> {
    let route = format!(
        "/api/v1/events?run_id={}&after={}",
        frame.run_id.as_str(),
        frame.event_cursor.sequence.get()
    );
    let (mut body, _connection) = client.get_ndjson(&route, false).await?;
    let mut line = Vec::new();
    while let Some(received) = body.frame().await {
        let Ok(chunk) = received else {
            return Ok(false);
        };
        let Some(bytes) = chunk.data_ref() else {
            continue;
        };
        let newline = bytes.iter().position(|&byte| byte == b'\n');
        let prefix = &bytes[..newline.unwrap_or(bytes.len())];
        if line.len() + prefix.len() > MAX_EVENT_BYTES {
            return Ok(false);
        }
        line.extend_from_slice(prefix);
        if newline.is_some() {
            return Ok(matches_next_event(&line, frame));
        }
    }
    Ok(false)
}

fn matches_next_event(line: &[u8], frame: &Frame) -> bool {
    let Some(event) = std::str::from_utf8(line)
        .ok()
        .and_then(|text| canonical::parse_json(text).ok())
        .and_then(|value| serde_json::from_value::<Event>(value).ok())
    else {
        return false;
    };
    event.instance_id == frame.instance_id
        && event.run_id == frame.run_id
        && frame.event_cursor.sequence.get().checked_add(1) == Some(event.event_sequence.get())
        && frame.published_commit.get().checked_add(1) == Some(event.commit_id.get())
}

fn write_frame(frame: &Frame) -> Result<bool> {
    let result = (|| -> io::Result<()> {
        let mut output = io::stdout().lock();
        serde_json::to_writer(&mut output, frame)?;
        writeln!(output)?;
        output.flush()
    })();
    match result {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(false),
        Err(error) => Err(Error::new("WATCH_OUTPUT", error.to_string())),
    }
}

fn retryable(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "CLIENT_SESSION"
            | "CLIENT_NETWORK"
            | "CLIENT_PROTOCOL"
            | "UNAUTHORIZED"
            | "QUEUE_FULL"
            | "NOT_READY"
            | "RESNAPSHOT_REQUIRED"
    )
}

fn protocol() -> Error {
    Error::new(
        "WATCH_PROTOCOL",
        "the daemon returned an inconsistent view summary",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn watcher_only_accepts_an_adjacent_event_from_its_current_run() {
        let run = "95d48045-a32f-472e-8ec7-000000000001";
        let instance = "95d48045-a32f-472e-8ec7-000000000002";
        let other = "95d48045-a32f-472e-8ec7-000000000003";
        let frame: Frame = serde_json::from_value(json!({
            "run_id":run,"instance_id":instance,"view_id":other,"published_commit":"20",
            "event_cursor":{"run_id":run,"sequence":"7"},"generation":"1",
            "total_rows":"0","total_multiplicity":"0","columns":[],"rows":[],
        }))
        .unwrap();
        let event =
            json!({"instance_id":instance,"run_id":run,"event_sequence":"8","commit_id":"21"});
        let accepted = |value: &serde_json::Value| {
            matches_next_event(&serde_json::to_vec(value).unwrap(), &frame)
        };
        assert!(accepted(&event));
        for (field, wrong) in [
            ("instance_id", other),
            ("run_id", other),
            ("event_sequence", "9"),
            ("event_sequence", "7"),
            ("commit_id", "20"),
            ("commit_id", "22"),
        ] {
            let mut invalid = event.clone();
            invalid[field] = json!(wrong);
            assert!(!accepted(&invalid));
        }
        assert!(!accepted(
            &json!({"kind":"resnapshot_required","code":"RESNAPSHOT_REQUIRED"})
        ));
        assert!(!matches_next_event(
            b"{\"commit_id\":\"21\",\"commit_id\":\"22\"}",
            &frame
        ));
    }
}
