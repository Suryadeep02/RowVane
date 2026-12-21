use crate::bag_prefix::{self, PreviewRow};
use crate::catalog_apply::SourceLineage;
use crate::client_submit::{
    Client, input_bytes, open_private_directory, read_session, same_live_session,
};
use crate::live_workspace::{self, StatusFence, WaitFor};
use crate::view_cli::{Selector, check_expected_generation};
use crate::watch_output;
use http_body_util::BodyExt;
use rowvane_core::{
    Column, Error, Result, canonical,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize};
use std::{path::Path, time::Duration};

const RETRY_DELAY: Duration = Duration::from_millis(250);
const EVENT_TIMEOUT: Duration = Duration::from_secs(40);
const MAX_EVENT_BYTES: usize = 4 * 1024;
const MAX_RESUME_BYTES: usize = 4 * 1024;
const RESUME_FORMAT: &str = "rowvane-view-resume-v1";

#[derive(Deserialize)]
struct Status {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
    capabilities: Vec<String>,
    #[serde(default, deserialize_with = "live_workspace::present_lineage")]
    write_lineage: Option<serde_json::Value>,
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
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    resume_token: Option<ResumeToken>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ResumeToken {
    format: String,
    instance_id: Id,
    write_lineage: SourceLineage,
    view_id: Id,
    generation: DecimalU64,
    published_commit: DecimalU64,
}

impl ResumeToken {
    pub(crate) fn read(path: &Path) -> Result<Self> {
        let bytes = input_bytes(path, MAX_RESUME_BYTES).map_err(|_| resume_error())?;
        let text = std::str::from_utf8(&bytes).map_err(|_| resume_error())?;
        let document = canonical::parse_json(text).map_err(|_| resume_error())?;
        if !document.is_object() {
            return Err(resume_error());
        }
        let token = Self::deserialize(&document).map_err(|_| resume_error())?;
        if token.format != RESUME_FORMAT
            || token.generation.get() == 0
            || token.generation > token.published_commit
            || !valid_lineage(&document["write_lineage"], &token.write_lineage)
        {
            return Err(resume_error());
        }
        Ok(token)
    }

    fn from_frame(frame: &Frame, write_lineage: SourceLineage) -> Self {
        Self {
            format: RESUME_FORMAT.to_owned(),
            instance_id: frame.instance_id.clone(),
            write_lineage,
            view_id: frame.view_id.clone(),
            generation: frame.generation,
            published_commit: frame.published_commit,
        }
    }
}

fn resume_error() -> Error {
    Error::new(
        "WATCH_RESUME_TOKEN",
        "provide a valid bounded versioned view resume token",
    )
}

pub(crate) fn valid_lineage(value: &serde_json::Value, lineage: &SourceLineage) -> bool {
    // Serde accepts extra fields on internally tagged unit variants such as Original.
    lineage.valid() && serde_json::to_value(lineage).is_ok_and(|expected| expected == *value)
}

pub(crate) fn deserialize_lineage<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<SourceLineage, D::Error> {
    let raw = serde_json::Value::deserialize(deserializer)?;
    let lineage = SourceLineage::deserialize(&raw).map_err(serde::de::Error::custom)?;
    if !valid_lineage(&raw, &lineage) {
        return Err(serde::de::Error::custom(
            "expected a valid typed write lineage",
        ));
    }
    Ok(lineage)
}

struct LineageFence {
    required: bool,
    observed: Option<Option<SourceLineage>>,
}

impl LineageFence {
    fn check(&mut self, value: &Option<serde_json::Value>) -> Result<()> {
        let lineage = value
            .as_ref()
            .map(|value| {
                SourceLineage::deserialize(value)
                    .ok()
                    .filter(|lineage| valid_lineage(value, lineage))
                    .ok_or_else(|| {
                        Error::new(
                            "WATCH_LINEAGE_PROTOCOL",
                            "the daemon returned an invalid write lineage",
                        )
                    })
            })
            .transpose()?;
        if self.required && lineage.is_none() {
            return Err(Error::new(
                "WATCH_LINEAGE_REQUIRED",
                "resume tokens need an explicit write lineage",
            ));
        }
        if self
            .observed
            .as_ref()
            .is_some_and(|previous| previous != &lineage)
        {
            return Err(Error::new(
                "WATCH_LINEAGE_CHANGED",
                "the session belongs to a different write lineage",
            ));
        }
        self.observed = Some(lineage);
        Ok(())
    }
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
    pub(crate) resume_token: Option<ResumeToken>,
    pub(crate) include_resume_token: bool,
}

pub(crate) async fn watch(
    runtime_path: &Path,
    selector: &Selector,
    options: WatchOptions,
) -> Result<()> {
    tokio::select! {
        result = follow(runtime_path, selector, options) => result,
        () = watch_output::wait_for_close() => Ok(()),
    }
}

async fn follow(runtime_path: &Path, selector: &Selector, options: WatchOptions) -> Result<()> {
    let WatchOptions {
        preview,
        limit,
        consent,
        mut expected_instance,
        mut expected_generation,
        mut after_commit,
        wait_readable,
        minimum_commit,
        resume_token,
        mut include_resume_token,
    } = options;
    let mut lineage = LineageFence {
        required: include_resume_token || resume_token.is_some(),
        observed: resume_token
            .as_ref()
            .map(|token| Some(token.write_lineage.clone())),
    };
    if let Some(token) = &resume_token {
        if after_commit.is_some() {
            return Err(Error::new(
                "WATCH_RESUME_TOKEN",
                "--resume-token conflicts with --after-commit",
            ));
        }
        if expected_instance
            .as_ref()
            .is_some_and(|instance| instance != &token.instance_id)
            || expected_generation.is_some_and(|generation| generation != token.generation)
            || matches!(selector, Selector::Id(id) if id != &token.view_id)
        {
            return Err(Error::new(
                "WATCH_RESUME_TOKEN",
                "the requested workspace or view differs from the token",
            ));
        }
        expected_instance = Some(token.instance_id.clone());
        expected_generation = Some(token.generation);
        after_commit = Some(token.published_commit);
        include_resume_token = true;
    }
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
            live_workspace::wait_for_session_checked(
                runtime_path,
                &runtime,
                wait,
                WaitFor::Read,
                &fence,
                |status| lineage.check(&status.write_lineage),
            )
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
                    write_lineage: status.write_lineage,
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
        lineage.check(&status.write_lineage)?;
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
        if resume_token
            .as_ref()
            .is_some_and(|token| token.view_id != view.id)
        {
            return Err(Error::new(
                "WATCH_RESUME_TOKEN",
                "the requested workspace or view differs from the token",
            ));
        }
        let route = format!("/api/v1/views/{}/summary/{preview}", view.id.as_str());
        let received = client.checked_get_large::<Frame>(&route).await;
        let mut frame = match received {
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
            if include_resume_token {
                let value = lineage
                    .observed
                    .as_ref()
                    .and_then(Option::as_ref)
                    .expect("checked resume lineage")
                    .clone();
                frame.resume_token = Some(ResumeToken::from_frame(&frame, value));
            }
            if !watch_output::write_frame(&frame)? {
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
    fn watch_view_requires_an_exact_status_lineage_before_comparison() {
        let epoch = "95d48045-a32f-472e-8ec7-000000000001";
        let mut fence = LineageFence {
            required: false,
            observed: None,
        };
        fence.check(&Some(json!({"kind":"original"}))).unwrap();
        for invalid in [
            json!({"kind":"original","authority_epoch":epoch}),
            json!(["original"]),
            json!(null),
            json!({"kind":"guarded","backup_index_sha256":"A".repeat(64)}),
        ] {
            assert_eq!(
                fence.check(&Some(invalid)).unwrap_err().code,
                "WATCH_LINEAGE_PROTOCOL"
            );
        }
        assert_eq!(
            fence.check(&None).unwrap_err().code,
            "WATCH_LINEAGE_CHANGED"
        );
        let released = Some(json!({"kind":"released","authority_epoch":epoch}));
        assert_eq!(
            fence.check(&released).unwrap_err().code,
            "WATCH_LINEAGE_CHANGED"
        );
    }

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
