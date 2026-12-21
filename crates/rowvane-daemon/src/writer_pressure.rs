use crate::{
    client_submit::{
        Client, check_runtime_path, open_private_directory, read_session, same_live_session,
    },
    gateway::GatewayDirectory,
    watch_output,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
    journal::MAX_GROUP_FRAMES,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{path::Path, time::Duration};
use tokio::time::{Instant, sleep};

pub(crate) const ROUTE: &str = "/api/v1/admin/writer-pressure";
pub(crate) const SOURCE_ROUTE: &str = "/api/v1/admin/writer-pressure?sources=yes";
pub(crate) const CAPABILITY: &str = "writer_pressure";
pub(crate) const SOURCE_CAPABILITY: &str = "source_writer_pressure";
const WAIT_UPPER_MICROS: [u64; 11] = [
    100, 250, 500, 1_000, 2_000, 5_000, 10_000, 50_000, 100_000, 500_000, 2_000_000,
];
const WAIT_BUCKETS: usize = WAIT_UPPER_MICROS.len() + 1;

#[derive(Default)]
pub(crate) struct SubmissionQueue {
    admitted: u64,
    refused_full: u64,
    waiting: u64,
    peak_waiting: u64,
    max_wait_micros: Option<u64>,
    waits: [u64; WAIT_BUCKETS],
}

#[derive(Default)]
pub(crate) struct WriterQueues {
    pub(crate) direct: SubmissionQueue,
    pub(crate) sources: SubmissionQueue,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Observation {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    direct_queue: QueueReport,
    wal_data_syncs_by_width: [DecimalU64; MAX_GROUP_FRAMES],
    #[serde(skip_serializing_if = "Option::is_none")]
    source_queue: Option<SourceQueueReport>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct QueueReport {
    admitted: DecimalU64,
    refused_full: DecimalU64,
    waiting: DecimalU64,
    peak_waiting: DecimalU64,
    #[serde(deserialize_with = "Option::deserialize")]
    max_wait_micros: Option<DecimalU64>,
    waits: [WaitBucket; WAIT_BUCKETS],
}

#[derive(Deserialize, Serialize)]
pub(crate) struct SourceQueueReport {
    attempted: String,
    began: DecimalU64,
    #[serde(flatten)]
    queue: QueueReport,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
struct WaitBucket {
    #[serde(deserialize_with = "Option::deserialize")]
    upper_micros: Option<u64>,
    count: DecimalU64,
}

fn bucket_for(micros: u64) -> usize {
    WAIT_UPPER_MICROS.partition_point(|upper| *upper < micros)
}

impl SubmissionQueue {
    pub(crate) fn admitted(&mut self) {
        self.admitted = self.admitted.saturating_add(1);
        self.waiting += 1;
        self.peak_waiting = self.peak_waiting.max(self.waiting);
    }

    pub(crate) fn refused(&mut self) {
        self.refused_full = self.refused_full.saturating_add(1);
    }

    pub(crate) fn start(&mut self, wait: Duration) {
        self.waiting -= 1;
        let micros = u64::try_from(wait.as_nanos().div_ceil(1_000)).unwrap_or(u64::MAX);
        self.max_wait_micros = Some(self.max_wait_micros.unwrap_or(0).max(micros));
        let count = &mut self.waits[bucket_for(micros)];
        *count = count.saturating_add(1);
    }

    pub(crate) fn report(&self) -> QueueReport {
        QueueReport {
            admitted: DecimalU64::new(self.admitted),
            refused_full: DecimalU64::new(self.refused_full),
            waiting: DecimalU64::new(self.waiting),
            peak_waiting: DecimalU64::new(self.peak_waiting),
            max_wait_micros: self.max_wait_micros.map(DecimalU64::new),
            waits: std::array::from_fn(|index| WaitBucket {
                upper_micros: WAIT_UPPER_MICROS.get(index).copied(),
                count: DecimalU64::new(self.waits[index]),
            }),
        }
    }

    pub(crate) fn source_report(&self) -> SourceQueueReport {
        SourceQueueReport {
            attempted: (u128::from(self.admitted) + u128::from(self.refused_full)).to_string(),
            began: DecimalU64::new(self.admitted - self.waiting),
            queue: self.report(),
        }
    }
}

impl QueueReport {
    fn valid(&self) -> bool {
        if self.waiting.get() > self.peak_waiting.get()
            || self.peak_waiting.get() > self.admitted.get()
            || (self.admitted.get() != 0 && self.peak_waiting.get() == 0)
        {
            return false;
        }
        let mut sampled = 0u128;
        let mut highest = None;
        for (index, bucket) in self.waits.iter().enumerate() {
            if bucket.upper_micros != WAIT_UPPER_MICROS.get(index).copied() {
                return false;
            }
            if bucket.count.get() > 0 {
                highest = Some(index);
                sampled += u128::from(bucket.count.get());
            }
        }
        sampled + u128::from(self.waiting.get()) == u128::from(self.admitted.get())
            && self.max_wait_micros.map(|micros| bucket_for(micros.get())) == highest
    }
}

impl SourceQueueReport {
    fn valid(&self) -> bool {
        self.queue.valid()
            && self.attempted
                == (u128::from(self.queue.admitted.get())
                    + u128::from(self.queue.refused_full.get()))
                .to_string()
            && self.began.get() == self.queue.admitted.get() - self.queue.waiting.get()
    }
}

pub(crate) async fn read(runtime_path: &Path, include_sources: bool) -> Result<Observation> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    sample(runtime_path, &runtime, &client, include_sources).await
}

async fn sample(
    runtime_path: &Path,
    runtime: &GatewayDirectory,
    client: &Client,
    include_sources: bool,
) -> Result<Observation> {
    // A status request can queue behind a checkpoint. Go directly to the read.
    let route = if include_sources { SOURCE_ROUTE } else { ROUTE };
    let observation: Observation = client.checked_get(route).await?;
    if observation.run_id != client.run_id || !same_live_session(runtime_path, runtime, client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed while reading writer pressure",
        ));
    }
    if !observation.direct_queue.valid()
        || observation.source_queue.is_some() != include_sources
        || observation
            .source_queue
            .as_ref()
            .is_some_and(|queue| !queue.valid())
    {
        return Err(Error::new(
            "CLIENT_PROTOCOL",
            "the daemon returned inconsistent writer pressure",
        ));
    }
    Ok(observation)
}

#[derive(Serialize)]
struct QueueInterval {
    admitted: DecimalU64,
    refused_full: DecimalU64,
    started: DecimalU64,
    waiting_before: DecimalU64,
    waiting_after: DecimalU64,
    waits: Vec<WaitBucket>,
    p95_bucket: Option<WaitBucket>,
}

#[derive(Serialize)]
struct SourceInterval {
    attempted: String,
    #[serde(flatten)]
    queue: QueueInterval,
}

#[derive(Serialize)]
struct Interval<'a> {
    kind: &'static str,
    instance_id: &'a Id,
    run_id: &'a Id,
    from_commit: DecimalU64,
    to_commit: DecimalU64,
    elapsed_millis: DecimalU64,
    direct_queue: QueueInterval,
    wal_data_syncs_by_width: Vec<DecimalU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_queue: Option<SourceInterval>,
}

fn invalid_interval() -> Error {
    Error::new(
        "CLIENT_PROTOCOL",
        "writer pressure observations do not form a continuous interval",
    )
}

fn difference(before: DecimalU64, after: DecimalU64) -> Result<DecimalU64> {
    after
        .get()
        .checked_sub(before.get())
        .map(DecimalU64::new)
        .ok_or_else(invalid_interval)
}

impl QueueInterval {
    fn compare(before: &QueueReport, after: &QueueReport) -> Result<Self> {
        let admitted = difference(before.admitted, after.admitted)?;
        let refused_full = difference(before.refused_full, after.refused_full)?;
        if after.peak_waiting.get() < before.peak_waiting.get()
            || after.max_wait_micros < before.max_wait_micros
            || (after.peak_waiting.get() > before.peak_waiting.get()
                && u128::from(after.peak_waiting.get())
                    > u128::from(before.waiting.get()) + u128::from(admitted.get()))
        {
            return Err(invalid_interval());
        }
        let waits = before
            .waits
            .iter()
            .zip(&after.waits)
            .map(|(earlier, current)| {
                if earlier.upper_micros != current.upper_micros {
                    return Err(invalid_interval());
                }
                Ok(WaitBucket {
                    upper_micros: current.upper_micros,
                    count: difference(earlier.count, current.count)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if after.max_wait_micros > before.max_wait_micros
            && let Some(maximum) = after.max_wait_micros
            && waits[bucket_for(maximum.get())].count.get() == 0
        {
            return Err(invalid_interval());
        }
        let started: u128 = waits
            .iter()
            .map(|bucket| u128::from(bucket.count.get()))
            .sum();
        if started + u128::from(after.waiting.get())
            != u128::from(admitted.get()) + u128::from(before.waiting.get())
        {
            return Err(invalid_interval());
        }
        let p95_bucket = if started == 0 {
            None
        } else {
            let rank = (started * 95).div_ceil(100);
            let mut cumulative = 0u128;
            waits
                .iter()
                .find(|bucket| {
                    cumulative += u128::from(bucket.count.get());
                    cumulative >= rank
                })
                .copied()
        };
        Ok(Self {
            admitted,
            refused_full,
            started: DecimalU64::new(u64::try_from(started).map_err(|_| invalid_interval())?),
            waiting_before: before.waiting,
            waiting_after: after.waiting,
            waits,
            p95_bucket,
        })
    }
}

impl Observation {
    fn check_successor(&self, before: &Self) -> Result<()> {
        if self.instance_id != before.instance_id {
            return Err(Error::new(
                "WORKSPACE_INSTANCE_MISMATCH",
                "the running workspace has a different instance ID",
            ));
        }
        if self.published_commit < before.published_commit {
            return Err(Error::new(
                "WORKSPACE_CHANGED",
                "writer pressure moved behind a reported commit",
            ));
        }
        Ok(())
    }

    fn interval(&self, before: &Self, elapsed: Duration) -> Result<Interval<'_>> {
        let direct_queue = QueueInterval::compare(&before.direct_queue, &self.direct_queue)?;
        let source_queue = match (&before.source_queue, &self.source_queue) {
            (Some(earlier), Some(current)) => {
                let queue = QueueInterval::compare(&earlier.queue, &current.queue)?;
                if difference(earlier.began, current.began)? != queue.started {
                    return Err(invalid_interval());
                }
                Some(SourceInterval {
                    attempted: (u128::from(queue.admitted.get())
                        + u128::from(queue.refused_full.get()))
                    .to_string(),
                    queue,
                })
            }
            (None, None) => None,
            _ => return Err(invalid_interval()),
        };
        let wal_data_syncs_by_width = before
            .wal_data_syncs_by_width
            .iter()
            .zip(&self.wal_data_syncs_by_width)
            .map(|(earlier, current)| difference(*earlier, *current))
            .collect::<Result<Vec<_>>>()?;
        Ok(Interval {
            kind: "interval",
            instance_id: &self.instance_id,
            run_id: &self.run_id,
            from_commit: before.published_commit,
            to_commit: self.published_commit,
            elapsed_millis: DecimalU64::new(
                u64::try_from(elapsed.as_millis()).map_err(|_| invalid_interval())?,
            ),
            direct_queue,
            wal_data_syncs_by_width,
            source_queue,
        })
    }
}

pub(crate) async fn watch(
    runtime_path: &Path,
    include_sources: bool,
    interval: Duration,
    count: u64,
) -> Result<()> {
    tokio::select! {
        result = follow(runtime_path, include_sources, interval, count) => result,
        () = watch_output::wait_for_close() => Ok(()),
    }
}

async fn follow(
    runtime_path: &Path,
    include_sources: bool,
    interval: Duration,
    count: u64,
) -> Result<()> {
    let runtime = open_private_directory(runtime_path)?;
    let mut client = Client::new(read_session(&runtime)?)?;
    let mut previous = sample(runtime_path, &runtime, &client, include_sources).await?;
    let mut previous_at = Instant::now();
    if !watch_output::write_frame(&json!({"kind":"baseline","observation":previous}))? {
        return Ok(());
    }
    for _ in 1..count {
        sleep(interval).await;
        check_runtime_path(runtime_path, &runtime)?;
        let next_client = Client::new(read_session(&runtime)?)?;
        if next_client.run_id == client.run_id && !next_client.same_session(&client) {
            return Err(Error::new(
                "WORKSPACE_CHANGED",
                "the live session changed within one daemon run",
            ));
        }
        let observed = sample(runtime_path, &runtime, &next_client, include_sources).await?;
        let observed_at = Instant::now();
        observed.check_successor(&previous)?;
        let continued = if observed.run_id == previous.run_id {
            watch_output::write_frame(
                &observed.interval(&previous, observed_at.duration_since(previous_at))?,
            )?
        } else {
            watch_output::write_frame(
                &json!({"kind":"reset","previous_run_id":previous.run_id,"observation":observed}),
            )?
        };
        if !continued {
            return Ok(());
        }
        client = next_client;
        previous = observed;
        previous_at = observed_at;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admitted_attempts_require_a_nonzero_historical_peak() {
        let mut queue = SubmissionQueue::default();
        assert!(queue.report().valid());
        queue.admitted();
        queue.start(Duration::from_micros(40));
        assert!(queue.report().valid());
        let mut direct = queue.report();
        direct.peak_waiting = DecimalU64::new(0);
        assert!(!direct.valid());
        let mut source = queue.source_report();
        source.queue.peak_waiting = DecimalU64::new(0);
        assert!(!source.valid());
    }
}
