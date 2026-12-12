use crate::client_submit::{Client, open_private_directory, read_session, same_live_session};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
    journal::MAX_GROUP_FRAMES,
};
use serde::{Deserialize, Serialize};
use std::{path::Path, time::Duration};

pub(crate) const ROUTE: &str = "/api/v1/admin/writer-pressure";
pub(crate) const CAPABILITY: &str = "writer_pressure";
const WAIT_UPPER_MICROS: [u64; 11] = [
    100, 250, 500, 1_000, 2_000, 5_000, 10_000, 50_000, 100_000, 500_000, 2_000_000,
];
const WAIT_BUCKETS: usize = WAIT_UPPER_MICROS.len() + 1;

#[derive(Default)]
pub(crate) struct DirectQueue {
    admitted: u64,
    refused_full: u64,
    waiting: u64,
    peak_waiting: u64,
    max_wait_micros: Option<u64>,
    waits: [u64; WAIT_BUCKETS],
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Observation {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    direct_queue: QueueReport,
    wal_data_syncs_by_width: [DecimalU64; MAX_GROUP_FRAMES],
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
struct WaitBucket {
    #[serde(deserialize_with = "Option::deserialize")]
    upper_micros: Option<u64>,
    count: DecimalU64,
}

fn bucket_for(micros: u64) -> usize {
    WAIT_UPPER_MICROS.partition_point(|upper| *upper < micros)
}

impl DirectQueue {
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
}

impl QueueReport {
    fn valid(&self) -> bool {
        if self.waiting.get() > self.peak_waiting.get()
            || self.peak_waiting.get() > self.admitted.get()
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

pub(crate) async fn read(runtime_path: &Path) -> Result<Observation> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    // A status request can queue behind a checkpoint. Go directly to the read.
    let observation: Observation = client.checked_get(ROUTE).await?;
    if observation.run_id != client.run_id || !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed while reading writer pressure",
        ));
    }
    if !observation.direct_queue.valid() {
        return Err(Error::new(
            "CLIENT_PROTOCOL",
            "the daemon returned inconsistent writer pressure",
        ));
    }
    Ok(observation)
}
