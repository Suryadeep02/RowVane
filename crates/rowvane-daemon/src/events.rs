use hyper::body::{Body, Bytes, Frame};
use rowvane_core::{
    durable::{DecimalU64, Id, ViewLifecycleReceipt},
    storage::CommitSummary,
};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    convert::Infallible,
    fs::File,
    io::Read,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, mpsc, watch};

const RING_COUNT: usize = 1024;
const RING_BYTES: usize = 8 * 1024 * 1024;
const STREAM_LIFETIME: Duration = Duration::from_secs(30);

#[derive(Serialize)]
pub(crate) struct Cursor<'a> {
    run_id: &'a str,
    sequence: DecimalU64,
}

struct Ring {
    latest: u64,
    bytes: usize,
    retained: VecDeque<Bytes>,
}

pub(crate) struct Events {
    base: u64,
    run_id: String,
    instance_id: Id,
    build_sha256: Option<&'static str>,
    ring: Mutex<Ring>,
    changes: watch::Sender<u64>,
}

enum Next {
    Frame(Bytes),
    Wait,
    Gap,
}

impl Events {
    pub(crate) fn new(base: u64, run_id: String, instance_id: Id) -> Self {
        Self {
            base,
            run_id,
            instance_id,
            build_sha256: host_executable_sha256(),
            ring: Mutex::new(Ring {
                latest: 0,
                bytes: 0,
                retained: VecDeque::new(),
            }),
            changes: watch::channel(0).0,
        }
    }

    pub(crate) fn run_id(&self) -> &str {
        &self.run_id
    }

    pub(crate) fn cursor(&self, cut: u64) -> Cursor<'_> {
        Cursor {
            run_id: &self.run_id,
            sequence: DecimalU64::new(cut - self.base),
        }
    }

    pub(crate) fn publish(
        &self,
        cut: u64,
        kind: &str,
        trace: Option<(u64, CommitSummary)>,
        view: Option<&ViewLifecycleReceipt>,
    ) {
        let sequence = cut - self.base;
        let mut content = json!({
            "event_sequence": sequence.to_string(),
            "run_id": self.run_id,
            "instance_id": self.instance_id,
            "commit_id": cut.to_string(),
            "kind": kind,
            "view_generation": "1",
        });
        if let Some(view) = view {
            content["view_id"] = json!(view.view_id);
            content["view_generation"] = json!(view.generation);
            if kind == "generation_changed" {
                content["code"] = json!("GENERATION_CHANGED");
            }
        }
        if let Some((request_id, trace)) = trace {
            debug_assert_eq!(trace.commit, cut);
            let mut summary = json!({
                "schema_version": "1",
                "build_version": env!("CARGO_PKG_VERSION"),
                "build_sha256": self.build_sha256,
                "request_id": DecimalU64::new(request_id),
                "work_units": DecimalU64::new(trace.work_units),
                "staged_bytes_estimate": DecimalU64::new(trace.staged_bytes_estimate),
                "synchronized_elapsed_us": DecimalU64::new(trace.synchronized_elapsed_us),
                "published_elapsed_us": DecimalU64::new(trace.published_elapsed_us),
            });
            if let (Some(operations), Some(changed_keys)) =
                (trace.operation_count, trace.changed_key_count)
            {
                summary["operation_count"] = json!(DecimalU64::new(operations));
                summary["changed_key_count"] = json!(DecimalU64::new(changed_keys));
            }
            content["trace"] = summary;
        }
        let mut event = serde_json::to_vec(&content).expect("fixed event object");
        event.push(b'\n');
        {
            let mut ring = self.ring.lock().expect("event ring");
            debug_assert_eq!(ring.latest.checked_add(1), Some(sequence));
            while ring.retained.len() >= RING_COUNT || ring.bytes + event.len() > RING_BYTES {
                ring.bytes -= ring.retained.pop_front().expect("ring accounting").len();
            }
            ring.bytes += event.len();
            ring.retained.push_back(Bytes::from(event));
            ring.latest = sequence;
        }
        self.changes.send_replace(sequence);
    }

    fn next(&self, after: u64) -> Next {
        let ring = self.ring.lock().expect("event ring");
        let oldest_cursor = ring.latest - ring.retained.len() as u64;
        if after < oldest_cursor || after > ring.latest {
            return Next::Gap;
        }
        match ring.retained.get((after - oldest_cursor) as usize) {
            Some(bytes) => Next::Frame(bytes.clone()),
            None => Next::Wait,
        }
    }

    pub(crate) fn subscribe(
        self: &Arc<Self>,
        query: &str,
        slot: OwnedSemaphorePermit,
    ) -> Option<ChunkBody> {
        let (run, mut after) = parse_query(query)?;
        if run != self.run_id || matches!(self.next(after), Next::Gap) {
            return None;
        }
        let events = Arc::clone(self);
        let mut changes = events.changes.subscribe();
        let (send, receive) = mpsc::channel(1);
        tokio::spawn(async move {
            let work = async {
                loop {
                    match events.next(after) {
                        Next::Wait => {
                            tokio::select! {
                                _ = send.closed() => break,
                                result = changes.changed() => if result.is_err() { break; },
                            }
                        }
                        Next::Frame(bytes) => {
                            if send.send(bytes).await.is_err() {
                                break;
                            }
                            after += 1;
                        }
                        Next::Gap => {
                            let _=send.send(Bytes::from_static(b"{\"kind\":\"resnapshot_required\",\"code\":\"RESNAPSHOT_REQUIRED\"}\n")).await;
                            break;
                        }
                    }
                }
            };
            let _ = tokio::time::timeout(STREAM_LIFETIME, work).await;
        });
        Some(ChunkBody::new(receive, Arc::new(slot)))
    }
}

pub(crate) fn host_executable_sha256() -> Option<&'static str> {
    static EXECUTABLE: OnceLock<Option<String>> = OnceLock::new();
    EXECUTABLE
        .get_or_init(|| {
            let path = std::env::current_exe().ok()?;
            let mut file = File::open(path).ok()?;
            let mut digest = Sha256::new();
            let mut buffer = [0; 32 * 1024];
            loop {
                let bytes = file.read(&mut buffer).ok()?;
                if bytes == 0 {
                    return Some(format!("{:x}", digest.finalize()));
                }
                digest.update(&buffer[..bytes]);
            }
        })
        .as_deref()
}

fn parse_query(query: &str) -> Option<(&str, u64)> {
    let mut run = None;
    let mut after = None;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=')?;
        match key {
            "run_id" if run.is_none() => run = Some(value),
            "after" if after.is_none() => {
                let number: u64 = value.parse().ok()?;
                if number.to_string() != value {
                    return None;
                }
                after = Some(number);
            }
            _ => return None,
        }
    }
    Some((run?, after?))
}

pub(crate) struct ChunkBody {
    receive: mpsc::Receiver<Bytes>,
    _slot: Arc<OwnedSemaphorePermit>,
}

impl ChunkBody {
    pub(crate) fn new(receive: mpsc::Receiver<Bytes>, slot: Arc<OwnedSemaphorePermit>) -> Self {
        Self {
            receive,
            _slot: slot,
        }
    }
}

impl Body for ChunkBody {
    type Data = Bytes;
    type Error = Infallible;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.receive
            .poll_recv(cx)
            .map(|next| next.map(|bytes| Ok(Frame::data(bytes))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_and_future_cursors_require_resnapshot_after_ring_eviction() {
        let events = Events::new(
            17,
            "run".into(),
            Id::new("b549dd7f-1abb-4afd-87ba-6fa6d1a9fc90").unwrap(),
        );
        for sequence in 1..=1027 {
            events.publish(17 + sequence, "committed", None, None);
        }
        assert!(matches!(events.next(2), Next::Gap));
        assert!(matches!(events.next(1028), Next::Gap));
        assert!(matches!(events.next(1027), Next::Wait));
        let Next::Frame(bytes) = events.next(3) else {
            panic!("first retained event")
        };
        let item: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(item["event_sequence"], "4");
        assert_eq!(item["commit_id"], "21");
        let ring = events.ring.lock().unwrap();
        assert_eq!(ring.retained.len(), RING_COUNT);
        assert!(ring.bytes <= RING_BYTES);
    }
}

#[cfg(test)]
#[tokio::test]
async fn idle_reader_does_not_pin_the_ring_and_gets_a_gap() {
    use http_body_util::BodyExt;
    use std::time::Duration;
    use tokio::sync::Semaphore;
    let events = Arc::new(Events::new(
        0,
        "run".into(),
        Id::new("b549dd7f-1abb-4afd-87ba-6fa6d1a9fc90").unwrap(),
    ));
    let permit = Arc::new(Semaphore::new(1));
    events.publish(1, "committed", None, None);
    let mut body = events
        .subscribe(
            "run_id=run&after=0",
            Arc::clone(&permit).try_acquire_owned().unwrap(),
        )
        .unwrap();
    // Wait for the first event to reach the single-frame channel without reading it.
    tokio::time::timeout(Duration::from_secs(2), async {
        while body.receive.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for sequence in 2..=1030 {
        events.publish(sequence, "committed", None, None);
    }
    let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
    let first: serde_json::Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(first["event_sequence"], "1");
    let gap = body.frame().await.unwrap().unwrap().into_data().unwrap();
    let gap: serde_json::Value = serde_json::from_slice(&gap).unwrap();
    assert_eq!(gap["code"], "RESNAPSHOT_REQUIRED");
    assert!(body.frame().await.is_none());
    drop(body);
    assert_eq!(permit.available_permits(), 1);
}
