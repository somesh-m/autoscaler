//! Structured JSON logs on standard error, optionally pushed to Grafana Loki.
//!
//! Logging never blocks or fails reconciliation. The push queue is bounded, a Loki
//! outage is retried in the background, and standard error always has every record.
use std::{
    collections::BTreeMap,
    io::Write,
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::{Client, StatusCode, Url};
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, sleep, timeout, timeout_at},
};

const QUEUE_CAPACITY: usize = 4096;
const MAX_BATCH: usize = 200;
const BATCH_WAIT: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

static SINK: OnceLock<mpsc::Sender<Message>> = OnceLock::new();
static DROPPED: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Info,
    Warn,
    Error,
}

impl Level {
    fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }
}

#[derive(Debug)]
struct Entry {
    at: DateTime<Utc>,
    record: Value,
}

enum Message {
    Entry(Entry),
    Flush(oneshot::Sender<()>),
}

impl Entry {
    fn new(level: Level, event: &str, fields: Value) -> Self {
        let at = Utc::now();
        let mut record = match fields {
            Value::Object(fields) => Value::Object(fields),
            other => json!({ "detail": other }),
        };
        record["timestamp"] = at.to_rfc3339_opts(SecondsFormat::Millis, true).into();
        record["level"] = level.as_str().into();
        record["event"] = event.into();
        Self { at, record }
    }

    fn print(&self) {
        // A closed log pipe must not take the controller down.
        let _ = writeln!(std::io::stderr().lock(), "{}", self.record);
    }

    /// Only values with few variants. Operation IDs stay in the record, because
    /// each distinct label set creates another Loki stream.
    fn labels(&self) -> BTreeMap<&'static str, &str> {
        let mut labels = BTreeMap::from([("app", "clickhouse-autoscaler")]);
        for name in ["namespace", "autoscaler", "event", "level"] {
            if let Some(value) = self.record[name].as_str() {
                labels.insert(name, value);
            }
        }
        labels
    }
}

/// Start pushing to Loki when `LOKI_URL` is set. Call once, inside a Tokio runtime.
pub fn init_from_env() -> Result<()> {
    let address = match std::env::var("LOKI_URL") {
        Ok(address) if !address.trim().is_empty() => address,
        Ok(_) | Err(std::env::VarError::NotPresent) => return Ok(()),
        Err(error) => return Err(error).context("invalid LOKI_URL"),
    };
    let loki = Loki::new(&address)?;
    let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
    ensure!(SINK.set(sender).is_ok(), "logging is already initialized");
    tokio::spawn(loki.run(receiver));
    Ok(())
}

/// `fields` should be an object. `namespace` and `autoscaler` become Loki labels.
pub fn emit(level: Level, event: &str, fields: Value) {
    let entry = Entry::new(level, event, fields);
    entry.print();
    if let Some(sink) = SINK.get()
        && sink.try_send(Message::Entry(entry)).is_err()
    {
        DROPPED.fetch_add(1, Ordering::Relaxed);
    }
}

/// Deliver queued records before exit, giving up at the deadline.
pub async fn flush(deadline: Duration) {
    let Some(sink) = SINK.get() else { return };
    let (done, delivered) = oneshot::channel();
    let flushed = timeout(deadline, async {
        sink.send(Message::Flush(done)).await.is_ok() && delivered.await.is_ok()
    })
    .await;
    if flushed != Ok(true) {
        local_warning("some records were not delivered to Loki before exit");
    }
}

/// Delivery problems are printed only. Queueing them would feed the outage.
fn local_warning(message: &str) {
    Entry::new(Level::Warn, "log_delivery", json!({ "message": message })).print();
}

struct Loki {
    client: Client,
    push: Url,
}

impl Loki {
    fn new(address: &str) -> Result<Self> {
        let mut push = Url::parse(address).context("invalid LOKI_URL")?;
        ensure!(
            matches!(push.scheme(), "http" | "https"),
            "LOKI_URL must use http or https"
        );
        push.set_path(&format!(
            "{}/loki/api/v1/push",
            push.path().trim_end_matches('/')
        ));
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self { client, push })
    }

    async fn run(self, mut receiver: mpsc::Receiver<Message>) {
        while let Some(first) = receiver.recv().await {
            let mut batch = Vec::new();
            let mut flushed = None;
            let deadline = Instant::now() + BATCH_WAIT;
            let mut next = Some(first);
            while let Some(message) = next.take() {
                match message {
                    Message::Entry(entry) => batch.push(entry),
                    Message::Flush(done) => {
                        flushed = Some(done);
                        break;
                    }
                }
                if batch.len() < MAX_BATCH {
                    next = timeout_at(deadline, receiver.recv()).await.ok().flatten();
                }
            }
            let dropped = DROPPED.swap(0, Ordering::Relaxed);
            if dropped > 0 {
                let entry = Entry::new(
                    Level::Warn,
                    "log_records_dropped",
                    json!({ "count": dropped, "message": "the Loki queue was full, see standard error" }),
                );
                entry.print();
                batch.push(entry);
            }
            if !batch.is_empty() {
                self.deliver(&batch).await;
            }
            if let Some(done) = flushed {
                let _ = done.send(());
            }
        }
    }

    /// Retry outages and throttling. A rejected batch would be rejected again.
    async fn deliver(&self, batch: &[Entry]) {
        let body = payload(batch);
        let mut backoff = Duration::from_millis(500);
        let mut reported = false;
        loop {
            let problem = match self.client.post(self.push.clone()).json(&body).send().await {
                Ok(response) if response.status().is_success() => {
                    if reported {
                        local_warning("Loki delivery recovered");
                    }
                    return;
                }
                Ok(response) => {
                    let status = response.status();
                    let detail = response.text().await.unwrap_or_default();
                    let detail = detail.trim().chars().take(300).collect::<String>();
                    if !status.is_server_error() && status != StatusCode::TOO_MANY_REQUESTS {
                        local_warning(&format!(
                            "Loki rejected records in a batch of {}: {status} {detail}",
                            batch.len()
                        ));
                        return;
                    }
                    format!("{status} {detail}")
                }
                // The URL may contain credentials.
                Err(error) => format!("{:#}", anyhow::Error::from(error.without_url())),
            };
            if !reported {
                local_warning(&format!("Loki is unavailable, retrying: {problem}"));
                reported = true;
            }
            sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }
}

fn payload(batch: &[Entry]) -> Value {
    let mut streams = BTreeMap::<_, Vec<[String; 2]>>::new();
    for entry in batch {
        let nanos = entry.at.timestamp_nanos_opt().unwrap_or_default();
        streams
            .entry(entry.labels())
            .or_default()
            .push([nanos.to_string(), entry.record.to_string()]);
    }
    json!({
        "streams": streams
            .into_iter()
            .map(|(stream, values)| json!({ "stream": stream, "values": values }))
            .collect::<Vec<_>>()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    fn entry(event: &str) -> Entry {
        Entry::new(
            Level::Info,
            event,
            json!({"namespace": "lab", "autoscaler": "a", "operationId": "op-1", "nested": {"n": 1}}),
        )
    }

    #[test]
    fn payload_groups_streams_without_using_operation_ids_as_labels() {
        let body = payload(&[entry("decision"), entry("operation"), entry("decision")]);
        let streams = body["streams"].as_array().unwrap();
        assert_eq!(streams.len(), 2);
        assert_eq!(
            streams[0]["stream"],
            json!({"app": "clickhouse-autoscaler", "namespace": "lab", "autoscaler": "a", "event": "decision", "level": "info"})
        );
        assert_eq!(streams[0]["values"].as_array().unwrap().len(), 2);
        let line: Value =
            serde_json::from_str(streams[0]["values"][0][1].as_str().unwrap()).unwrap();
        assert_eq!(line["operationId"], "op-1");
        assert_eq!(line["nested"]["n"], 1);
    }

    #[test]
    fn push_url_keeps_a_prefix_and_rejects_other_schemes() {
        let url = |s| Loki::new(s).map(|l| l.push.to_string());
        assert_eq!(
            url("http://loki:3100").unwrap(),
            "http://loki:3100/loki/api/v1/push"
        );
        assert_eq!(
            url("https://host/logs/").unwrap(),
            "https://host/logs/loki/api/v1/push"
        );
        assert!(url("loki:3100").is_err());
    }

    async fn respond(listener: &TcpListener, status: &str) -> String {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            let n = socket.read(&mut chunk).await.unwrap();
            request.extend_from_slice(&chunk[..n]);
            let text = String::from_utf8_lossy(&request);
            if n == 0
                || text.split_once("\r\n\r\n").is_some_and(|(head, body)| {
                    head.to_lowercase()
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length: ")?.parse::<usize>().ok())
                        .is_some_and(|len| body.len() >= len)
                })
            {
                break;
            }
        }
        let reply = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        socket.write_all(reply.as_bytes()).await.unwrap();
        String::from_utf8(request).unwrap()
    }

    #[tokio::test]
    async fn outage_is_retried_and_flush_waits_for_delivery() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let loki = Loki::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (sender, receiver) = mpsc::channel(8);
        tokio::spawn(loki.run(receiver));
        let (done, mut delivered) = oneshot::channel();
        sender
            .send(Message::Entry(entry("decision")))
            .await
            .unwrap();
        sender.send(Message::Flush(done)).await.unwrap();

        let first = respond(&listener, "503 Service Unavailable").await;
        assert!(delivered.try_recv().is_err());
        let second = respond(&listener, "204 No Content").await;
        assert!(first.starts_with("POST /loki/api/v1/push"));
        assert!(second.contains("op-1"));
        delivered.await.unwrap();

        // A permanent rejection is not retried, so the next batch still goes out.
        for (event, status) in [("rejected", "400 Bad Request"), ("next", "204 No Content")] {
            let (done, delivered) = oneshot::channel();
            sender.send(Message::Entry(entry(event))).await.unwrap();
            sender.send(Message::Flush(done)).await.unwrap();
            assert!(respond(&listener, status).await.contains(event));
            delivered.await.unwrap();
        }
    }
}
