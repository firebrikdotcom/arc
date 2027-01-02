//! A NATS server of its own, with JetStream, for one test.
use std::process::{Child, Command, Stdio};
use std::time::Duration;

pub struct Nats {
    child: Child,
    store: std::path::PathBuf,
    pub url: String,
}

impl Nats {
    /// `None` without the `nats-server` binary.
    pub async fn start() -> Option<Self> {
        let store = std::env::temp_dir().join(format!("arc-hooks-nats-{}", uuid::Uuid::new_v4()));
        let port = crate::app::free_port();
        let started = Command::new("nats-server")
            .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
            .arg(&store)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn();
        let Ok(child) = started else {
            eprintln!("skipped: nats-server binary not found");
            return None;
        };
        let nats = Self {
            child,
            store,
            url: format!("nats://127.0.0.1:{port}"),
        };
        for _ in 0..400 {
            if async_nats::connect(&nats.url).await.is_ok() {
                return Some(nats);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("nats-server did not accept connections");
    }

    /// The aggregate ids of the events that `stream` holds, in order.
    pub async fn published(&self, stream: &str) -> Vec<String> {
        let client = async_nats::connect(&self.url).await.unwrap();
        let jetstream = async_nats::jetstream::new(client);
        let mut stream = jetstream.get_stream(stream).await.unwrap();
        let last = stream.info().await.unwrap().state.last_sequence;
        let mut published = Vec::new();
        for sequence in 1..=last {
            let message = stream.get_raw_message(sequence).await.unwrap();
            let event: arc_core::event::Event = serde_json::from_slice(&message.payload).unwrap();
            published.push(event.aggregate_id);
        }
        published
    }
}

impl Drop for Nats {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.store);
    }
}
