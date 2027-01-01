use arc_core::aggregate::{Aggregate, Command};
use arc_core::audit::AuditMetadata;
use arc_core::command_bus::{CommandBus, CommandContext};
use arc_core::event::{Event, NewEvent};
use arc_core::event_bus::EventBus;
use arc_core::event_store::InMemoryEventStore;
use arc_core::personal::{self, Forgettable};
use arc_core::{Deserialize, Serialize};
use arc_es_nats::{NatsEventBus, DLQ_STREAM};
use async_nats::jetstream;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, ReplayPolicy};
use async_nats::jetstream::{consumer, AckKind};
use futures_util::StreamExt;
use serde_json::json;
use std::error::Error;
use std::net::TcpListener;
use std::process::{Child, Stdio};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

struct NatsServer {
    url: String,
    store_dir: std::path::PathBuf,
    child: Child,
}

impl Drop for NatsServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn start_nats() -> Result<Option<NatsServer>, Box<dyn Error + Send + Sync>> {
    if std::process::Command::new("nats-server")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_err()
    {
        eprintln!("skipping NATS integration test: nats-server binary not found");
        return Ok(None);
    }

    let port = free_port()?;
    let store_dir = std::env::temp_dir().join(format!("arc-nats-test-{}", Uuid::new_v4()));
    let mut child = std::process::Command::new("nats-server")
        .args(["-js", "-p", &port.to_string(), "-sd"])
        .arg(&store_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let url = format!("nats://127.0.0.1:{port}");

    for _ in 0..40 {
        match async_nats::connect(&url).await {
            Ok(client) => {
                drop(client);
                return Ok(Some(NatsServer {
                    url,
                    store_dir,
                    child,
                }));
            }
            Err(_) => sleep(Duration::from_millis(50)).await,
        }
    }

    let _ = child.kill();
    let _ = child.wait();
    Err("nats-server did not accept connections".into())
}

fn free_port() -> Result<u16, Box<dyn Error + Send + Sync>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

fn stream_name() -> String {
    format!("EVENTS_{}", Uuid::new_v4().simple())
}

fn durable_name() -> String {
    format!("worker_{}", Uuid::new_v4().simple())
}

fn user_registered(id: &str) -> Event {
    Event::new(NewEvent {
        aggregate_type: "User",
        aggregate_id: id,
        sequence: 1,
        event_type: "UserRegistered",
        payload: json!({
            "id": id,
            "name": "Ada",
            "email": "ada@example.test",
            "password_hash": "$argon2$test"
        }),
    })
    .with_audit(AuditMetadata::test_default())
}

#[derive(Clone)]
struct Register {
    name: String,
}

impl Command for Register {
    fn aggregate_id(&self) -> &str {
        "c1"
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Customer {
    version: i64,
}

#[async_trait::async_trait]
impl Aggregate for Customer {
    type Command = Register;
    type Event = ();
    type Error = std::io::Error;
    fn aggregate_type() -> &'static str {
        "Customer"
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn handle(&self, command: Register) -> Result<Vec<Event>, std::io::Error> {
        Ok(vec![Event::new(NewEvent {
            aggregate_type: "Customer",
            aggregate_id: "c1",
            sequence: self.version + 1,
            event_type: "Registered",
            payload: json!({ "plan": "basic", "name": command.name }),
        })])
    }
    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
    }
    fn forgettable(_: &Event) -> Option<Forgettable> {
        Some(Forgettable::new("p1", ["name"]))
    }
}

/// JetStream gets the markers only, in every part of the message and in every file it writes. A
/// consumer asks the application for the values, and gets "erased" once the person was erased.
#[tokio::test]
async fn published_payload_has_only_markers() -> TestResult {
    let Some(server) = start_nats().await? else {
        return Ok(());
    };
    let stream = stream_name();
    let store = InMemoryEventStore::new().with_forgettable_payloads(true);
    let bus = CommandBus::<Customer>::new(
        Box::new(store.clone()),
        Box::new(NatsEventBus::new(&server.url, &stream).await?),
    );
    let secret = "Zyxgard-the-recognizable";
    let command = Register {
        name: secret.to_string(),
    };
    bus.dispatch(command, CommandContext::system()).await?;

    let consumer = pull_consumer(&server.url, &stream, &durable_name()).await?;
    let message = next_message(&consumer).await?;
    message.ack().await?;
    let text = format!(
        "{} {:?} {}",
        message.subject,
        message.headers,
        String::from_utf8(message.payload.to_vec())?
    );
    assert!(!text.contains(secret), "{text}");
    let delivered: Event = serde_json::from_slice(&message.payload)?;
    assert_eq!(
        delivered.payload["name"],
        json!({ "$arc_personal": "stored" })
    );
    assert_eq!(delivered.payload["plan"], "basic");

    let mut read = [delivered.clone()];
    personal::load(&store, &mut read).await?;
    assert_eq!(read[0].payload, json!({ "plan": "basic", "name": secret }));
    bus.erase_subject("p1").await?;
    let mut read = [delivered];
    personal::load(&store, &mut read).await?;
    assert_eq!(
        read[0].payload["name"],
        json!({ "$arc_personal": "erased" })
    );

    let files = std::process::Command::new("grep")
        .args(["-r", "-l", "-a", secret])
        .arg(&server.store_dir)
        .output()?;
    assert!(files.stdout.is_empty(), "{files:?}");
    let files = std::process::Command::new("grep")
        .args(["-r", "-l", "-a", "arc_personal"])
        .arg(&server.store_dir)
        .output()?;
    assert!(
        !files.stdout.is_empty(),
        "the search looks in the right place"
    );
    Ok(())
}

async fn pull_consumer(
    url: &str,
    stream_name: &str,
    durable_name: &str,
) -> Result<consumer::PullConsumer, Box<dyn Error + Send + Sync>> {
    pull_consumer_for_subject(url, stream_name, durable_name, "events.>").await
}

async fn pull_consumer_for_subject(
    url: &str,
    stream_name: &str,
    durable_name: &str,
    filter_subject: &str,
) -> Result<consumer::PullConsumer, Box<dyn Error + Send + Sync>> {
    let client = async_nats::connect(url).await?;
    let jetstream = jetstream::new(client);
    let stream = jetstream.get_stream(stream_name).await?;
    Ok(stream
        .get_or_create_consumer(
            durable_name,
            consumer::pull::Config {
                durable_name: Some(durable_name.to_string()),
                filter_subject: filter_subject.to_string(),
                ack_policy: AckPolicy::Explicit,
                deliver_policy: DeliverPolicy::All,
                ack_wait: Duration::from_secs(2),
                replay_policy: ReplayPolicy::Instant,
                ..Default::default()
            },
        )
        .await?)
}

async fn next_message(
    consumer: &consumer::PullConsumer,
) -> Result<async_nats::jetstream::Message, Box<dyn Error + Send + Sync>> {
    let mut batch = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_secs(2))
        .messages()
        .await?;

    let delivery = timeout(Duration::from_secs(3), batch.next())
        .await?
        .ok_or("expected a JetStream message")?;

    delivery
}

#[tokio::test]
async fn publish_consume_roundtrip_over_jetstream() -> TestResult {
    let Some(server) = start_nats().await? else {
        return Ok(());
    };
    let stream = stream_name();
    let bus = NatsEventBus::new(&server.url, &stream).await?;
    let event = user_registered("user-roundtrip");

    bus.publish(vec![event.clone()]).await?;

    let consumer = pull_consumer(&server.url, &stream, &durable_name()).await?;
    let message = next_message(&consumer).await?;
    let delivered = serde_json::from_slice::<Event>(&message.payload)?;
    message.ack().await?;

    assert_eq!(delivered.event_id, event.event_id);
    assert_eq!(delivered.aggregate_type, "User");
    assert_eq!(delivered.event_type, "UserRegistered");
    assert_eq!(message.subject.as_str(), "events.user.user_registered");
    Ok(())
}

#[tokio::test]
async fn stream_and_consumer_creation_are_idempotent() -> TestResult {
    let Some(server) = start_nats().await? else {
        return Ok(());
    };
    let stream = stream_name();

    let first = NatsEventBus::new(&server.url, &stream).await?;
    let second = NatsEventBus::new(&server.url, &stream).await?;
    assert_eq!(first.stream(), stream);
    assert_eq!(second.stream(), stream);

    let durable = durable_name();
    let mut first_consumer = pull_consumer(&server.url, &stream, &durable).await?;
    let mut second_consumer = pull_consumer(&server.url, &stream, &durable).await?;

    assert_eq!(first_consumer.info().await?.name, durable);
    assert_eq!(second_consumer.info().await?.name, durable);
    Ok(())
}

#[tokio::test]
async fn dlq_stream_is_created_for_failed_handler_persistence() -> TestResult {
    let Some(server) = start_nats().await? else {
        return Ok(());
    };
    let stream = stream_name();
    let _bus = NatsEventBus::new(&server.url, &stream).await?;

    let client = async_nats::connect(&server.url).await?;
    let jetstream = jetstream::new(client);
    let mut dlq_stream = jetstream.get_stream(DLQ_STREAM).await?;
    let dlq_info = dlq_stream.info().await?;
    assert_eq!(dlq_info.config.subjects, vec!["dlq.>".to_string()]);

    let payload = serde_json::to_vec(&json!({
        "event_id": Uuid::new_v4(),
        "event_type": "UserRegistered",
        "x_arc_dlq": {
            "handler": "welcome-email",
            "reason": "delivery_failed_after_retries",
            "original_subject": "events.user.user_registered"
        }
    }))?;
    let ack = jetstream
        .publish("dlq.welcome-email.userregistered", payload.into())
        .await?;
    ack.await?;

    let consumer =
        pull_consumer_for_subject(&server.url, DLQ_STREAM, &durable_name(), "dlq.>").await?;
    let message = next_message(&consumer).await?;
    let delivered = serde_json::from_slice::<serde_json::Value>(&message.payload)?;
    message.ack().await?;

    assert_eq!(message.subject.as_str(), "dlq.welcome-email.userregistered");
    assert_eq!(delivered["x_arc_dlq"]["handler"], "welcome-email");
    Ok(())
}

#[tokio::test]
async fn nak_causes_redelivery_until_ack() -> TestResult {
    let Some(server) = start_nats().await? else {
        return Ok(());
    };
    let stream = stream_name();
    let bus = NatsEventBus::new(&server.url, &stream).await?;
    let event = user_registered("user-redelivery");
    bus.publish(vec![event.clone()]).await?;

    let consumer = pull_consumer(&server.url, &stream, &durable_name()).await?;
    let first = next_message(&consumer).await?;
    let first_event = serde_json::from_slice::<Event>(&first.payload)?;
    first.ack_with(AckKind::Nak(None)).await?;

    let second = next_message(&consumer).await?;
    let second_event = serde_json::from_slice::<Event>(&second.payload)?;
    second.ack().await?;

    assert_eq!(first_event.event_id, event.event_id);
    assert_eq!(second_event.event_id, event.event_id);
    Ok(())
}
