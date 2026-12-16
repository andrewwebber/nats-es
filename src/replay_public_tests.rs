//! Deterministic public replay tests against isolated JetStream servers.
use super::{NatsEventStore, NatsEventStoreOptions, tests::register_gate};
use cqrs_es::{
    doc::{MyAggregate, MyEvents, MyQuery},
    persist::{PersistedEventRepository, PersistenceError, QueryReplay, SerializedEvent},
};
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

#[path = "../tests/support/server.rs"]
pub(super) mod server;
use server::Server;

// A successful protocol response is required: an ended stream listing can hide errors.
async fn assert_empty(client: &async_nats::Client) {
    let response = tokio::time::timeout(
        Duration::from_secs(3),
        client.request("$JS.leaf.API.STREAM.NAMES", "{}".into()),
    )
    .await
    .unwrap()
    .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&response.payload).unwrap();
    assert!(body.get("error").is_none(), "{body}");
    assert_eq!(
        body["type"],
        "io.nats.jetstream.api.v1.stream_names_response"
    );
    assert_eq!(body["total"], 0);
}

async fn assert_inventory(client: &async_nats::Client, name: &str) {
    let response = tokio::time::timeout(
        Duration::from_secs(3),
        client.request("$JS.leaf.API.STREAM.NAMES", "{}".into()),
    )
    .await
    .unwrap()
    .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&response.payload).unwrap();
    assert!(body.get("error").is_none(), "{body}");
    assert_eq!(
        body["type"],
        "io.nats.jetstream.api.v1.stream_names_response"
    );
    assert_eq!(body["total"], 1);
    assert_eq!(body["streams"], json!([name]));
}

#[tokio::test]
async fn readiness_rejects_wrong_identity_then_cleans_up_and_retries() {
    let (mut control, client) = Server::start().connect().await;
    let sentinel = format!("sentinel_{}", Uuid::new_v4().simple());
    async_nats::jetstream::with_domain(client.clone(), "leaf")
        .create_stream(async_nats::jetstream::stream::Config {
            name: sentinel.clone(),
            subjects: vec![format!("{sentinel}.>")],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_inventory(&client, &sentinel).await;
    let mut attempt = Server::start();
    let attempt_dir = attempt.dir.clone();
    let attempt_pid = attempt.pid();
    let expected = attempt.name.clone();
    assert_ne!(expected, control.name);
    attempt.redirect_to(&control).await;
    // Normal readiness still expects the real attempt child, not a fabricated name.
    let error = match attempt.connect_as(&expected).await {
        Err(error) => error,
        Ok(_) => panic!("wrong peer accepted"),
    };
    assert_eq!(error, format!("wrong server identity: {}", control.name));
    assert!(!attempt_dir.exists());
    assert!(!std::path::Path::new(&format!("/proc/{attempt_pid}")).exists());
    assert!(control.dir.exists());
    assert!(control.is_running());
    assert_inventory(&client, &sentinel).await;

    let retry = Server::start();
    assert_ne!(retry.name, expected);
    assert_ne!(retry.name, control.name);
    let retry_dir = retry.dir.clone();
    let (retry, retry_client) = retry.connect().await;
    assert_empty(&retry_client).await;
    drop(retry);
    assert!(!retry_dir.exists());
    assert!(control.is_running());
    assert_inventory(&client, &sentinel).await;
}

#[tokio::test]
async fn startup_failure_cleans_only_attempt_and_fresh_retry_succeeds() {
    let (control, client) = Server::start().connect().await;
    assert_empty(&client).await;
    let dir = std::env::temp_dir().join(format!("nats-replay-{}", Uuid::new_v4().simple()));
    assert!(Server::try_start(dir.clone(), "/nonexistent/nats-server", false).is_err());
    assert!(!dir.exists());
    let dir = std::env::temp_dir().join(format!("nats-replay-{}", Uuid::new_v4().simple()));
    let failed = Server::try_start(dir.clone(), "nats-server", true).unwrap();
    let failed_name = failed.name.clone();
    let pid = failed.pid();
    assert!(failed.connect_as(&failed_name).await.is_err());
    assert!(!dir.exists());
    assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    assert!(control.dir.exists());
    assert_empty(&client).await;
    let retry = Server::start();
    assert_ne!(retry.name, failed_name);
    let (retry, retry_client) = retry.connect().await;
    assert_empty(&retry_client).await;
    drop(retry);
    assert_empty(&client).await;
}

struct Fixture {
    _server: Server,
    repo: NatsEventStore,
    stream: async_nats::jetstream::stream::Stream,
    name: String,
}
impl Fixture {
    async fn new() -> Self {
        let (_server, client) = Server::start().connect().await;
        let name = format!("replay_{}", Uuid::new_v4().simple());
        let repo = NatsEventStore::new(
            client.clone(),
            NatsEventStoreOptions {
                stream_name: name.clone(),
                aggregate_types: vec!["events.>".into()],
                replicas: 1,
                domain: "leaf".into(),
            },
        )
        .await
        .unwrap();
        let stream = async_nats::jetstream::with_domain(client, "leaf")
            .get_stream(&name)
            .await
            .unwrap();
        Self {
            _server,
            repo,
            stream,
            name,
        }
    }
    async fn append(&self, sequence: usize) {
        let event = SerializedEvent::new(
            "one".into(),
            sequence,
            "MyAggregate".into(),
            "SomethingWasDone".into(),
            "0.1.0".into(),
            json!(MyEvents::SomethingWasDone),
            json!({}),
        );
        self.repo
            .persist::<MyAggregate>(&[event], None)
            .await
            .unwrap();
    }
}

fn assert_timeout(error: PersistenceError) {
    match error {
        PersistenceError::ConnectionError(error) => assert!(
            error
                .downcast_ref::<tokio::time::error::Elapsed>()
                .is_some(),
            "expected timeout, got {error}"
        ),
        other => panic!("expected timeout, got {other}"),
    }
}

#[tokio::test]
async fn public_replays_withheld_backlog_and_query_handlers() {
    for all in [false, true] {
        // Each direct and QueryReplay invocation has its own server and backlog.
        for query in [false, true] {
            let fixture = Fixture::new().await;
            fixture.append(1).await;
            let (count, resume) = register_gate(fixture.name.clone());
            let repo = fixture.repo.clone();
            if query {
                let errors = Arc::new(Mutex::new(Vec::new()));
                let reported = errors.clone();
                let task = tokio::spawn(async move {
                    let mut replay = QueryReplay::<_, _, MyAggregate>::new(repo, MyQuery);
                    replay.use_error_handler(Box::new(move |error| {
                        reported.lock().unwrap().push(error)
                    }));
                    if all {
                        replay.replay_all().await
                    } else {
                        replay.replay("one").await
                    }
                });
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(3), count)
                        .await
                        .unwrap()
                        .unwrap(),
                    1
                );
                fixture.stream.purge().await.unwrap();
                resume.send(()).unwrap();
                tokio::time::timeout(Duration::from_secs(5), task)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let mut errors = errors.lock().unwrap();
                assert_eq!(errors.len(), 1);
                assert_timeout(errors.pop().unwrap());
            } else {
                let task = tokio::spawn(async move {
                    if all {
                        repo.stream_all_events::<MyAggregate>().await
                    } else {
                        repo.stream_events::<MyAggregate>("one").await
                    }
                });
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(3), count)
                        .await
                        .unwrap()
                        .unwrap(),
                    1
                );
                fixture.stream.purge().await.unwrap();
                resume.send(()).unwrap();
                let mut replay = tokio::time::timeout(Duration::from_secs(3), task)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let error =
                    tokio::time::timeout(Duration::from_secs(5), replay.next::<MyAggregate>(&[]))
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap_err();
                assert_timeout(error);
                assert!(
                    tokio::time::timeout(Duration::from_secs(2), replay.next::<MyAggregate>(&[]))
                        .await
                        .unwrap()
                        .is_none()
                );
            }
        }
    }
}

#[tokio::test]
async fn public_replays_exclude_append_after_initial_count() {
    for all in [false, true] {
        let fixture = Fixture::new().await;
        fixture.append(1).await;
        let (count, resume) = register_gate(fixture.name.clone());
        let repo = fixture.repo.clone();
        let task = tokio::spawn(async move {
            if all {
                repo.stream_all_events::<MyAggregate>().await
            } else {
                repo.stream_events::<MyAggregate>("one").await
            }
        });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), count)
                .await
                .unwrap()
                .unwrap(),
            1
        );
        fixture.append(2).await;
        resume.send(()).unwrap();
        let mut replay = tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            assert_eq!(
                replay
                    .next::<MyAggregate>(&[])
                    .await
                    .unwrap()
                    .unwrap()
                    .sequence,
                1
            );
            assert!(replay.next::<MyAggregate>(&[]).await.is_none());
        })
        .await
        .unwrap();
    }
}
