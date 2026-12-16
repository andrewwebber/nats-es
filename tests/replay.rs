use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use cqrs_es::{
    doc::{MyAggregate, MyEvents, MyQuery},
    persist::{PersistedEventRepository, QueryReplay, SerializedEvent},
};
use nats_es::event_repository::{NatsEventStore, NatsEventStoreOptions};
use serde_json::json;
use uuid::Uuid;

#[path = "support/server.rs"]
mod server;
use server::Server;

#[tokio::test]
async fn replay_finishes_at_initial_backlog_and_surfaces_bad_events() {
    let (_server, client) = Server::start().connect().await;
    let repo = NatsEventStore::new(
        client.clone(),
        NatsEventStoreOptions {
            stream_name: format!("replay_{}", Uuid::new_v4().simple()),
            aggregate_types: vec!["events.>".into()],
            replicas: 1,
            domain: "leaf".into(),
        },
    )
    .await
    .unwrap();
    let mut empty = repo.stream_events::<MyAggregate>("missing").await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), empty.next::<MyAggregate>(&[]))
            .await
            .unwrap()
            .is_none()
    );
    let mut empty_all = repo.stream_all_events::<MyAggregate>().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), empty_all.next::<MyAggregate>(&[]))
            .await
            .unwrap()
            .is_none()
    );
    let event = |id: &str, sequence| {
        SerializedEvent::new(
            id.into(),
            sequence,
            "MyAggregate".into(),
            "SomethingWasDone".into(),
            "0.1.0".into(),
            json!(MyEvents::SomethingWasDone),
            json!({}),
        )
    };
    repo.persist::<MyAggregate>(&[event("one", 1), event("one", 2)], None)
        .await
        .unwrap();
    repo.persist::<MyAggregate>(&[event("two", 1)], None)
        .await
        .unwrap();
    let mut single = repo.stream_events::<MyAggregate>("one").await.unwrap();
    let mut all = repo.stream_all_events::<MyAggregate>().await.unwrap();
    // Events committed after consumer creation are not part of either replay.
    repo.persist::<MyAggregate>(&[event("one", 3)], None)
        .await
        .unwrap();
    for sequence in 1..=2 {
        let e = tokio::time::timeout(Duration::from_secs(3), single.next::<MyAggregate>(&[]))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!((e.aggregate_id.as_str(), e.sequence), ("one", sequence));
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(3), single.next::<MyAggregate>(&[]))
            .await
            .unwrap()
            .is_none()
    );
    let mut received = vec![];
    while let Some(event) =
        tokio::time::timeout(Duration::from_secs(3), all.next::<MyAggregate>(&[]))
            .await
            .unwrap()
    {
        let event = event.unwrap();
        received.push((event.aggregate_id, event.sequence));
    }
    assert_eq!(
        received,
        vec![("one".into(), 1), ("one".into(), 2), ("two".into(), 1)]
    );
    // A new consumer must replay from the beginning, independently of prior consumers.
    let mut replay = QueryReplay::<_, _, MyAggregate>::new(repo.clone(), MyQuery);
    tokio::time::timeout(Duration::from_secs(3), replay.replay("missing"))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), replay.replay("one"))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), replay.replay_all())
        .await
        .unwrap()
        .unwrap();
    let errors = Arc::new(AtomicUsize::new(0));
    let reported = errors.clone();
    replay.use_error_handler(Box::new(move |_| {
        reported.fetch_add(1, Ordering::SeqCst);
    }));
    let js = async_nats::jetstream::with_domain(client, "leaf");
    js.publish("events.MyAggregate.broken", "invalid json".into())
        .await
        .unwrap()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), replay.replay("broken"))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), replay.replay_all())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errors.load(Ordering::SeqCst), 2);
    let mut broken_all = repo.stream_all_events::<MyAggregate>().await.unwrap();
    for _ in 0..4 {
        assert!(
            tokio::time::timeout(Duration::from_secs(3), broken_all.next::<MyAggregate>(&[]))
                .await
                .unwrap()
                .unwrap()
                .is_ok()
        );
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(3), broken_all.next::<MyAggregate>(&[]))
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(3), broken_all.next::<MyAggregate>(&[]))
            .await
            .unwrap()
            .is_none()
    );
    let mut broken = repo.stream_events::<MyAggregate>("broken").await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(3), broken.next::<MyAggregate>(&[]))
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(3), broken.next::<MyAggregate>(&[]))
            .await
            .unwrap()
            .is_none()
    );
}
