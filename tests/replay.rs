use std::{
    process::{Child, Command, Stdio},
    time::Duration,
};

use cqrs_es::{
    doc::{MyAggregate, MyQuery},
    persist::{PersistedEventRepository, QueryReplay, ReplayStream},
};
use nats_es::event_repository::{NatsEventStore, NatsEventStoreOptions, NatsSerializedEvent};
use serde_json::json;
use uuid::Uuid;

struct Server {
    child: Child,
    dir: std::path::PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn collect(mut stream: ReplayStream) -> Vec<(String, usize)> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut events = Vec::new();
        while let Some(event) = stream.next::<MyAggregate>(&[]).await {
            let event = event.unwrap();
            events.push((event.aggregate_id, event.sequence));
        }
        events
    })
    .await
    .expect("replay must finish")
}

#[tokio::test]
async fn replay_is_finite_independent_and_reports_invalid_events() {
    // A private server and storage directory avoid modifying the project's shared NATS state.
    let dir = std::env::temp_dir().join(format!("nats-replay-{}", Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let config = dir.join("nats.conf");
    std::fs::write(
        &config,
        format!(
            "listen: 127.0.0.1:-1\njetstream {{ store_dir: '{}', domain: leaf }}\n",
            dir.display()
        ),
    )
    .unwrap();
    let child = Command::new("nats-server")
        .arg("-c")
        .arg(config)
        .arg("--ports_file_dir")
        .arg(&dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("nats-server is required");
    let mut server = Server { child, dir };
    let ports_file = server
        .dir
        .join(format!("nats-server_{}.ports", server.child.id()));
    let client = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            assert!(
                server.child.try_wait().unwrap().is_none(),
                "private NATS server exited"
            );
            if let Ok(content) = std::fs::read(&ports_file)
                && let Ok(ports) = serde_json::from_slice::<serde_json::Value>(&content)
                && let Some(address) = ports["nats"][0].as_str()
                && let Ok(client) = async_nats::connect(address).await
            {
                break client;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("private NATS server did not start");
    let js = async_nats::jetstream::with_domain(client.clone(), "leaf");
    let repo = NatsEventStore::new(
        client,
        NatsEventStoreOptions {
            stream_name: "replay".into(),
            aggregate_types: vec!["events.>".into()],
            replicas: 1,
            domain: "leaf".into(),
        },
    )
    .await
    .unwrap();

    assert!(
        collect(repo.stream_events::<MyAggregate>("missing").await.unwrap())
            .await
            .is_empty()
    );
    assert!(
        collect(repo.stream_all_events::<MyAggregate>().await.unwrap())
            .await
            .is_empty()
    );
    for (id, seq) in [("a", 1), ("a", 2), ("b", 1)] {
        let event = NatsSerializedEvent {
            aggregate_id: id.into(),
            sequence: seq,
            aggregate_type: "MyAggregate".into(),
            event_type: "SomethingWasDone".into(),
            event_version: "0.1.0".into(),
            payload: json!("SomethingWasDone"),
            metadata: json!({}),
        };
        js.publish(
            format!("events.MyAggregate.{id}"),
            serde_json::to_vec(&event).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    }
    let first = repo.stream_events::<MyAggregate>("a").await.unwrap();
    let second = repo.stream_events::<MyAggregate>("a").await.unwrap();
    let all = repo.stream_all_events::<MyAggregate>().await.unwrap();
    let late = NatsSerializedEvent {
        aggregate_id: "a".into(),
        sequence: 3,
        aggregate_type: "MyAggregate".into(),
        event_type: "SomethingWasDone".into(),
        event_version: "0.1.0".into(),
        payload: json!("SomethingWasDone"),
        metadata: json!({}),
    };
    js.publish(
        "events.MyAggregate.a",
        serde_json::to_vec(&late).unwrap().into(),
    )
    .await
    .unwrap()
    .await
    .unwrap();
    let (first, second, all) = tokio::join!(collect(first), collect(second), collect(all));
    assert_eq!(first, vec![("a".into(), 1), ("a".into(), 2)]);
    assert_eq!(first, second);
    assert_eq!(all, vec![("a".into(), 1), ("a".into(), 2), ("b".into(), 1)]);
    let replay = QueryReplay::<_, _, MyAggregate>::new(repo.clone(), MyQuery);
    tokio::time::timeout(Duration::from_secs(5), replay.replay("a"))
        .await
        .unwrap()
        .unwrap();

    js.publish("events.MyAggregate.bad", "not-json".into())
        .await
        .unwrap()
        .await
        .unwrap();
    let mut bad = repo.stream_events::<MyAggregate>("bad").await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), bad.next::<MyAggregate>(&[]))
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(bad.next::<MyAggregate>(&[]).await.is_none());
    let mut all = repo.stream_all_events::<MyAggregate>().await.unwrap();
    for _ in 0..4 {
        assert!(all.next::<MyAggregate>(&[]).await.unwrap().is_ok());
    }
    assert!(all.next::<MyAggregate>(&[]).await.unwrap().is_err());
    assert!(all.next::<MyAggregate>(&[]).await.is_none());
}
