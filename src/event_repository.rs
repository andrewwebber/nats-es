use std::{collections::BTreeMap, time::Duration};

use async_nats::{
    Client,
    jetstream::{
        consumer::pull,
        context::CreateStreamError,
        message::{PublishMessage, StreamMessage},
        response::Response,
        stream::{Config, DirectGetErrorKind},
    },
};
use cqrs_es::{
    Aggregate,
    persist::{
        PersistedEventRepository, PersistenceError, ReplayFeed, ReplayStream, SerializedEvent,
        SerializedSnapshot,
    },
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::{debug, info, warn};

/// Omits default-valued fields in JetStream stream-info serialization.
fn is_default<T: Default + Eq>(t: &T) -> bool {
    t == &T::default()
}

/// Relevant fields in a JetStream stream-info response.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Info {
    /// Response type discriminator.
    #[serde(rename = "type")]
    ty: String,
    /// Subject counts in the stream.
    state: State,
}

/// Per-subject stream counts returned by JetStream.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct State {
    /// Number of subjects in the response.
    #[serde(default, skip_serializing_if = "is_default")]
    pub num_subjects: usize,
    /// Message count keyed by subject.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub subjects: BTreeMap<String, usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NatsSerializedEvent {
    /// The id of the aggregate instance.
    pub aggregate_id: String,
    /// The sequence number of the event for this aggregate instance.
    pub sequence: usize,
    /// The type of aggregate the event applies to.
    pub aggregate_type: String,
    /// The type of event that is serialized.
    pub event_type: String,
    /// The version of event that is serialized.
    pub event_version: String,
    /// The serialized domain event.
    pub payload: Value,
    /// Additional metadata, serialized from a HashMap<String,String>.
    pub metadata: Value,
}

impl From<SerializedEvent> for NatsSerializedEvent {
    fn from(
        SerializedEvent {
            aggregate_id,
            sequence,
            aggregate_type,
            event_type,
            event_version,
            payload,
            metadata,
        }: SerializedEvent,
    ) -> Self {
        Self {
            aggregate_id,
            sequence,
            aggregate_type,
            event_type,
            event_version,
            payload,
            metadata,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NatsEventStoreOptions {
    pub stream_name: String,
    pub aggregate_types: Vec<String>,
    pub replicas: usize,
    pub domain: String,
}

#[derive(Debug, Clone)]
pub struct NatsEventStore {
    /// Client used to access JetStream.
    client: Client,
    /// Stream and domain configuration.
    options: NatsEventStoreOptions,
}

impl NatsEventStore {
    pub async fn new(
        client: Client,
        options: NatsEventStoreOptions,
    ) -> Result<Self, CreateStreamError> {
        let jetstream = async_nats::jetstream::with_domain(client.clone(), &options.domain);
        jetstream
            .get_or_create_stream(Config {
                name: options.stream_name.to_owned(),
                subjects: options.aggregate_types.to_owned(),
                num_replicas: options.replicas,
                ..Default::default()
            })
            .await?;

        Ok(Self { client, options })
    }
}

impl PersistedEventRepository for NatsEventStore {
    /// Returns all events for a single aggregate instance.
    async fn get_events<A: Aggregate>(
        &self,
        aggregate_id: &str,
    ) -> Result<Vec<SerializedEvent>, PersistenceError> {
        info!("get events {aggregate_id}");

        let mut results = Vec::new();

        let jetstream =
            async_nats::jetstream::with_domain(self.client.clone(), &self.options.domain);

        let filter_subject = format!("events.{}.{aggregate_id}", A::TYPE);
        debug!("looking for subject '{filter_subject}'",);
        let response: Response<Info> = jetstream
            .request(
                format!("STREAM.INFO.{}", self.options.stream_name),
                &json!( {"offset":0,"subjects_filter":">"}),
            )
            .await
            .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;
        let info = match response {
            Response::Err { error } => Err(PersistenceError::ConnectionError(Box::new(error)))?,
            Response::Ok(r) => r,
        };

        let found = info.state.subjects.get(&filter_subject);
        let stream = jetstream
            .get_stream(&self.options.stream_name)
            .await
            .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;

        if found.is_some() {
            let consumer = stream
                .create_consumer(pull::OrderedConfig {
                    deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
                    replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                    filter_subject,
                    ..Default::default()
                })
                .await
                .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;

            let mut pending = consumer.cached_info().num_pending;
            debug!("retrieving {pending} messages for '{aggregate_id}'");

            let mut messages = consumer
                .messages()
                .await
                .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;

            debug!("looping over messages for '{aggregate_id}'");
            while let Some(Ok(message)) =
                tokio::time::timeout(Duration::from_secs(1), messages.next())
                    .await
                    .map_err(|e| {
                        warn!("{e}");
                        PersistenceError::OptimisticLockError
                    })?
            {
                let NatsSerializedEvent {
                    aggregate_id,
                    sequence,
                    aggregate_type,
                    event_type,
                    event_version,
                    payload,
                    metadata,
                } = serde_json::from_slice(&message.payload)?;
                let event = SerializedEvent::new(
                    aggregate_id,
                    sequence,
                    aggregate_type,
                    event_type,
                    event_version,
                    payload,
                    metadata,
                );
                results.push(event);

                message
                    .ack()
                    .await
                    .map_err(PersistenceError::UnknownError)?;
                pending -= 1;
                if pending == 0 {
                    break;
                }
            }
        }

        Ok(results)
    }

    /// Returns the last events for a single aggregate instance.
    async fn get_last_events<A: Aggregate>(
        &self,
        aggregate_id: &str,
        last_sequence: usize,
    ) -> Result<Vec<SerializedEvent>, PersistenceError> {
        info!("get last events {aggregate_id}");
        let mut results = Vec::new();
        let jetstream =
            async_nats::jetstream::with_domain(self.client.clone(), &self.options.domain);

        let stream = jetstream
            .get_stream(&self.options.stream_name)
            .await
            .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;

        let filter_subject = format!("events.{aggregate_id}");
        debug!("looking for subject '{filter_subject}'",);
        let found = match stream.direct_get_first_for_subject(&filter_subject).await {
            Ok(_) => true,
            Err(e) => match e.kind() {
                DirectGetErrorKind::NotFound | DirectGetErrorKind::InvalidSubject => false,
                _ => Err(PersistenceError::ConnectionError(Box::new(e)))?,
            },
        };

        if found {
            let consumer = stream
                .create_consumer(pull::OrderedConfig {
                    filter_subject,
                    ..Default::default()
                })
                .await
                .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;

            let mut messages = consumer
                .messages()
                .await
                .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;

            while let Some(Ok(message)) = messages.next().await {
                let NatsSerializedEvent {
                    aggregate_id,
                    sequence,
                    aggregate_type,
                    event_type,
                    event_version,
                    payload,
                    metadata,
                } = serde_json::from_slice(&message.payload)?;
                if sequence > last_sequence {
                    results.push(SerializedEvent::new(
                        aggregate_id,
                        sequence,
                        aggregate_type,
                        event_type,
                        event_version,
                        payload,
                        metadata,
                    ));
                }

                message
                    .ack()
                    .await
                    .map_err(PersistenceError::UnknownError)?;
            }
        }

        Ok(results)
    }

    /// Returns the current snapshot for an aggregate instance.
    async fn get_snapshot<A: Aggregate>(
        &self,
        _aggregate_id: &str,
    ) -> Result<Option<SerializedSnapshot>, PersistenceError> {
        debug!("get_snapshot");
        Ok(None)
    }

    /// Commits the updated aggregate and accompanying events.
    async fn persist<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        _snapshot_update: Option<(String, Value, usize)>,
    ) -> Result<(), PersistenceError> {
        info!("persist events - {events:#?}");
        if events.is_empty() {
            return Ok(());
        }

        let jetstream =
            async_nats::jetstream::with_domain(self.client.clone(), &self.options.domain);

        let filter_subject = format!(
            "events.{}.{}",
            events[0].aggregate_type, events[0].aggregate_id
        );

        let response: Response<Info> = jetstream
            .request(
                format!("STREAM.INFO.{}", self.options.stream_name),
                &json!( {"offset":0,"subjects_filter":">"}),
            )
            .await
            .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;

        let info = match response {
            Response::Err { error } => Err(PersistenceError::ConnectionError(Box::new(error)))?,
            Response::Ok(r) => r,
        };

        let mut expected_last_subject_sequence = None;
        let found = info.state.subjects.get(&filter_subject);
        if found.is_some() {
            let raw_message = jetstream
                .get_stream(&self.options.stream_name)
                .await
                .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?
                .get_last_raw_message_by_subject(&filter_subject)
                .await
                .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;
            expected_last_subject_sequence = Some(raw_message.sequence);

            let StreamMessage { headers, .. } = raw_message;

            match headers.get("event_sequence") {
                Some(event_sequence) => {
                    let sequence = events[0].sequence;
                    let event_sequence: usize = event_sequence
                        .to_string()
                        .parse()
                        .map_err(|_| PersistenceError::OptimisticLockError)?;

                    debug!("comparing last event sequence '{event_sequence} with '{sequence}'");
                    if event_sequence >= events[0].sequence {
                        warn!(
                            "found last event sequence '{event_sequence}' but it is newer than ours '{}'",
                            events[0].sequence
                        );
                    }
                }
                None => Err(PersistenceError::OptimisticLockError)?,
            };
        }

        for event in events.iter().cloned() {
            let event_sequence = event.sequence;
            let event_type = event.event_type.to_owned();

            let nats_event: NatsSerializedEvent = event.into();

            let nats_event = serde_json::to_vec_pretty(&nats_event)?;

            let mut publish = PublishMessage::build()
                .payload(nats_event.into())
                .header("event_sequence", format!("{event_sequence}").as_str())
                .header("event_type", event_type.as_str());

            if let Some(s) = expected_last_subject_sequence {
                publish = publish.expected_last_subject_sequence(s);
            }

            let ack = jetstream
                .send_publish(filter_subject.to_owned(), publish)
                .await
                .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?
                .await
                .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;
            expected_last_subject_sequence = Some(ack.sequence);
        }

        Ok(())
    }

    /// Streams the initial backlog for a single aggregate instance.
    async fn stream_events<A: Aggregate>(
        &self,
        aggregate_id: &str,
    ) -> Result<ReplayStream, PersistenceError> {
        let jetstream =
            async_nats::jetstream::with_domain(self.client.clone(), &self.options.domain);
        let stream = jetstream
            .get_stream(&self.options.stream_name)
            .await
            .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;
        let consumer = stream
            .create_consumer(pull::OrderedConfig {
                filter_subject: format!("events.{}.{}", A::TYPE, aggregate_id),
                ..Default::default()
            })
            .await
            .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;
        #[cfg(test)]
        tests::pause_after_count(
            &self.options.stream_name,
            consumer.cached_info().num_pending,
        )
        .await;
        replay_backlog(consumer).await
    }

    /// Streams the initial backlog across the configured stream.
    async fn stream_all_events<A: Aggregate>(&self) -> Result<ReplayStream, PersistenceError> {
        let jetstream =
            async_nats::jetstream::with_domain(self.client.clone(), &self.options.domain);
        let stream = jetstream
            .get_stream(&self.options.stream_name)
            .await
            .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;
        let consumer = stream
            .create_consumer(pull::OrderedConfig {
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ..Default::default()
            })
            .await
            .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;
        #[cfg(test)]
        tests::pause_after_count(
            &self.options.stream_name,
            consumer.cached_info().num_pending,
        )
        .await;
        replay_backlog(consumer).await
    }
}

/// Maximum time to wait for the next backlog message, excluding downstream processing.
const REPLAY_IDLE_TIMEOUT: Duration = Duration::from_secs(1);

/// Wait for one item, treating an incomplete or stalled stream as a replay failure.
async fn next_replay_item<S: futures::Stream + Unpin>(
    messages: &mut S,
    timeout: Duration,
) -> Result<S::Item, PersistenceError> {
    match tokio::time::timeout(timeout, messages.next()).await {
        Ok(Some(item)) => Ok(item),
        Ok(None) => Err(PersistenceError::ConnectionError(Box::new(
            std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "replay stream ended before the initial backlog was delivered",
            ),
        ))),
        Err(error) => Err(PersistenceError::ConnectionError(Box::new(error))),
    }
}

/// Deliver exactly the consumer creation backlog; surface errors rather than partial success.
async fn replay_backlog(
    consumer: async_nats::jetstream::consumer::Consumer<pull::OrderedConfig>,
) -> Result<ReplayStream, PersistenceError> {
    let pending = consumer.cached_info().num_pending;
    let (feed, stream) = ReplayStream::new(1000);
    if pending == 0 {
        return Ok(stream);
    }
    let messages = consumer
        .messages()
        .await
        .map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?
        .then(|message| async move {
            let message = message.map_err(|e| PersistenceError::ConnectionError(Box::new(e)))?;
            let event: NatsSerializedEvent = serde_json::from_slice(&message.payload)?;
            message
                .ack()
                .await
                .map_err(PersistenceError::UnknownError)?;
            Ok(SerializedEvent::new(
                event.aggregate_id,
                event.sequence,
                event.aggregate_type,
                event.event_type,
                event.event_version,
                event.payload,
                event.metadata,
            ))
        });
    tokio::spawn(forward_replay(feed, messages, pending, REPLAY_IDLE_TIMEOUT));
    Ok(stream)
}

/// Forward the expected backlog or one terminal error, including on incomplete streams.
async fn forward_replay<S>(mut feed: ReplayFeed, messages: S, pending: u64, timeout: Duration)
where
    S: futures::Stream<Item = Result<SerializedEvent, PersistenceError>>,
{
    let mut messages = Box::pin(messages);
    for _ in 0..pending {
        let result = match next_replay_item(&mut messages, timeout).await {
            Ok(result) => result,
            Err(error) => Err(error),
        };
        let failed = result.is_err();
        if feed.push(result).await.is_err() || failed {
            break;
        }
    }
}

#[cfg(test)]
#[path = "replay_public_tests.rs"]
mod replay_public_tests;

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{Mutex, OnceLock},
    };
    use tokio::sync::oneshot;
    use tracing::debug;

    type Gate = (oneshot::Sender<u64>, oneshot::Receiver<()>);
    static GATES: OnceLock<Mutex<HashMap<String, Gate>>> = OnceLock::new();

    pub(super) fn register_gate(name: String) -> (oneshot::Receiver<u64>, oneshot::Sender<()>) {
        let (count_tx, count_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        assert!(
            GATES
                .get_or_init(Default::default)
                .lock()
                .unwrap()
                .insert(name, (count_tx, resume_rx))
                .is_none()
        );
        (count_rx, resume_tx)
    }

    pub(super) async fn pause_after_count(name: &str, count: u64) {
        let gate = GATES
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .remove(name);
        if let Some((count_tx, resume_rx)) = gate {
            let _ = count_tx.send(count);
            let _ = resume_rx.await;
        }
    }

    use super::{Info, forward_replay, next_replay_item};
    use cqrs_es::{
        doc::{MyAggregate, MyEvents},
        persist::{ReplayStream, SerializedEvent},
    };
    use futures::StreamExt;
    use serde_json::json;
    use std::time::Duration;

    #[tokio::test]
    async fn incomplete_backlogs_emit_error_after_partial_replay() {
        // Both public replay paths use this same forwarding loop. Exercise both a
        // stalled source and a prematurely closed source after one valid event.
        for stalled in [true, false] {
            let event = SerializedEvent::new(
                "one".into(),
                1,
                "MyAggregate".into(),
                "SomethingWasDone".into(),
                "0.1.0".into(),
                json!(MyEvents::SomethingWasDone),
                json!({}),
            );
            let source = futures::stream::iter(vec![Ok(event)])
                .chain(futures::stream::pending().take(if stalled { 1 } else { 0 }));
            let (feed, mut replay) = ReplayStream::new(2);
            tokio::spawn(forward_replay(feed, source, 2, Duration::from_millis(20)));
            let first =
                tokio::time::timeout(Duration::from_secs(1), replay.next::<MyAggregate>(&[]))
                    .await
                    .unwrap();
            assert_eq!(first.unwrap().unwrap().sequence, 1);
            let error =
                tokio::time::timeout(Duration::from_secs(1), replay.next::<MyAggregate>(&[]))
                    .await
                    .unwrap();
            match error.unwrap().unwrap_err() {
                cqrs_es::persist::PersistenceError::ConnectionError(error) if stalled => {
                    assert!(
                        error
                            .downcast_ref::<tokio::time::error::Elapsed>()
                            .is_some()
                    );
                }
                cqrs_es::persist::PersistenceError::ConnectionError(error) => {
                    assert_eq!(
                        error.downcast_ref::<std::io::Error>().unwrap().kind(),
                        std::io::ErrorKind::UnexpectedEof
                    );
                }
                other => panic!("unexpected replay error: {other}"),
            }
            assert!(
                tokio::time::timeout(Duration::from_secs(1), replay.next::<MyAggregate>(&[]))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn stalled_or_closed_replay_is_an_error() {
        let mut stalled = futures::stream::pending::<()>();
        assert!(
            next_replay_item(&mut stalled, Duration::from_millis(10))
                .await
                .is_err()
        );
        let mut closed = futures::stream::empty::<()>();
        assert!(
            next_replay_item(&mut closed, Duration::from_secs(1))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn both_consumer_modes_report_withheld_backlog() {
        use async_nats::jetstream::{consumer::pull, stream::Config};
        let (_server, client) = super::replay_public_tests::server::Server::start()
            .connect()
            .await;
        let js = async_nats::jetstream::with_domain(client, "leaf");
        let stream = js
            .create_stream(Config {
                name: format!("replay_{}", uuid::Uuid::new_v4().simple()),
                subjects: vec!["events.>".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        for filter in ["events.MyAggregate.one", ""] {
            js.publish("events.MyAggregate.one", "{}".into())
                .await
                .unwrap()
                .await
                .unwrap();
            let consumer = stream
                .create_consumer(pull::OrderedConfig {
                    filter_subject: filter.into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(consumer.cached_info().num_pending, 1);
            // Remove the expected message only after the server has reported its count.
            stream.purge().await.unwrap();
            let mut replay = super::replay_backlog(consumer).await.unwrap();
            let error =
                tokio::time::timeout(Duration::from_secs(4), replay.next::<MyAggregate>(&[]))
                    .await
                    .unwrap();
            match error.unwrap().unwrap_err() {
                cqrs_es::persist::PersistenceError::ConnectionError(error) => {
                    assert!(
                        error
                            .downcast_ref::<tokio::time::error::Elapsed>()
                            .is_some(),
                        "filter {filter:?}: {error}"
                    );
                }
                other => panic!("unexpected replay error for {filter:?}: {other}"),
            }
            assert!(
                tokio::time::timeout(Duration::from_secs(2), replay.next::<MyAggregate>(&[]))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn test_deser_state() {
        let content = r#"{"type":"io.nats.jetstream.api.v1.stream_info_response","total":4,"offset":0,"limit":100000,"config":{"name":"events","subjects":["events.*"],"retention":"limits","max_consumers":-1,"max_msgs":-1,"max_bytes":-1,"max_age":0,"max_msgs_per_subject":-1,"max_msg_size":-1,"discard":"old","storage":"file","num_replicas":1,"duplicate_window":120000000000,"compression":"none","allow_direct":true,"mirror_direct":false,"sealed":false,"deny_delete":false,"deny_purge":false,"allow_rollup_hdrs":false,"consumer_limits":{}},"created":"2024-03-12T07:22:27.726983206Z","state":{"messages":20,"bytes":6032,"first_seq":1,"first_ts":"2024-03-12T07:40:50.421552408Z","last_seq":20,"last_ts":"2024-03-12T07:45:25.551797327Z","num_subjects":4,"subjects":{"events.31525":5,"events.31606":5,"events.32460":5,"events.33735":5},"consumer_count":0},"cluster":{"name":"test-cluster","leader":"test-cluster3"},"ts":"2024-03-12T07:59:38.054607389Z"}"#;
        let info: Info = serde_json::from_str(content).unwrap();
        debug!("{info:#?}");

        let content = "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\",\"total\":0,\"offset\":0,\"limit\":0,\"config\":{\"name\":\"events\",\"subjects\":[\"events.*\"],\"retention\":\"limits\",\"max_consumers\":-1,\"max_msgs\":-1,\"max_bytes\":-1,\"max_age\":0,\"max_msgs_per_subject\":-1,\"max_msg_size\":-1,\"discard\":\"old\",\"storage\":\"file\",\"num_replicas\":1,\"duplicate_window\":120000000000,\"compression\":\"none\",\"allow_direct\":true,\"mirror_direct\":false,\"sealed\":false,\"deny_delete\":false,\"deny_purge\":false,\"allow_rollup_hdrs\":false,\"consumer_limits\":{}},\"created\":\"2024-03-12T09:24:34.51844732Z\",\"state\":{\"messages\":0,\"bytes\":0,\"first_seq\":0,\"first_ts\":\"0001-01-01T00:00:00Z\",\"last_seq\":0,\"last_ts\":\"0001-01-01T00:00:00Z\",\"consumer_count\":0},\"cluster\":{\"name\":\"test-cluster\",\"leader\":\"test-cluster1\"},\"ts\":\"2024-03-12T09:25:53.405004504Z\"}";
        let info: Info = serde_json::from_str(content).unwrap();
        debug!("{info:#?}");
    }
}
