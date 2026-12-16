use std::marker::PhantomData;

use async_nats::Client;
use cqrs_es::{
    Aggregate, View,
    persist::{PersistenceError, ViewContext, ViewRepository},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::debug;

#[derive(Clone)]
pub struct NatsViewRepository<V, A>
where
    V: View<A>,
    A: Aggregate,
{
    /// Client used to access JetStream.
    client: Client,
    /// Key-value bucket holding serialized views.
    bucket_name: String,
    /// JetStream domain containing the bucket.
    domain: String,
    /// Associates the repository with its view and aggregate types.
    _phantom: PhantomData<(V, A)>,
}

impl<V, A> NatsViewRepository<V, A>
where
    V: View<A>,
    A: Aggregate,
{
    pub fn new(client: Client, bucket_name: &str, domain: &str) -> Self {
        let bucket_name = bucket_name.to_string();
        let domain = domain.to_string();
        Self {
            client,
            bucket_name,
            domain,
            _phantom: PhantomData {},
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NatsView {
    /// Unique identifier of the view instance that is being modified.
    pub view_instance_id: String,
    /// The current version of the view instance, used for optimistic locking.
    pub version: i64,
    pub payload: Value,
}

impl<V, A> ViewRepository<V, A> for NatsViewRepository<V, A>
where
    V: View<A>,
    A: Aggregate,
{
    /// Returns the current view instance.
    async fn load(&self, view_id: &str) -> Result<Option<V>, PersistenceError> {
        let key = format!("{}.{view_id}", A::TYPE);
        debug!("load view '{key}'");
        let jetstream = async_nats::jetstream::with_domain(self.client.clone(), &self.domain);
        let kv = jetstream
            .get_key_value(&self.bucket_name)
            .await
            .map_err(|e| PersistenceError::ConnectionError(e.into()))?
            .get(key.to_owned())
            .await
            .map_err(|e| PersistenceError::ConnectionError(e.into()))?;

        match kv {
            Some(v) => {
                if v.is_empty() {
                    debug!("{key} is empty");
                    return Ok(None);
                }

                let view: NatsView = serde_json::from_slice(&v)?;
                debug!("returing view {view:#?}");
                Ok(Some(serde_json::from_value(view.payload)?))
            }
            None => Ok(None),
        }
    }

    /// Returns the current view instance and context, used by the `GenericQuery` to update
    /// views with committed events.
    async fn load_with_context(
        &self,
        view_id: &str,
    ) -> Result<Option<(V, ViewContext)>, PersistenceError> {
        let key = format!("{}.{view_id}", A::TYPE);
        debug!("load_with_context - '{key}'");

        let jetstream = async_nats::jetstream::with_domain(self.client.clone(), &self.domain);
        let kv = jetstream
            .get_key_value(&self.bucket_name)
            .await
            .map_err(|e| PersistenceError::ConnectionError(e.into()))?
            .get(key)
            .await
            .map_err(|e| PersistenceError::ConnectionError(e.into()))?;

        match kv {
            Some(v) => {
                if v.is_empty() {
                    return Ok(None);
                }

                let NatsView {
                    view_instance_id,
                    version,
                    payload,
                } = serde_json::from_slice(&v)?;

                let context = ViewContext {
                    view_instance_id,
                    version,
                };

                Ok(Some((serde_json::from_value(payload)?, context)))
            }
            None => Ok(None),
        }
    }

    /// Updates the view instance and context, used by the `GenericQuery` to update
    /// views with committed events.
    async fn update_view(&self, view: V, context: ViewContext) -> Result<(), PersistenceError> {
        let payload = serde_json::to_value(view)?;

        let ViewContext {
            view_instance_id,
            version,
        } = context;

        let view = NatsView {
            view_instance_id,
            version,
            payload,
        };

        let key = format!("{}.{}", A::TYPE, view.view_instance_id);
        debug!("update_view - {view:#?}");
        let jetstream = async_nats::jetstream::with_domain(self.client.clone(), &self.domain);
        jetstream
            .get_key_value(&self.bucket_name)
            .await
            .map_err(|e| PersistenceError::ConnectionError(e.into()))?
            .put(&key, serde_json::to_vec_pretty(&view)?.into())
            .await
            .map_err(|e| PersistenceError::ConnectionError(e.into()))?;
        Ok(())
    }
}
