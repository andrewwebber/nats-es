use cqrs_es::{CqrsFramework, persist::PersistedEventStore};

use super::event_repository::NatsEventStore;

pub type NatsCqrs<A> = CqrsFramework<A, PersistedEventStore<NatsEventStore, A>>;
