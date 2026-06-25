use crate::kafka::StoredConnection;
use rdkafka::{consumer::BaseConsumer, producer::FutureProducer};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

pub type SharedSession = Arc<KafkaSession>;

pub struct KafkaSession {
    pub consumer: Mutex<BaseConsumer>,
    pub producer: FutureProducer,
}

impl KafkaSession {
    fn connect(connection: StoredConnection) -> Result<Self, String> {
        let consumer = connection
            .build_client_config(&format!("kafka-desktop-browser-{}", connection.id))
            .set("group.id", &format!("kafka-desktop-{}", connection.id))
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("enable.partition.eof", "true")
            .set("auto.offset.reset", "latest")
            .create::<BaseConsumer>()
            .map_err(|error| format!("Failed to create consumer: {error}"))?;

        let producer = connection
            .build_client_config(&format!("kafka-desktop-producer-{}", connection.id))
            .create::<FutureProducer>()
            .map_err(|error| format!("Failed to create producer: {error}"))?;

        Ok(Self {
            consumer: Mutex::new(consumer),
            producer,
        })
    }
}

#[derive(Default)]
pub struct KafkaSessionManager {
    sessions: Mutex<HashMap<String, SharedSession>>,
}

impl KafkaSessionManager {
    pub fn get_or_create(&self, connection: &StoredConnection) -> Result<SharedSession, String> {
        if let Some(existing) = self
            .sessions
            .lock()
            .map_err(|_| "Session lock poisoned".to_string())?
            .get(&connection.id)
            .cloned()
        {
            return Ok(existing);
        }

        let created = Arc::new(KafkaSession::connect(connection.clone())?);
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| "Session lock poisoned".to_string())?;
        let entry = sessions
            .entry(connection.id.clone())
            .or_insert_with(|| created.clone());

        Ok(entry.clone())
    }

    pub fn invalidate(&self, connection_id: &str) {
        if let Ok(mut sessions) = self.sessions.lock() {
            sessions.remove(connection_id);
        }
    }
}
