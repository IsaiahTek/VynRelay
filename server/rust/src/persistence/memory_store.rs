use std::collections::{HashMap, VecDeque};
use std::sync::RwLock;

use async_trait::async_trait;

use crate::core::types::{BoxError, MessageRecord};
use crate::persistence::persistence_adapter::PersistenceAdapter;

const DEFAULT_MAX_PER_TOPIC: usize = 1000;

/// In-memory persistence adapter with a per-topic FIFO cap (default 1000).
pub struct MemoryStore {
    messages: RwLock<HashMap<String, VecDeque<MessageRecord>>>,
    max_per_topic: usize,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_MAX_PER_TOPIC)
    }

    pub fn with_capacity(max_per_topic: usize) -> Self {
        Self {
            messages: RwLock::new(HashMap::new()),
            max_per_topic,
        }
    }
}

#[async_trait]
impl PersistenceAdapter for MemoryStore {
    async fn push(&self, topic: &str, message: MessageRecord) -> Result<(), BoxError> {
        let mut map = self.messages.write().expect("memory store lock poisoned");
        let queue = map.entry(topic.to_string()).or_default();
        queue.push_back(message);
        if queue.len() > self.max_per_topic {
            queue.pop_front();
        }
        Ok(())
    }

    async fn get_since(
        &self,
        topic: &str,
        since_id: Option<&str>,
        since_timestamp: Option<i64>,
    ) -> Result<Vec<MessageRecord>, BoxError> {
        let map = self.messages.read().expect("memory store lock poisoned");
        let Some(queue) = map.get(topic) else {
            return Ok(Vec::new());
        };

        if let Some(id) = since_id {
            if let Some(idx) = queue.iter().position(|m| m.id == id) {
                return Ok(queue.iter().skip(idx + 1).cloned().collect());
            }
        }

        if let Some(ts) = since_timestamp {
            return Ok(queue.iter().filter(|m| m.timestamp > ts).cloned().collect());
        }

        Ok(queue.iter().cloned().collect())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn fifo_eviction_and_replay() {
        let store = MemoryStore::with_capacity(3);
        for i in 1..=4 {
            store
                .push(
                    "t1",
                    MessageRecord {
                        id: format!("m{i}"),
                        topic: "t1".into(),
                        payload: json!({ "i": i }),
                        timestamp: i * 10,
                    },
                )
                .await
                .unwrap();
        }

        let all = store.get_since("t1", None, None).await.unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].id, "m2");

        let since_id = store.get_since("t1", Some("m2"), None).await.unwrap();
        assert_eq!(since_id.len(), 2);
        assert_eq!(since_id[0].id, "m3");

        let since_ts = store.get_since("t1", None, Some(30)).await.unwrap();
        assert_eq!(since_ts.len(), 1);
        assert_eq!(since_ts[0].id, "m4");
    }
}
