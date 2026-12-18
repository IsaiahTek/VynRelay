use async_trait::async_trait;

use crate::core::types::{BoxError, MessageRecord};

#[async_trait]
pub trait PersistenceAdapter: Send + Sync {
    /// Stores a message for a given topic.
    async fn push(&self, topic: &str, message: MessageRecord) -> Result<(), BoxError>;

    /// Retrieves messages for a topic since a given ID or timestamp.
    async fn get_since(
        &self,
        topic: &str,
        since_id: Option<&str>,
        since_timestamp: Option<i64>,
    ) -> Result<Vec<MessageRecord>, BoxError>;

    /// Optional retention cleanup hook.
    async fn cleanup(&self, _topic: &str, _retention: &str) -> Result<(), BoxError> {
        Ok(())
    }
}
