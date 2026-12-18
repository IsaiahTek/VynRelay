use std::sync::Arc;

use async_trait::async_trait;
use futures_util::StreamExt;
use redis::{AsyncCommands, Client};
use tokio::task::JoinHandle;
use tracing::{error, warn};

use crate::core::types::{BoxError, MessageRecord};
use crate::persistence::persistence_adapter::PersistenceAdapter;

const DEFAULT_TTL_SECONDS: i64 = 60 * 60 * 24; // 24 hours

/// Redis persistence adapter compatible with the canonical VynRelay Redis schema
/// defined in `server/SPEC.md` Section 5.3:
/// - Sorted Set key: `vynrelay:topic:<topic>` (score = timestamp ms, member = JSON `MessageRecord`)
/// - TTL: `ttl_seconds` (default 86400s)
/// - Pub/Sub backplane channel: `vynrelay:pub:<topic>` carrying JSON `MessageRecord`
pub struct RedisStore {
    client: Client,
    ttl_seconds: i64,
}

impl RedisStore {
    pub fn new(url: &str) -> Result<Self, BoxError> {
        Self::with_ttl(url, DEFAULT_TTL_SECONDS)
    }

    pub fn with_ttl(url: &str, ttl_seconds: i64) -> Result<Self, BoxError> {
        let client = Client::open(url)?;
        Ok(Self {
            client,
            ttl_seconds,
        })
    }

    fn topic_key(topic: &str) -> String {
        format!("vynrelay:topic:{topic}")
    }

    fn pubsub_channel(topic: &str) -> String {
        format!("vynrelay:pub:{topic}")
    }

    /// Subscribes to backplane publications for `topic` and invokes `callback`
    /// whenever a `MessageRecord` arrives from Redis Pub/Sub.
    pub async fn subscribe_to_backplane<F>(
        &self,
        topic: &str,
        callback: F,
    ) -> Result<JoinHandle<()>, BoxError>
    where
        F: Fn(MessageRecord) + Send + Sync + 'static,
    {
        let mut pubsub = self.client.get_async_pubsub().await?;
        let channel = Self::pubsub_channel(topic);
        pubsub.subscribe(&channel).await?;
        let callback = Arc::new(callback);

        let handle = tokio::spawn(async move {
            let mut stream = pubsub.into_on_message();
            while let Some(msg) = stream.next().await {
                match msg.get_payload::<String>() {
                    Ok(raw) => match serde_json::from_str::<MessageRecord>(&raw) {
                        Ok(record) => callback(record),
                        Err(err) => warn!("VynRelay RedisStore: invalid backplane record: {err}"),
                    },
                    Err(err) => error!("VynRelay RedisStore: failed to read pubsub payload: {err}"),
                }
            }
        });

        Ok(handle)
    }
}

#[async_trait]
impl PersistenceAdapter for RedisStore {
    async fn push(&self, topic: &str, record: MessageRecord) -> Result<(), BoxError> {
        let mut conn = self.client.get_multiplexed_async_connection().await?;
        let key = Self::topic_key(topic);
        let serialized = serde_json::to_string(&record)?;

        let _: () = conn.zadd(&key, &serialized, record.timestamp as f64).await?;
        let _: () = conn.expire(&key, self.ttl_seconds).await?;
        let _: () = conn.publish(Self::pubsub_channel(topic), serialized).await?;
        Ok(())
    }

    async fn get_since(
        &self,
        topic: &str,
        since_id: Option<&str>,
        since_timestamp: Option<i64>,
    ) -> Result<Vec<MessageRecord>, BoxError> {
        let mut conn = self.client.get_multiplexed_async_connection().await?;
        let key = Self::topic_key(topic);

        if let Some(id) = since_id {
            let raw: Vec<String> = conn.zrangebyscore(&key, "-inf", "+inf").await?;
            let records: Vec<MessageRecord> = raw
                .into_iter()
                .filter_map(|s| serde_json::from_str::<MessageRecord>(&s).ok())
                .collect();
            if let Some(idx) = records.iter().position(|r| r.id == id) {
                return Ok(records.into_iter().skip(idx + 1).collect());
            }
            return Ok(records);
        }

        let min_score = since_timestamp.map(|ts| ts.to_string()).unwrap_or_else(|| "0".to_string());
        let raw: Vec<String> = conn.zrangebyscore(&key, min_score, "+inf").await?;
        let records = raw
            .into_iter()
            .filter_map(|s| serde_json::from_str::<MessageRecord>(&s).ok())
            .filter(|r| match since_timestamp {
                Some(ts) => r.timestamp > ts,
                None => true,
            })
            .collect();
        Ok(records)
    }
}
