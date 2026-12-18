use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use http::{HeaderMap, Method, Uri};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::persistence::memory_store::MemoryStore;
use crate::persistence::persistence_adapter::PersistenceAdapter;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn gen_id() -> String {
    nanoid::nanoid!()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum PacketOp {
    CONNECT,
    CONNACK,
    PUB,
    SUB,
    UNSUB,
    ACK,
    PING,
    PONG,
    REPLAY,
    ERROR,
    AUTH,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Packet {
    pub id: String,
    pub op: PacketOp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    pub timestamp: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack: Option<bool>,
}

impl Packet {
    pub fn new(op: PacketOp) -> Self {
        Self {
            id: gen_id(),
            op,
            topic: None,
            payload: None,
            timestamp: now_ms(),
            ack: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MessageRecord {
    pub id: String,
    pub topic: String,
    pub payload: Value,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicConfig {
    pub persistence: bool,
    pub retention: Option<String>,
    pub ack_required: bool,
    pub max_delivery_attempts: u32,
    pub ack_timeout_ms: u64,
}

impl Default for TopicConfig {
    fn default() -> Self {
        Self {
            persistence: false,
            retention: Some("24h".to_string()),
            ack_required: false,
            max_delivery_attempts: 5,
            ack_timeout_ms: 5000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Ws,
    Sse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclAction {
    Read,
    Write,
}

#[derive(Debug, Clone)]
pub struct UpgradeContext {
    pub method: Method,
    pub uri: Uri,
    pub headers: HeaderMap,
}

impl UpgradeContext {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    pub fn query_param(&self, key: &str) -> Option<String> {
        let query = self.uri.query()?;
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k == key {
                    return Some(v.to_string());
                }
            }
        }
        None
    }
}

pub type UpgradeHandler = Arc<
    dyn Fn(UpgradeContext) -> BoxFuture<'static, Result<Option<Value>, BoxError>> + Send + Sync,
>;

pub type AuthHandler =
    Arc<dyn Fn(String) -> BoxFuture<'static, Result<Option<Value>, BoxError>> + Send + Sync>;

pub type AclHandler = Arc<
    dyn Fn(Option<Value>, String, AclAction) -> BoxFuture<'static, Result<bool, BoxError>>
        + Send
        + Sync,
>;

pub type InternalListener = Arc<dyn Fn(Value) + Send + Sync>;

#[derive(Clone)]
pub struct VynServerOptions {
    pub port: Option<u16>,
    pub persistence: Arc<dyn PersistenceAdapter>,
    pub upgrade_handler: Option<UpgradeHandler>,
    pub auth_handler: Option<AuthHandler>,
    pub acl_handler: Option<AclHandler>,
}

impl Default for VynServerOptions {
    fn default() -> Self {
        Self {
            port: None,
            persistence: Arc::new(MemoryStore::new()),
            upgrade_handler: None,
            auth_handler: None,
            acl_handler: None,
        }
    }
}

impl VynServerOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_port(mut self, port: u16) -> Self {
        self.port = Some(port);
        self
    }

    pub fn with_persistence(mut self, persistence: Arc<dyn PersistenceAdapter>) -> Self {
        self.persistence = persistence;
        self
    }

    pub fn with_upgrade_handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(UpgradeContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<Value>, BoxError>> + Send + 'static,
    {
        self.upgrade_handler = Some(Arc::new(move |ctx| Box::pin(handler(ctx))));
        self
    }

    pub fn with_auth_handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<Value>, BoxError>> + Send + 'static,
    {
        self.auth_handler = Some(Arc::new(move |token| Box::pin(handler(token))));
        self
    }

    pub fn with_acl_handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(Option<Value>, String, AclAction) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<bool, BoxError>> + Send + 'static,
    {
        self.acl_handler = Some(Arc::new(move |user, topic, action| {
            Box::pin(handler(user, topic, action))
        }));
        self
    }
}
