use std::collections::HashMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::Router;
use bytes::Bytes;
use futures_util::{SinkExt, Stream, StreamExt};
use http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle};
use tracing::{error, info, warn};

use crate::core::types::{
    gen_id, now_ms, AclAction, InternalListener, MessageRecord, Packet, PacketOp, TopicConfig,
    Transport, UpgradeContext, VynServerOptions,
};
use crate::messaging::topic_manager::TopicManager;

struct SessionHandle {
    #[allow(dead_code)]
    id: String,
    #[allow(dead_code)]
    transport: Transport,
    tx: mpsc::UnboundedSender<Packet>,
    last_seen: AtomicI64,
    auth: RwLock<(bool, Option<Value>)>,
    pending_acks: Mutex<HashMap<String, AbortHandle>>,
}

impl SessionHandle {
    fn is_authenticated(&self) -> bool {
        self.auth.read().expect("auth lock poisoned").0
    }

    fn user(&self) -> Option<Value> {
        self.auth.read().expect("auth lock poisoned").1.clone()
    }

    fn set_authenticated(&self, user: Value) {
        let mut guard = self.auth.write().expect("auth lock poisoned");
        guard.0 = true;
        guard.1 = Some(user);
    }
}

/// Core protocol engine implementing `server/SPEC.md`.
pub struct VynEngine {
    options: VynServerOptions,
    sessions: RwLock<HashMap<String, Arc<SessionHandle>>>,
    topic_manager: RwLock<TopicManager>,
    topic_configs: RwLock<HashMap<String, TopicConfig>>,
    internal_listeners: RwLock<HashMap<String, Vec<(u64, InternalListener)>>>,
    next_listener_id: AtomicU64,
}

impl VynEngine {
    pub fn new(options: VynServerOptions) -> Arc<Self> {
        Arc::new(Self {
            options,
            sessions: RwLock::new(HashMap::new()),
            topic_manager: RwLock::new(TopicManager::new()),
            topic_configs: RwLock::new(HashMap::new()),
            internal_listeners: RwLock::new(HashMap::new()),
            next_listener_id: AtomicU64::new(1),
        })
    }

    pub fn set_topic_config(&self, topic: impl Into<String>, config: TopicConfig) {
        self.topic_configs
            .write()
            .expect("topic_configs lock poisoned")
            .insert(topic.into(), config);
    }

    pub fn get_topic_config(&self, topic: &str) -> TopicConfig {
        let configs = self
            .topic_configs
            .read()
            .expect("topic_configs lock poisoned");
        if let Some(exact) = configs.get(topic) {
            return exact.clone();
        }
        for (pattern, cfg) in configs.iter() {
            if TopicManager::matches(pattern, topic) {
                return cfg.clone();
            }
        }
        TopicConfig::default()
    }

    pub fn internal_subscribe(&self, topic: impl Into<String>, listener: InternalListener) -> u64 {
        let id = self.next_listener_id.fetch_add(1, Ordering::Relaxed);
        self.internal_listeners
            .write()
            .expect("internal_listeners lock poisoned")
            .entry(topic.into())
            .or_default()
            .push((id, listener));
        id
    }

    pub fn internal_unsubscribe(&self, topic: &str, listener_id: u64) {
        let mut map = self
            .internal_listeners
            .write()
            .expect("internal_listeners lock poisoned");
        if let Some(entries) = map.get_mut(topic) {
            entries.retain(|(id, _)| *id != listener_id);
            if entries.is_empty() {
                map.remove(topic);
            }
        }
    }

    pub async fn publish(
        self: &Arc<Self>,
        topic: &str,
        payload: Value,
        id: Option<String>,
        timestamp: Option<i64>,
    ) -> Result<(), String> {
        let packet_id = id.unwrap_or_else(gen_id);
        let ts = timestamp.unwrap_or_else(now_ms);
        let config = self.get_topic_config(topic);

        if config.persistence {
            let record = MessageRecord {
                id: packet_id.clone(),
                topic: topic.to_string(),
                payload: payload.clone(),
                timestamp: ts,
            };
            self.options
                .persistence
                .push(topic, record)
                .await
                .map_err(|e| e.to_string())?;
        }

        let subscribers = self
            .topic_manager
            .read()
            .expect("topic_manager lock poisoned")
            .get_matching_subscribers(topic);

        for sub_id in subscribers {
            let outbound = Packet {
                id: packet_id.clone(),
                op: PacketOp::PUB,
                topic: Some(topic.to_string()),
                payload: Some(payload.clone()),
                timestamp: ts,
                ack: if config.ack_required {
                    Some(true)
                } else {
                    None
                },
            };

            if config.ack_required {
                let timeout = if config.ack_timeout_ms > 0 {
                    config.ack_timeout_ms
                } else {
                    5000
                };
                let max_attempts = if config.max_delivery_attempts > 0 {
                    config.max_delivery_attempts
                } else {
                    5
                };
                self.send_with_ack(&sub_id, outbound, timeout, max_attempts);
            } else {
                self.send(&sub_id, outbound);
            }
        }

        let listeners: Vec<InternalListener> = {
            let map = self
                .internal_listeners
                .read()
                .expect("internal_listeners lock poisoned");
            map.get(topic)
                .map(|entries| entries.iter().map(|(_, cb)| Arc::clone(cb)).collect())
                .unwrap_or_default()
        };

        for cb in listeners {
            cb(payload.clone());
        }

        Ok(())
    }

    fn register_session(
        &self,
        transport: Transport,
        upgrade_user: Option<Value>,
    ) -> (String, mpsc::UnboundedReceiver<Packet>) {
        let client_id = gen_id();
        let (tx, rx) = mpsc::unbounded_channel();
        let is_authenticated = upgrade_user.is_some() || self.options.auth_handler.is_none();

        let session = Arc::new(SessionHandle {
            id: client_id.clone(),
            transport,
            tx,
            last_seen: AtomicI64::new(now_ms()),
            auth: RwLock::new((is_authenticated, upgrade_user)),
            pending_acks: Mutex::new(HashMap::new()),
        });

        self.sessions
            .write()
            .expect("sessions lock poisoned")
            .insert(client_id.clone(), session);

        self.send(
            &client_id,
            Packet {
                id: gen_id(),
                op: PacketOp::CONNACK,
                topic: None,
                payload: Some(json!({ "clientId": client_id })),
                timestamp: now_ms(),
                ack: None,
            },
        );

        (client_id, rx)
    }

    pub fn close_all_sessions(&self) {
        let client_ids: Vec<String> = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .keys()
            .cloned()
            .collect();
        for cid in client_ids {
            self.handle_disconnect(&cid);
        }
    }

    pub fn handle_disconnect(&self, client_id: &str) {
        let removed = self
            .sessions
            .write()
            .expect("sessions lock poisoned")
            .remove(client_id);

        if let Some(session) = removed {
            let mut pending = session
                .pending_acks
                .lock()
                .expect("pending_acks lock poisoned");
            for (_, handle) in pending.drain() {
                handle.abort();
            }
        }

        self.topic_manager
            .write()
            .expect("topic_manager lock poisoned")
            .unsubscribe_all(client_id);
    }

    async fn handle_ws_connection(self: Arc<Self>, socket: WebSocket, upgrade_user: Option<Value>) {
        let (client_id, mut rx) = self.register_session(Transport::Ws, upgrade_user);
        let (mut ws_sender, mut ws_receiver) = socket.split();

        let mut writer_task = tokio::spawn(async move {
            while let Some(packet) = rx.recv().await {
                match serde_json::to_string(&packet) {
                    Ok(text) => {
                        if ws_sender.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        error!("VynRelay: failed to serialize outbound packet: {err}");
                    }
                }
            }
            let _ = ws_sender.send(Message::Close(None)).await;
        });

        let engine_for_reader = Arc::clone(&self);
        let cid_for_reader = client_id.clone();
        let mut reader_task = tokio::spawn(async move {
            while let Some(result) = ws_receiver.next().await {
                match result {
                    Ok(Message::Text(text)) => {
                        engine_for_reader
                            .handle_message(&cid_for_reader, &text)
                            .await;
                    }
                    Ok(Message::Close(_)) => break,
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
        });

        tokio::select! {
            _ = &mut reader_task => {
                self.handle_disconnect(&client_id);
                writer_task.abort();
            }
            _ = &mut writer_task => {
                self.handle_disconnect(&client_id);
                reader_task.abort();
            }
        }
    }

    pub async fn handle_message(self: &Arc<Self>, client_id: &str, raw_data: &str) {
        let packet = match serde_json::from_str::<Packet>(raw_data) {
            Ok(p) => p,
            Err(_) => {
                self.send(
                    client_id,
                    Packet {
                        id: gen_id(),
                        op: PacketOp::ERROR,
                        topic: None,
                        payload: Some(json!({ "message": "Invalid packet" })),
                        timestamp: now_ms(),
                        ack: None,
                    },
                );
                return;
            }
        };

        let session = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .get(client_id)
            .cloned();
        let Some(session) = session else {
            return;
        };
        session.last_seen.store(now_ms(), Ordering::Relaxed);

        match packet.op {
            PacketOp::AUTH => {
                self.handle_auth(client_id, &packet).await;
            }
            PacketOp::PUB => {
                if !session.is_authenticated() {
                    self.reject_unauthenticated(client_id, &packet.id);
                    return;
                }
                self.handle_publish(client_id, &packet).await;
            }
            PacketOp::SUB => {
                if !session.is_authenticated() {
                    self.reject_unauthenticated(client_id, &packet.id);
                    return;
                }
                self.handle_subscribe(client_id, &packet).await;
            }
            PacketOp::UNSUB => {
                self.handle_unsubscribe(client_id, &packet);
            }
            PacketOp::REPLAY => {
                if !session.is_authenticated() {
                    self.reject_unauthenticated(client_id, &packet.id);
                    return;
                }
                self.handle_replay(client_id, &packet).await;
            }
            PacketOp::PING => {
                self.send(
                    client_id,
                    Packet {
                        id: packet.id.clone(),
                        op: PacketOp::PONG,
                        topic: None,
                        payload: None,
                        timestamp: now_ms(),
                        ack: None,
                    },
                );
            }
            PacketOp::ACK => {
                self.handle_client_ack(client_id, &packet.id);
            }
            PacketOp::CONNECT | PacketOp::CONNACK | PacketOp::PONG | PacketOp::ERROR => {}
        }

        if packet.ack == Some(true)
            && packet.op != PacketOp::AUTH
            && self.session_exists(client_id)
        {
            self.send(
                client_id,
                Packet {
                    id: packet.id,
                    op: PacketOp::ACK,
                    topic: None,
                    payload: None,
                    timestamp: now_ms(),
                    ack: None,
                },
            );
        }
    }

    fn session_exists(&self, client_id: &str) -> bool {
        self.sessions
            .read()
            .expect("sessions lock poisoned")
            .contains_key(client_id)
    }

    fn reject_unauthenticated(&self, client_id: &str, packet_id: &str) {
        self.send(
            client_id,
            Packet {
                id: packet_id.to_string(),
                op: PacketOp::ERROR,
                topic: None,
                payload: Some(json!({ "code": 4001, "message": "Unauthorized" })),
                timestamp: now_ms(),
                ack: None,
            },
        );
    }

    fn send_forbidden(&self, client_id: &str, packet_id: &str) {
        self.send(
            client_id,
            Packet {
                id: packet_id.to_string(),
                op: PacketOp::ERROR,
                topic: None,
                payload: Some(json!({ "code": 403, "message": "Forbidden" })),
                timestamp: now_ms(),
                ack: None,
            },
        );
    }

    async fn handle_auth(&self, client_id: &str, packet: &Packet) {
        let session = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .get(client_id)
            .cloned();
        let Some(session) = session else {
            return;
        };

        let token = packet
            .payload
            .as_ref()
            .and_then(|p| p.get("token"))
            .and_then(|t| t.as_str())
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        if let (Some(auth_handler), Some(token)) = (&self.options.auth_handler, token) {
            if let Ok(Some(user)) = auth_handler(token).await {
                if !matches!(user, Value::Bool(false) | Value::Null) {
                    session.set_authenticated(user);
                    self.send(
                        client_id,
                        Packet {
                            id: packet.id.clone(),
                            op: PacketOp::ACK,
                            topic: None,
                            payload: None,
                            timestamp: now_ms(),
                            ack: None,
                        },
                    );
                    return;
                }
            }
        }

        self.reject_unauthenticated(client_id, &packet.id);
        self.handle_disconnect(client_id);
    }

    async fn check_acl(&self, client_id: &str, topic: &str, action: AclAction) -> bool {
        let session = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .get(client_id)
            .cloned();
        let Some(session) = session else {
            return false;
        };
        if !session.is_authenticated() {
            return false;
        }
        let Some(acl_handler) = &self.options.acl_handler else {
            return true;
        };
        let user = session.user();
        acl_handler(user, topic.to_string(), action)
            .await
            .unwrap_or(false)
    }

    async fn handle_publish(self: &Arc<Self>, client_id: &str, packet: &Packet) {
        let Some(topic) = packet.topic.as_deref().filter(|t| !t.is_empty()) else {
            return;
        };
        if !self.check_acl(client_id, topic, AclAction::Write).await {
            self.send_forbidden(client_id, &packet.id);
            return;
        }
        let payload = packet.payload.clone().unwrap_or(Value::Null);
        if let Err(err) = self
            .publish(topic, payload, Some(packet.id.clone()), Some(packet.timestamp))
            .await
        {
            error!("VynRelay: publish failed on {topic}: {err}");
        }
    }

    async fn handle_subscribe(&self, client_id: &str, packet: &Packet) {
        let Some(topic) = packet.topic.as_deref().filter(|t| !t.is_empty()) else {
            return;
        };
        if !self.check_acl(client_id, topic, AclAction::Read).await {
            self.send_forbidden(client_id, &packet.id);
            return;
        }
        self.topic_manager
            .write()
            .expect("topic_manager lock poisoned")
            .subscribe(client_id, topic);
    }

    fn handle_unsubscribe(&self, client_id: &str, packet: &Packet) {
        if let Some(topic) = packet.topic.as_deref().filter(|t| !t.is_empty()) {
            self.topic_manager
                .write()
                .expect("topic_manager lock poisoned")
                .unsubscribe(client_id, topic);
        }
    }

    async fn handle_replay(&self, client_id: &str, packet: &Packet) {
        let Some(topic) = packet.topic.as_deref().filter(|t| !t.is_empty()) else {
            return;
        };
        if !self.check_acl(client_id, topic, AclAction::Read).await {
            self.send_forbidden(client_id, &packet.id);
            return;
        }
        let since_id = packet
            .payload
            .as_ref()
            .and_then(|p| p.get("sinceId"))
            .and_then(|v| v.as_str());
        let since_timestamp = packet
            .payload
            .as_ref()
            .and_then(|p| p.get("sinceTimestamp"))
            .and_then(|v| v.as_i64());

        match self
            .options
            .persistence
            .get_since(topic, since_id, since_timestamp)
            .await
        {
            Ok(messages) => {
                for msg in messages {
                    self.send(
                        client_id,
                        Packet {
                            id: msg.id,
                            op: PacketOp::PUB,
                            topic: Some(msg.topic),
                            payload: Some(msg.payload),
                            timestamp: msg.timestamp,
                            ack: None,
                        },
                    );
                }
            }
            Err(err) => {
                error!("VynRelay: replay failed on {topic}: {err}");
            }
        }
    }

    fn handle_client_ack(&self, client_id: &str, message_id: &str) {
        let session = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .get(client_id)
            .cloned();
        if let Some(session) = session {
            if let Some(handle) = session
                .pending_acks
                .lock()
                .expect("pending_acks lock poisoned")
                .remove(message_id)
            {
                handle.abort();
            }
        }
    }

    fn is_ack_pending(&self, client_id: &str, message_id: &str) -> bool {
        let session = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .get(client_id)
            .cloned();
        match session {
            Some(s) => s
                .pending_acks
                .lock()
                .expect("pending_acks lock poisoned")
                .contains_key(message_id),
            None => false,
        }
    }

    fn remove_pending_ack(&self, client_id: &str, message_id: &str) {
        let session = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .get(client_id)
            .cloned();
        if let Some(s) = session {
            s.pending_acks
                .lock()
                .expect("pending_acks lock poisoned")
                .remove(message_id);
        }
    }

    fn send_with_ack(
        self: &Arc<Self>,
        client_id: &str,
        packet: Packet,
        ack_timeout_ms: u64,
        max_attempts: u32,
    ) {
        self.send(client_id, packet.clone());

        let session = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .get(client_id)
            .cloned();
        let Some(session) = session else {
            return;
        };

        let engine = Arc::clone(self);
        let cid = client_id.to_string();
        let pkt_id = packet.id.clone();
        let pkt_id_for_task = pkt_id.clone();

        let mut pending = session
            .pending_acks
            .lock()
            .expect("pending_acks lock poisoned");
        let task = tokio::spawn(async move {
            let mut attempt: u32 = 1;
            loop {
                tokio::time::sleep(Duration::from_millis(ack_timeout_ms)).await;
                if !engine.is_ack_pending(&cid, &pkt_id_for_task) {
                    return;
                }
                if attempt >= max_attempts {
                    warn!(
                        "VynRelay: Giving up delivery of {pkt_id_for_task} to {cid} after {attempt} attempts."
                    );
                    engine.remove_pending_ack(&cid, &pkt_id_for_task);
                    return;
                }
                attempt += 1;
                warn!(
                    "VynRelay: No ACK from {cid} for {pkt_id_for_task}, retrying (attempt {attempt})..."
                );
                engine.send(&cid, packet.clone());
            }
        });
        pending.insert(pkt_id, task.abort_handle());
    }

    fn send(&self, client_id: &str, packet: Packet) {
        let session = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .get(client_id)
            .cloned();
        if let Some(session) = session {
            let _ = session.tx.send(packet);
        }
    }

    async fn run_upgrade_handler(
        &self,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
    ) -> Result<Option<Value>, Response> {
        let Some(upgrade_handler) = &self.options.upgrade_handler else {
            return Ok(None);
        };
        let ctx = UpgradeContext {
            method,
            uri,
            headers,
        };
        match upgrade_handler(ctx).await {
            Ok(Some(user)) if !matches!(user, Value::Bool(false) | Value::Null) => Ok(Some(user)),
            Ok(_) => Err(cors_response(StatusCode::UNAUTHORIZED, "Unauthorized")),
            Err(err) => {
                error!("VynRelay: upgrade handler error: {err}");
                Err(cors_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal Server Error",
                ))
            }
        }
    }
}

fn apply_cors(headers: &mut HeaderMap) {
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, OPTIONS"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Content-Type, Authorization, x-username"),
    );
}

fn cors_response(status: StatusCode, body: &'static str) -> Response {
    let mut response = (status, body).into_response();
    apply_cors(response.headers_mut());
    response
}

async fn cors_preflight() -> Response {
    let mut response = StatusCode::NO_CONTENT.into_response();
    apply_cors(response.headers_mut());
    response
}

async fn ws_handler(
    State(engine): State<Arc<VynEngine>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let upgrade_user = match engine.run_upgrade_handler(method, uri, headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };

    ws.on_upgrade(move |socket| engine.handle_ws_connection(socket, upgrade_user))
}

struct SseStream {
    rx: mpsc::UnboundedReceiver<Packet>,
    engine: Arc<VynEngine>,
    client_id: String,
    keepalive: AbortHandle,
}

impl Stream for SseStream {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(packet)) => {
                let json = serde_json::to_string(&packet).unwrap_or_else(|_| "{}".to_string());
                Poll::Ready(Some(Ok(Bytes::from(format!("data: {json}\n\n")))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for SseStream {
    fn drop(&mut self) {
        self.keepalive.abort();
        self.engine.handle_disconnect(&self.client_id);
    }
}

async fn sse_handler(
    State(engine): State<Arc<VynEngine>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let upgrade_user = match engine.run_upgrade_handler(method, uri, headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };

    let (client_id, rx) = engine.register_session(Transport::Sse, upgrade_user);

    let keepalive_engine = Arc::clone(&engine);
    let keepalive_cid = client_id.clone();
    let keepalive = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        interval.tick().await; // skip immediate first tick
        loop {
            interval.tick().await;
            if !keepalive_engine.session_exists(&keepalive_cid) {
                break;
            }
            keepalive_engine.send(
                &keepalive_cid,
                Packet {
                    id: gen_id(),
                    op: PacketOp::PING,
                    topic: None,
                    payload: None,
                    timestamp: now_ms(),
                    ack: None,
                },
            );
        }
    });

    let stream = SseStream {
        rx,
        engine,
        client_id,
        keepalive: keepalive.abort_handle(),
    };

    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    let resp_headers = response.headers_mut();
    resp_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    resp_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp_headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    apply_cors(resp_headers);
    response
}

async fn packet_post_handler(State(engine): State<Arc<VynEngine>>, body: Bytes) -> Response {
    let parsed: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => return cors_response(StatusCode::BAD_REQUEST, "Invalid JSON"),
    };

    let client_id = parsed
        .get("clientId")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty());
    let packet_val = parsed.get("packet").filter(|v| !v.is_null());

    let (Some(client_id), Some(packet_val)) = (client_id, packet_val) else {
        return cors_response(StatusCode::BAD_REQUEST, "Bad Request");
    };

    if !engine.session_exists(client_id) {
        return cors_response(StatusCode::NOT_FOUND, "Session Not Found");
    }

    let raw_packet = packet_val.to_string();
    engine.handle_message(client_id, &raw_packet).await;
    cors_response(StatusCode::OK, "OK")
}

/// High-level VynRelay server facade supporting both Shared Port Mode (`router()`)
/// and Dedicated Port Mode (`start()`).
pub struct VynServer {
    engine: Arc<VynEngine>,
    port: Option<u16>,
    shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
    server_task: Mutex<Option<JoinHandle<()>>>,
}

impl VynServer {
    /// Creates a new `VynServer` without binding a TCP listener.
    /// Mount `server.router()` onto an existing Axum `Router` for Shared Port Mode.
    pub fn new(options: VynServerOptions) -> Self {
        Self {
            engine: VynEngine::new(options),
            port: None,
            shutdown_tx: Mutex::new(None),
            server_task: Mutex::new(None),
        }
    }

    /// Starts VynRelay in Dedicated Port Mode, binding on `0.0.0.0:{port}`.
    /// Uses `options.port.unwrap_or(3000)` (`0` requests an OS-assigned ephemeral port).
    pub async fn start(options: VynServerOptions) -> std::io::Result<Self> {
        let desired_port = options.port.unwrap_or(3000);
        let engine = VynEngine::new(options);
        let server = Self {
            engine,
            port: None,
            shutdown_tx: Mutex::new(None),
            server_task: Mutex::new(None),
        };

        let listener = TcpListener::bind(("0.0.0.0", desired_port)).await?;
        let bound_port = listener.local_addr()?.port();
        let router = server.standalone_router();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        let task = tokio::spawn(async move {
            let result = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await;
            if let Err(err) = result {
                error!("VynRelay server error: {err}");
            }
        });

        info!("VynRelay Server started on port {bound_port} (WS + SSE)");

        Ok(Self {
            engine: server.engine,
            port: Some(bound_port),
            shutdown_tx: Mutex::new(Some(shutdown_tx)),
            server_task: Mutex::new(Some(task)),
        })
    }

    /// Returns the shared-port Axum router exposing `/vynrelay`, `/vynrelay/sse`,
    /// `/vynrelay/packet`, and normalized duplicate `/vynrelay/vynrelay/*` routes.
    pub fn router(&self) -> Router {
        let shared = Router::new()
            .route("/vynrelay", any(ws_handler_dispatch))
            .route("/vynrelay/sse", get(sse_handler).options(cors_preflight))
            .route(
                "/vynrelay/packet",
                post(packet_post_handler).options(cors_preflight),
            )
            .route("/vynrelay/vynrelay", any(ws_handler_dispatch))
            .route(
                "/vynrelay/vynrelay/sse",
                get(sse_handler).options(cors_preflight),
            )
            .route(
                "/vynrelay/vynrelay/packet",
                post(packet_post_handler).options(cors_preflight),
            );
        shared.with_state(Arc::clone(&self.engine))
    }

    /// Returns the dedicated-port router adding WebSocket upgrade support on `/`.
    pub fn standalone_router(&self) -> Router {
        let root = Router::new()
            .route("/", any(ws_handler_dispatch))
            .with_state(Arc::clone(&self.engine));
        self.router().merge(root)
    }

    pub fn engine(&self) -> Arc<VynEngine> {
        Arc::clone(&self.engine)
    }

    pub fn port(&self) -> Option<u16> {
        self.port
    }

    pub fn set_topic_config(&self, topic: impl Into<String>, config: TopicConfig) {
        self.engine.set_topic_config(topic, config);
    }

    pub async fn publish(&self, topic: &str, payload: Value) -> Result<(), String> {
        self.engine.publish(topic, payload, None, None).await
    }

    pub async fn publish_with_meta(
        &self,
        topic: &str,
        payload: Value,
        id: Option<String>,
        timestamp: Option<i64>,
    ) -> Result<(), String> {
        self.engine.publish(topic, payload, id, timestamp).await
    }

    pub fn internal_subscribe(&self, topic: impl Into<String>, listener: InternalListener) -> u64 {
        self.engine.internal_subscribe(topic, listener)
    }

    pub fn internal_unsubscribe(&self, topic: &str, listener_id: u64) {
        self.engine.internal_unsubscribe(topic, listener_id);
    }

    pub async fn close(&self) {
        self.engine.close_all_sessions();

        let tx = self
            .shutdown_tx
            .lock()
            .expect("shutdown_tx lock poisoned")
            .take();
        if let Some(tx) = tx {
            let _ = tx.send(());
        }

        let task = self
            .server_task
            .lock()
            .expect("server_task lock poisoned")
            .take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }
}

async fn ws_handler_dispatch(
    State(engine): State<Arc<VynEngine>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Response {
    if method == Method::OPTIONS {
        return cors_preflight().await;
    }
    match ws {
        Ok(ws) => ws_handler(State(engine), method, uri, headers, ws).await,
        Err(_) => cors_response(StatusCode::NOT_FOUND, "Not Found"),
    }
}
