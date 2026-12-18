use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::routing::get;
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use vynrelay_server::{
    now_ms, AclAction, TopicConfig, VynServer, VynServerOptions,
};

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn open_ws(url: &str) -> WsStream {
    let (ws, _) = connect_async(url).await.expect("WS connect failed");
    ws
}

async fn send_json(ws: &mut WsStream, value: Value) {
    ws.send(Message::Text(value.to_string().into()))
        .await
        .expect("WS send failed");
}

async fn recv_matching<F>(ws: &mut WsStream, predicate: F, timeout_ms: u64) -> Value
where
    F: Fn(&Value) -> bool,
{
    let deadline = Duration::from_millis(timeout_ms);
    timeout(deadline, async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(val) = serde_json::from_str::<Value>(&text) {
                        if predicate(&val) {
                            return val;
                        }
                    }
                }
                Some(Ok(Message::Close(_))) | None => {
                    panic!("WebSocket closed before matching packet arrived");
                }
                Some(Err(err)) => {
                    panic!("WebSocket error while waiting for packet: {err}");
                }
                _ => {}
            }
        }
    })
    .await
    .expect("timed out waiting for matching packet")
}

async fn connect_and_auth(port: u16, token: Option<&str>) -> (WsStream, String) {
    let mut ws = open_ws(&format!("ws://127.0.0.1:{port}")).await;
    let connack = recv_matching(&mut ws, |m| m["op"] == "CONNACK", 5000).await;
    let client_id = connack["payload"]["clientId"]
        .as_str()
        .expect("CONNACK missing clientId")
        .to_string();

    if let Some(tok) = token {
        send_json(
            &mut ws,
            json!({
                "id": "auth-1",
                "op": "AUTH",
                "payload": { "token": tok },
                "timestamp": now_ms(),
            }),
        )
        .await;
        recv_matching(&mut ws, |m| m["op"] == "ACK" && m["id"] == "auth-1", 5000).await;
    }

    (ws, client_id)
}

// ─────────────────────────────────────────────────────────────────────────
// Suite 1: Basic Pub/Sub & Protocol Helpers
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test]
async fn suite1_basic_pubsub_wildcards_unsub_ping_and_invalid_json() {
    let server = VynServer::start(VynServerOptions::new().with_port(0))
        .await
        .unwrap();
    let port = server.port().unwrap();

    // 1. CONNACK on / and /vynrelay
    let mut ws_root = open_ws(&format!("ws://127.0.0.1:{port}")).await;
    let connack = recv_matching(&mut ws_root, |m| m["op"] == "CONNACK", 5000).await;
    assert!(connack["payload"]["clientId"].as_str().unwrap().len() > 5);

    let mut ws_prefixed = open_ws(&format!("ws://127.0.0.1:{port}/vynrelay")).await;
    let connack2 = recv_matching(&mut ws_prefixed, |m| m["op"] == "CONNACK", 5000).await;
    assert!(connack2["payload"]["clientId"].as_str().unwrap().len() > 5);

    // 2. Basic PUB/SUB
    send_json(
        &mut ws_root,
        json!({ "id": "s1", "op": "SUB", "topic": "test.topic", "timestamp": now_ms() }),
    )
    .await;
    // 3. Wildcard subscriptions (* and #)
    send_json(
        &mut ws_prefixed,
        json!({ "id": "s2", "op": "SUB", "topic": "orders.*", "timestamp": now_ms() }),
    )
    .await;
    send_json(
        &mut ws_prefixed,
        json!({ "id": "s3", "op": "SUB", "topic": "telemetry.#", "timestamp": now_ms() }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    send_json(
        &mut ws_prefixed,
        json!({ "id": "p1", "op": "PUB", "topic": "test.topic", "payload": { "hello": "rust" }, "timestamp": now_ms() }),
    )
    .await;
    let msg = recv_matching(&mut ws_root, |m| m["op"] == "PUB" && m["id"] == "p1", 5000).await;
    assert_eq!(msg["payload"], json!({ "hello": "rust" }));

    send_json(
        &mut ws_root,
        json!({ "id": "p2", "op": "PUB", "topic": "orders.created", "payload": { "n": 1 }, "timestamp": now_ms() }),
    )
    .await;
    let w1 = recv_matching(&mut ws_prefixed, |m| m["op"] == "PUB" && m["id"] == "p2", 5000).await;
    assert_eq!(w1["topic"], "orders.created");

    send_json(
        &mut ws_root,
        json!({ "id": "p3", "op": "PUB", "topic": "telemetry.dev1.gps", "payload": { "lat": 1.0 }, "timestamp": now_ms() }),
    )
    .await;
    let w2 = recv_matching(&mut ws_prefixed, |m| m["op"] == "PUB" && m["id"] == "p3", 5000).await;
    assert_eq!(w2["topic"], "telemetry.dev1.gps");

    // 4. UNSUB stops delivery
    send_json(
        &mut ws_root,
        json!({ "id": "u1", "op": "UNSUB", "topic": "test.topic", "timestamp": now_ms() }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    send_json(
        &mut ws_prefixed,
        json!({ "id": "p4", "op": "PUB", "topic": "test.topic", "payload": {}, "timestamp": now_ms() }),
    )
    .await;
    let timed_out = timeout(Duration::from_millis(250), ws_root.next()).await;
    assert!(timed_out.is_err(), "unsubscribed client should not receive PUB");

    // 5. PING -> PONG preserving id
    send_json(
        &mut ws_root,
        json!({ "id": "ping-42", "op": "PING", "timestamp": now_ms() }),
    )
    .await;
    let pong = recv_matching(&mut ws_root, |m| m["op"] == "PONG", 5000).await;
    assert_eq!(pong["id"], "ping-42");

    // 6. Invalid JSON -> ERROR
    ws_root
        .send(Message::Text("not valid json {{{".into()))
        .await
        .unwrap();
    let err = recv_matching(&mut ws_root, |m| m["op"] == "ERROR", 5000).await;
    assert_eq!(err["payload"]["message"], "Invalid packet");

    // Sender-requested ACK on PUB
    send_json(
        &mut ws_root,
        json!({ "id": "p-ack", "op": "PUB", "topic": "misc.topic", "payload": {}, "ack": true, "timestamp": now_ms() }),
    )
    .await;
    let ack = recv_matching(&mut ws_root, |m| m["op"] == "ACK" && m["id"] == "p-ack", 5000).await;
    assert_eq!(ack["id"], "p-ack");

    server.close().await;
}

// ─────────────────────────────────────────────────────────────────────────
// Suite 2: Authentication (AUTH & upgradeHandler)
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test]
async fn suite2_authentication_and_upgrade_rejection() {
    let server = VynServer::start(
        VynServerOptions::new()
            .with_port(0)
            .with_auth_handler(|token| async move {
                if token == "valid-token" {
                    Ok(Some(json!({ "id": "user-1", "role": "admin" })))
                } else {
                    Ok(None)
                }
            }),
    )
    .await
    .unwrap();
    let port = server.port().unwrap();

    // 7. Valid AUTH allows PUB/SUB
    let (mut sub, _) = connect_and_auth(port, Some("valid-token")).await;
    let (mut pub_ws, _) = connect_and_auth(port, Some("valid-token")).await;
    send_json(
        &mut sub,
        json!({ "id": "s1", "op": "SUB", "topic": "auth.test", "timestamp": now_ms() }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    send_json(
        &mut pub_ws,
        json!({ "id": "p1", "op": "PUB", "topic": "auth.test", "payload": { "ok": true }, "timestamp": now_ms() }),
    )
    .await;
    let msg = recv_matching(&mut sub, |m| m["op"] == "PUB", 5000).await;
    assert_eq!(msg["payload"]["ok"], true);

    // 8. Unauthenticated PUB, SUB, REPLAY -> ERROR 4001
    let mut unauth = open_ws(&format!("ws://127.0.0.1:{port}")).await;
    recv_matching(&mut unauth, |m| m["op"] == "CONNACK", 5000).await;

    for (id, op) in [("u-pub", "PUB"), ("u-sub", "SUB"), ("u-rep", "REPLAY")] {
        send_json(
            &mut unauth,
            json!({ "id": id, "op": op, "topic": "auth.test", "payload": {}, "timestamp": now_ms() }),
        )
        .await;
        let err = recv_matching(&mut unauth, |m| m["op"] == "ERROR" && m["id"] == id, 5000).await;
        assert_eq!(err["payload"]["code"], 4001);
    }

    // 9. Invalid AUTH token -> ERROR 4001 and disconnect
    send_json(
        &mut unauth,
        json!({ "id": "auth-bad", "op": "AUTH", "payload": { "token": "wrong" }, "timestamp": now_ms() }),
    )
    .await;
    let err = recv_matching(&mut unauth, |m| m["op"] == "ERROR" && m["id"] == "auth-bad", 5000).await;
    assert_eq!(err["payload"]["code"], 4001);

    let closed = timeout(Duration::from_secs(2), async {
        while let Some(Ok(msg)) = unauth.next().await {
            if matches!(msg, Message::Close(_)) {
                return true;
            }
        }
        true
    })
    .await
    .unwrap_or(false);
    assert!(closed, "server must close connection after invalid AUTH");

    server.close().await;

    // 10. upgradeHandler rejection returns HTTP 401 before upgrade
    let guarded = VynServer::start(
        VynServerOptions::new()
            .with_port(0)
            .with_upgrade_handler(|ctx| async move {
                if ctx.query_param("x-username").as_deref() == Some("alice") {
                    Ok(Some(json!({ "id": "alice" })))
                } else {
                    Ok(None)
                }
            }),
    )
    .await
    .unwrap();
    let gport = guarded.port().unwrap();

    let ws_err = connect_async(format!("ws://127.0.0.1:{gport}/vynrelay?x-username=blocked")).await;
    match ws_err {
        Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
            assert_eq!(resp.status(), 401);
        }
        other => panic!("expected HTTP 401 upgrade rejection, got {other:?}"),
    }

    let http_client = reqwest::Client::new();
    let sse_resp = http_client
        .get(format!("http://127.0.0.1:{gport}/vynrelay/sse"))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), 401);

    let mut allowed = open_ws(&format!("ws://127.0.0.1:{gport}/vynrelay?x-username=alice")).await;
    let connack = recv_matching(&mut allowed, |m| m["op"] == "CONNACK", 5000).await;
    assert!(connack["payload"]["clientId"].as_str().is_some());

    guarded.close().await;
}

// ─────────────────────────────────────────────────────────────────────────
// Suite 3: Topic-Level ACLs
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test]
async fn suite3_topic_level_acls() {
    let server = VynServer::start(
        VynServerOptions::new()
            .with_port(0)
            .with_auth_handler(|token| async move {
                let role = if token == "admin" { "admin" } else { "user" };
                Ok(Some(json!({ "id": token, "role": role })))
            })
            .with_acl_handler(|user, topic, action| async move {
                if topic == "admin.only" {
                    let is_admin = user
                        .as_ref()
                        .and_then(|u| u.get("role"))
                        .and_then(|r| r.as_str())
                        == Some("admin");
                    return Ok(is_admin && matches!(action, AclAction::Read | AclAction::Write));
                }
                Ok(true)
            }),
    )
    .await
    .unwrap();
    let port = server.port().unwrap();

    // 11. Admin allowed PUB/SUB
    let (mut admin_sub, _) = connect_and_auth(port, Some("admin")).await;
    let (mut admin_pub, _) = connect_and_auth(port, Some("admin")).await;
    send_json(
        &mut admin_sub,
        json!({ "id": "s1", "op": "SUB", "topic": "admin.only", "timestamp": now_ms() }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    send_json(
        &mut admin_pub,
        json!({ "id": "p1", "op": "PUB", "topic": "admin.only", "payload": { "secret": true }, "timestamp": now_ms() }),
    )
    .await;
    let msg = recv_matching(&mut admin_sub, |m| m["op"] == "PUB", 5000).await;
    assert_eq!(msg["payload"]["secret"], true);

    // 12. Regular user blocked on PUB, SUB, and REPLAY with 403
    let (mut user_ws, _) = connect_and_auth(port, Some("regular")).await;
    for (id, op) in [("p-deny", "PUB"), ("s-deny", "SUB"), ("r-deny", "REPLAY")] {
        send_json(
            &mut user_ws,
            json!({ "id": id, "op": op, "topic": "admin.only", "payload": {}, "timestamp": now_ms() }),
        )
        .await;
        let err = recv_matching(&mut user_ws, |m| m["op"] == "ERROR" && m["id"] == id, 5000).await;
        assert_eq!(err["payload"]["code"], 403);
    }

    server.close().await;
}

// ─────────────────────────────────────────────────────────────────────────
// Suite 4: At-Least-Once Delivery (ACKs)
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test]
async fn suite4_at_least_once_delivery_and_wildcard_topic_config() {
    let server = VynServer::start(VynServerOptions::new().with_port(0))
        .await
        .unwrap();
    let port = server.port().unwrap();

    server.set_topic_config(
        "reliable.*",
        TopicConfig {
            persistence: false,
            retention: None,
            ack_required: true,
            max_delivery_attempts: 3,
            ack_timeout_ms: 250,
        },
    );

    let (mut pub_ws, _) = connect_and_auth(port, None).await;
    let (mut sub_ws, _) = connect_and_auth(port, None).await;

    send_json(
        &mut sub_ws,
        json!({ "id": "s1", "op": "SUB", "topic": "reliable.orders", "timestamp": now_ms() }),
    )
    .await;
    send_json(
        &mut sub_ws,
        json!({ "id": "s2", "op": "SUB", "topic": "ephemeral.chat", "timestamp": now_ms() }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 13. Wildcard config sets ack: true; 14. retries when unacknowledged
    send_json(
        &mut pub_ws,
        json!({ "id": "retry-1", "op": "PUB", "topic": "reliable.orders", "payload": { "x": 1 }, "timestamp": now_ms() }),
    )
    .await;

    let mut received_retries = 0;
    let _ = timeout(Duration::from_millis(900), async {
        while let Some(Ok(Message::Text(txt))) = sub_ws.next().await {
            if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                if val["op"] == "PUB" && val["id"] == "retry-1" {
                    assert_eq!(val["ack"], true);
                    received_retries += 1;
                }
            }
        }
    })
    .await;
    assert!(
        received_retries >= 2,
        "expected >= 2 deliveries when unacknowledged, got {received_retries}"
    );

    // 15. Stops retrying once ACK received
    send_json(
        &mut pub_ws,
        json!({ "id": "ack-once", "op": "PUB", "topic": "reliable.orders", "payload": { "x": 2 }, "timestamp": now_ms() }),
    )
    .await;
    let mut acked_count = 0;
    let _ = timeout(Duration::from_millis(800), async {
        while let Some(Ok(Message::Text(txt))) = sub_ws.next().await {
            if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                if val["op"] == "PUB" && val["id"] == "ack-once" {
                    acked_count += 1;
                    send_json(
                        &mut sub_ws,
                        json!({ "id": "ack-once", "op": "ACK", "timestamp": now_ms() }),
                    )
                    .await;
                }
            }
        }
    })
    .await;
    assert_eq!(acked_count, 1, "should stop retrying after ACK");

    // Ephemeral topic omits ack
    send_json(
        &mut pub_ws,
        json!({ "id": "eph-1", "op": "PUB", "topic": "ephemeral.chat", "payload": {}, "timestamp": now_ms() }),
    )
    .await;
    let eph = recv_matching(&mut sub_ws, |m| m["op"] == "PUB" && m["id"] == "eph-1", 5000).await;
    assert!(eph.get("ack").is_none());

    server.close().await;
}

// ─────────────────────────────────────────────────────────────────────────
// Suite 5: SSE Transport & CORS
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test]
async fn suite5_sse_transport_and_cors() {
    let server = VynServer::start(VynServerOptions::new().with_port(0))
        .await
        .unwrap();
    let port = server.port().unwrap();
    let client = reqwest::Client::new();

    // CORS preflight OPTIONS
    let opts = client
        .request(
            reqwest::Method::OPTIONS,
            format!("http://127.0.0.1:{port}/vynrelay/packet"),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(opts.status(), 204);
    assert_eq!(
        opts.headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("*")
    );

    // 400 on invalid JSON
    let bad_json = client
        .post(format!("http://127.0.0.1:{port}/vynrelay/packet"))
        .body("{not-json")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_json.status(), 400);

    // 404 on unknown session
    let missing_session = client
        .post(format!("http://127.0.0.1:{port}/vynrelay/packet"))
        .json(&json!({
            "clientId": "does-not-exist",
            "packet": { "id": "x1", "op": "PING", "timestamp": now_ms() }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_session.status(), 404);

    // 16. GET /vynrelay/sse streams CONNACK
    let sse_resp = client
        .get(format!("http://127.0.0.1:{port}/vynrelay/sse"))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), 200);
    assert_eq!(
        sse_resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );

    let mut stream = sse_resp.bytes_stream();
    let first_chunk = timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("SSE CONNACK timeout")
        .expect("SSE stream ended")
        .expect("SSE chunk error");
    let first_str = String::from_utf8_lossy(&first_chunk);
    let connack_json = first_str
        .trim()
        .strip_prefix("data: ")
        .expect("SSE framing must start with 'data: '");
    let connack: Value = serde_json::from_str(connack_json).unwrap();
    assert_eq!(connack["op"], "CONNACK");
    let client_id = connack["payload"]["clientId"].as_str().unwrap().to_string();

    // 17. POST /vynrelay/packet SUB + PUB delivered over SSE
    let sub_status = client
        .post(format!("http://127.0.0.1:{port}/vynrelay/packet"))
        .json(&json!({
            "clientId": client_id,
            "packet": { "id": "sse-s1", "op": "SUB", "topic": "sse.test", "timestamp": now_ms() }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sub_status.status(), 200);

    let pub_status = client
        .post(format!("http://127.0.0.1:{port}/vynrelay/packet"))
        .json(&json!({
            "clientId": client_id,
            "packet": { "id": "sse-p1", "op": "PUB", "topic": "sse.test", "payload": { "hello": "sse" }, "timestamp": now_ms() }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(pub_status.status(), 200);

    let pub_chunk = timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("SSE PUB timeout")
        .expect("SSE stream ended")
        .expect("SSE chunk error");
    let pub_str = String::from_utf8_lossy(&pub_chunk);
    let pub_json = pub_str.trim().strip_prefix("data: ").unwrap();
    let pub_pkt: Value = serde_json::from_str(pub_json).unwrap();
    assert_eq!(pub_pkt["op"], "PUB");
    assert_eq!(pub_pkt["topic"], "sse.test");
    assert_eq!(pub_pkt["payload"]["hello"], "sse");

    server.close().await;
}

// ─────────────────────────────────────────────────────────────────────────
// Suite 6: Persistence, Replay, Internal Publish & Shared Port Mode
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test]
async fn suite6_persistence_replay_internal_and_shared_port() {
    // Dedicated mode 404 check + Replay + Internal Listeners
    let server = VynServer::start(VynServerOptions::new().with_port(0))
        .await
        .unwrap();
    let port = server.port().unwrap();
    server.set_topic_config(
        "history.*",
        TopicConfig {
            persistence: true,
            ..Default::default()
        },
    );

    let listener_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&listener_hits);
    let sub_id = server.internal_subscribe(
        "history.events",
        Arc::new(move |_| {
            hits_clone.fetch_add(1, Ordering::Relaxed);
        }),
    );

    let t0 = now_ms();
    server
        .publish_with_meta("history.events", json!({ "seq": 1 }), Some("m1".into()), Some(t0 + 1))
        .await
        .unwrap();
    server
        .publish_with_meta("history.events", json!({ "seq": 2 }), Some("m2".into()), Some(t0 + 2))
        .await
        .unwrap();
    server
        .publish_with_meta("history.events", json!({ "seq": 3 }), Some("m3".into()), Some(t0 + 3))
        .await
        .unwrap();
    assert_eq!(listener_hits.load(Ordering::Relaxed), 3);

    server.internal_unsubscribe("history.events", sub_id);
    server
        .publish_with_meta("history.events", json!({ "seq": 4 }), Some("m4".into()), Some(t0 + 4))
        .await
        .unwrap();
    assert_eq!(listener_hits.load(Ordering::Relaxed), 3);

    let (mut ws, _) = connect_and_auth(port, None).await;
    send_json(
        &mut ws,
        json!({ "id": "r1", "op": "REPLAY", "topic": "history.events", "payload": { "sinceId": "m2" }, "timestamp": now_ms() }),
    )
    .await;
    let m3 = recv_matching(&mut ws, |m| m["op"] == "PUB" && m["id"] == "m3", 5000).await;
    let m4 = recv_matching(&mut ws, |m| m["op"] == "PUB" && m["id"] == "m4", 5000).await;
    assert_eq!(m3["payload"]["seq"], 3);
    assert_eq!(m4["payload"]["seq"], 4);

    send_json(
        &mut ws,
        json!({ "id": "r2", "op": "REPLAY", "topic": "history.events", "payload": { "sinceTimestamp": t0 + 3 }, "timestamp": now_ms() }),
    )
    .await;
    let m4_ts = recv_matching(&mut ws, |m| m["op"] == "PUB" && m["id"] == "m4", 5000).await;
    assert_eq!(m4_ts["payload"]["seq"], 4);

    // Unknown HTTP path in Dedicated Mode -> 404
    let client = reqwest::Client::new();
    let unknown = client
        .get(format!("http://127.0.0.1:{port}/does-not-exist"))
        .send()
        .await
        .unwrap();
    assert_eq!(unknown.status(), 404);

    server.close().await;

    // 18. Shared Port Mode with host Axum routes
    let vyn = VynServer::new(VynServerOptions::new());
    let app = Router::new()
        .route("/api/health", get(|| async { Json(json!({ "ok": true })) }))
        .merge(vyn.router());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let shared_port = listener.local_addr().unwrap().port();
    let serve_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let health: Value = client
        .get(format!("http://127.0.0.1:{shared_port}/api/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health, json!({ "ok": true }));

    let mut shared_ws = open_ws(&format!("ws://127.0.0.1:{shared_port}/vynrelay")).await;
    let connack = recv_matching(&mut shared_ws, |m| m["op"] == "CONNACK", 5000).await;
    assert!(connack["payload"]["clientId"].as_str().is_some());

    serve_task.abort();
}
