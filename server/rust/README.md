# `vynrelay-server` (Rust)

High-performance Rust implementation of the VynRelay real-time messaging server, built with Tokio and Axum. Fully conforms to [`server/SPEC.md`](../SPEC.md) for wire compatibility with all VynRelay SDKs and cross-language Redis cluster interoperability.

## Features

- **Shared Port Mode**: Mount `server.router()` onto any existing Axum `Router` (`/vynrelay`, `/vynrelay/sse`, `/vynrelay/packet`).
- **Dedicated Port Mode**: Call `VynServer::start(options)` or run the standalone binary (also accepts WS upgrades on `/`).
- **WebSocket + SSE Fallback**: Automatic CORS headers, 30s SSE keepalive `PING`, and normalized `/vynrelay/vynrelay/*` paths.
- **Auth & Topic ACL Hooks**: Async `upgrade_handler`, `auth_handler`, and `acl_handler` (`read`/`write`).
- **At-Least-Once Delivery**: Configurable `ack_required`, `ack_timeout_ms`, and `max_delivery_attempts` with wildcard `TopicConfig` matching.
- **Persistence**: `MemoryStore` (default, 1000/topic FIFO) and `RedisStore` (`vynrelay:topic:<topic>` ZSet + `vynrelay:pub:<topic>` Pub/Sub backplane).

## Standalone Usage

```bash
cargo run --manifest-path server/rust/Cargo.toml
```

Environment variables (identical to TypeScript server):

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `3000` | Port to listen on (`0.0.0.0`). |
| `PERSISTENCE` | `memory` | `memory` or `redis`. |
| `REDIS_URL` | `redis://localhost:6379` | Redis URL when `PERSISTENCE=redis`. |
| `AUTH_TOKEN` | *(unset)* | Optional static bearer token. |

## Dedicated Port Mode (Library)

```rust
use serde_json::json;
use vynrelay_server::{TopicConfig, VynServer, VynServerOptions};

#[tokio::main]
async fn main() {
    let options = VynServerOptions::new()
        .with_port(3000)
        .with_auth_handler(|token| async move {
            if token == "secret" {
                Ok(Some(json!({ "id": "admin" })))
            } else {
                Ok(None)
            }
        });

    let server = VynServer::start(options).await.unwrap();
    server.set_topic_config(
        "orders.*",
        TopicConfig {
            persistence: true,
            ack_required: true,
            max_delivery_attempts: 5,
            ..Default::default()
        },
    );

    tokio::signal::ctrl_c().await.unwrap();
    server.close().await;
}
```

## Shared Port Mode (Axum)

```rust
use axum::{routing::get, Json, Router};
use serde_json::json;
use vynrelay_server::{VynServer, VynServerOptions};

#[tokio::main]
async fn main() {
    let vyn = VynServer::new(VynServerOptions::new());
    let app = Router::new()
        .route("/api/health", get(|| async { Json(json!({ "ok": true })) }))
        .merge(vyn.router());

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
```

## Testing

```bash
cargo test --manifest-path server/rust/Cargo.toml
```

## License

MIT © [Vynelix](https://vynelix.com)
