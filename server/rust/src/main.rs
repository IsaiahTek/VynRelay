use std::env;
use std::sync::Arc;

use serde_json::json;
use tracing::{error, info};
use vynrelay_server::{MemoryStore, PersistenceAdapter, RedisStore, VynServer, VynServerOptions};

#[tokio::main]
async fn main() {
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let port: u16 = env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3000);
    let persistence_type = env::var("PERSISTENCE").unwrap_or_else(|_| "memory".to_string());
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379".to_string());
    let auth_token = env::var("AUTH_TOKEN").ok().filter(|s| !s.is_empty());

    let persistence: Arc<dyn PersistenceAdapter> = if persistence_type == "redis" {
        info!("[VynRelay] Using Redis persistence at {redis_url}");
        match RedisStore::new(&redis_url) {
            Ok(store) => Arc::new(store),
            Err(err) => {
                error!("[VynRelay] Failed to initialize RedisStore: {err}");
                std::process::exit(1);
            }
        }
    } else {
        info!("[VynRelay] Using In-Memory persistence");
        Arc::new(MemoryStore::new())
    };

    let mut options = VynServerOptions::new()
        .with_port(port)
        .with_persistence(persistence);

    let secure_mode = auth_token.is_some();
    if let Some(expected_token) = auth_token {
        options = options.with_auth_handler(move |token| {
            let expected = expected_token.clone();
            async move {
                if token == expected {
                    Ok(Some(json!(true)))
                } else {
                    Ok(None)
                }
            }
        });
    }

    let server = match VynServer::start(options).await {
        Ok(s) => s,
        Err(err) => {
            error!("[VynRelay] Fatal error during startup: {err}");
            std::process::exit(1);
        }
    };

    info!("[VynRelay] Server is matching hierarchical topics with reliability enabled.");
    info!(
        "[VynRelay] Listening on ws://0.0.0.0:{}",
        server.port().unwrap_or(port)
    );
    info!(
        "[VynRelay] Auth Mode: {}",
        if secure_mode {
            "SECURE (Token Required)"
        } else {
            "OPEN (No Token)"
        }
    );

    if let Err(err) = tokio::signal::ctrl_c().await {
        error!("[VynRelay] Failed waiting for shutdown signal: {err}");
    }
    server.close().await;
}
