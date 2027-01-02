mod packet;
mod redis_stream;

use std::net::SocketAddr;

use axum::{
    Router,
    Json,
    extract::{
        State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code},
    },
    http::StatusCode,
    response::IntoResponse,
    routing::get,
};
use tracing::{error, info, warn};
use utoipa::{OpenApi, ToSchema, ToResponse};
use utoipa_swagger_ui::{Config, SwaggerUi};
use serde::Serialize;
use std::sync::LazyLock;
use crate::packet::PacketHeader;
use crate::redis_stream::{RedisConfig, StreamPublisher};

const DEFAULT_API_PORT: &str = "8080";
const ENV_API_PORT: &str = "API_PORT";
const DEFAULT_REDIS_HOST: &str = "localhost";
const DEFAULT_REDIS_PORT: &str = "6379";
const DEFAULT_REDIS_DB: &str = "0";
const DEFAULT_REDIS_STREAM: &str = "audio-streams";

const ENV_REDIS_HOST: &str = "REDIS_HOST";
const ENV_REDIS_PORT: &str = "REDIS_PORT";
const ENV_REDIS_PASSWORD: &str = "REDIS_PASSWORD";
const ENV_REDIS_DB: &str = "REDIS_DB";
const ENV_REDIS_STREAM: &str = "REDIS_STREAM";

pub static API_PORT: LazyLock<u16> = LazyLock::new(|| {
    std::env::var(ENV_API_PORT)
        .unwrap_or_else(|_| DEFAULT_API_PORT.to_string())
        .parse()
        .expect("API PORT must be a valid port number")
});

#[derive(Clone)]
struct AppState {
    publisher: StreamPublisher,
}

#[derive(Serialize, ToResponse, ToSchema)]
pub struct MsgResponse {
    pub msg: String,
}

impl MsgResponse {
    pub fn from(msg: &str) -> Self {
        Self {
            msg: msg.into()
        }
    }
}



fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "audio_gateway=info".into()),
        )
        .init();


    let redis_cfg = RedisConfig {
        host: env_or(ENV_REDIS_HOST, DEFAULT_REDIS_HOST),
        port: env_or(ENV_REDIS_PORT, DEFAULT_REDIS_PORT)
            .parse()
            .expect("REDIS_PORT must be a valid port number"),
        password: std::env::var(ENV_REDIS_PASSWORD)
            .ok()
            .filter(|password| !password.is_empty()),
        db: env_or(ENV_REDIS_DB, DEFAULT_REDIS_DB)
            .parse()
            .expect("REDIS_DB must be a valid database number"),
        stream: env_or(ENV_REDIS_STREAM, DEFAULT_REDIS_STREAM),
    };
    let publisher = StreamPublisher::new(&redis_cfg).expect("failed to create Redis publisher");

    let state = AppState { publisher };

    let app = build_router(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], *API_PORT));
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    tracing::info!("Webserver running on {}", addr);

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server error");
}

#[derive(OpenApi)]
#[openapi(
    paths(health_check, audio_ingest_ws),
    tags(
        (name = "Health", description = "Service health endpoints"),
        (name = "Audio Ingest", description = "Audio stream ingestion endpoints"),
    )
)]
struct ApiDoc;

fn build_router(state: AppState) -> Router {
    let swagger_config = Config::new(["/api-doc/openapi.json"])
        .use_base_layout()
        .deep_linking(true);

    Router::new()
        .merge(
            SwaggerUi::new("/swagger-ui")
                .url("/api-doc/openapi.json", ApiDoc::openapi())
                .config(swagger_config),
        )
        .route("/health/check", get(health_check))
        .route("/audio/ingest", get(audio_ingest_ws))
        .with_state(state)
}

#[utoipa::path(
    get,
    path = "/health/check",
    responses(
        (status = OK, body = MsgResponse, description = "Service is healthy")
    ),
    tag = "Health",
    summary = "Health check",
)]
async fn health_check() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(MsgResponse {
            msg: "Server is up and running".into()
        })
    )
}

#[utoipa::path(
    get,
    path = "/audio/ingest",
    responses(
        (status = SWITCHING_PROTOCOLS, description = "Switching Protocols to WebSocket")
    ),
    tag = "Audio Ingest",
    summary = "Ingest streamer audio packets",
    description = "WebSocket endpoint accepting binary frames in `[streamer_id 16 B UUID][session_id 16 B UUID][session_start i64 LE][session_seq u64 LE][start_timestamp i64 LE][WebM bytes]` format and publishing them to a Redis Stream.",
)]
async fn audio_ingest_ws(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ingest_socket(socket, state))
}

async fn handle_ingest_socket(mut socket: WebSocket, state: AppState) {
    while let Some(msg_result) = socket.recv().await {
        let msg = match msg_result {
            Ok(m) => m,
            Err(err) => {
                warn!(%err, "websocket receive error");
                break;
            }
        };

        match msg {
            Message::Binary(payload) => {
                let header = match PacketHeader::parse(&payload) {
                    Ok(h) => h,
                    Err(err) => {
                        warn!(%err, "invalid audio packet received");
                        let _ = socket
                            .send(Message::Close(Some(CloseFrame {
                                code: close_code::UNSUPPORTED,
                                reason: err.to_string().into(),
                            })))
                            .await;
                        break;
                    }
                };

                if let Err(err) = state.publisher.publish(&payload).await {
                    error!(%err, seq = header.session_seq, "failed to append audio packet to redis");
                    let _ = socket
                        .send(Message::Close(Some(CloseFrame {
                            code: close_code::ERROR,
                            reason: "redis publish failed".into(),
                        })))
                        .await;
                    break;
                }
            }
            Message::Text(_) => {
                warn!("unexpected text frame on /audio/ingest");
                let _ = socket
                    .send(Message::Close(Some(CloseFrame {
                        code: close_code::UNSUPPORTED,
                        reason: "binary frames only".into(),
                    })))
                    .await;
                break;
            }
            Message::Close(_) => break,
            Message::Ping(_) | Message::Pong(_) => {}
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    info!("shutdown signal received");
}
