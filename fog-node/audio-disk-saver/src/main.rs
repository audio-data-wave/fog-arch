mod models;
mod packet;
mod redis_stream;
mod remux;
mod storage;
mod window;

use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    time::{Duration, Instant},
};

use axum::{Router, http::StatusCode, response::IntoResponse, routing::get};
use sea_orm::Database;
use tracing::{error, info, warn};
use uuid::Uuid;
use std::sync::LazyLock;

use crate::{
    packet::PacketHeader,
    redis_stream::{Acker, EntryId, EntryPayload, RedisConfig, StreamEntry},
    remux::{OpusPacket, build_init_segment, build_media_segment, demux_webm_opus, total_duration_ms},
    storage::{S3Store, SegmentIndex, StreamSeqState},
    window::{ClosedWindow, WindowManager},
};


const DEFAULT_REDIS_HOST: &str = "localhost";
const DEFAULT_REDIS_PORT: &str = "6379";
const DEFAULT_REDIS_DB: &str = "0";
const DEFAULT_REDIS_STREAM: &str = "audio-streams";
const DEFAULT_REDIS_GROUP: &str = "audio-disk-saver";
const DEFAULT_REDIS_CONSUMER: &str = "audio-disk-saver-1";
const DEFAULT_S3_ENDPOINT: &str = "http://localhost:9000";
const DEFAULT_S3_BUCKET: &str = "real-time-streams";
const DEFAULT_S3_REGION: &str = "us-east-1";
const DEFAULT_IDLE_TIMEOUT_MS: u64 = 2500;
const IDLE_TICK_INTERVAL: Duration = Duration::from_millis(250);

const DEFAULT_API_PORT: &str = "8080";
const ENV_API_PORT: &str = "API_PORT";

pub static API_PORT: LazyLock<u16> = LazyLock::new(|| {
    std::env::var(ENV_API_PORT)
        .unwrap_or_else(|_| DEFAULT_API_PORT.to_string())
        .parse()
        .expect("API PORT must be a valid port number")
});


struct Config {
    redis: RedisConfig,
    database_url: String,
    s3_endpoint: String,
    s3_bucket: String,
    s3_access_key: String,
    s3_secret_key: String,
    s3_region: String,
    idle_timeout: Duration,
}

impl Config {
    fn from_env() -> Self {
        let idle_timeout_ms: u64 = std::env::var("IDLE_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_IDLE_TIMEOUT_MS);

        Self {
            redis: RedisConfig {
                host: std::env::var("REDIS_HOST")
                    .unwrap_or_else(|_| DEFAULT_REDIS_HOST.to_string()),
                port: std::env::var("REDIS_PORT")
                    .unwrap_or_else(|_| DEFAULT_REDIS_PORT.to_string())
                    .parse()
                    .expect("REDIS_PORT must be a valid port number"),
                password: std::env::var("REDIS_PASSWORD")
                    .ok()
                    .filter(|p| !p.is_empty()),
                db: std::env::var("REDIS_DB")
                    .unwrap_or_else(|_| DEFAULT_REDIS_DB.to_string())
                    .parse()
                    .expect("REDIS_DB must be a valid database number"),
                stream: std::env::var("REDIS_STREAM")
                    .unwrap_or_else(|_| DEFAULT_REDIS_STREAM.to_string()),
                group: std::env::var("REDIS_GROUP")
                    .unwrap_or_else(|_| DEFAULT_REDIS_GROUP.to_string()),
                consumer: std::env::var("REDIS_CONSUMER")
                    .unwrap_or_else(|_| DEFAULT_REDIS_CONSUMER.to_string()),
            },
            database_url: std::env::var("DATABASE_URL")
                .expect("DATABASE_URL environment variable must be set"),
            s3_endpoint: std::env::var("S3_ENDPOINT")
                .unwrap_or_else(|_| DEFAULT_S3_ENDPOINT.to_string()),
            s3_bucket: std::env::var("S3_BUCKET")
                .unwrap_or_else(|_| DEFAULT_S3_BUCKET.to_string()),
            s3_access_key: std::env::var("S3_ACCESS_KEY")
                .expect("S3_ACCESS_KEY environment variable must be set"),
            s3_secret_key: std::env::var("S3_SECRET_KEY")
                .expect("S3_SECRET_KEY environment variable must be set"),
            s3_region: std::env::var("S3_REGION")
                .unwrap_or_else(|_| DEFAULT_S3_REGION.to_string()),
            idle_timeout: Duration::from_millis(idle_timeout_ms),
        }
    }
}

struct PipelineState {
    s3: S3Store,
    index: SegmentIndex,
    stream_seqs: HashMap<Uuid, StreamSeqState>,
    uploaded_inits: HashSet<(Uuid, Uuid)>,
    acker: Acker,
    /// Entries held in an open window, or in one that failed to persist.
    unpersisted: HashSet<EntryId>,
}

impl PipelineState {
    async fn persist_window(&mut self, window: ClosedWindow) -> Result<(), String> {
        let mut all_packets: Vec<OpusPacket> = Vec::new();
        let mut opus_head: Option<Vec<u8>> = None;

        for chunk in &window.chunks {
            let demuxed = demux_webm_opus(&chunk.webm_bytes).map_err(|e| e.to_string())?;
            if opus_head.is_none() {
                opus_head = Some(demuxed.opus_head);
            }
            all_packets.extend(demuxed.packets);
        }

        let opus_head = opus_head.ok_or_else(|| "closed window had no chunks".to_string())?;
        let duration_ms = total_duration_ms(&all_packets);

        let seq_state = match self.stream_seqs.get(&window.stream_id).copied() {
            Some(s) => s,
            None => {
                let loaded = self
                    .index
                    .load_stream_state(window.stream_id)
                    .await
                    .map_err(|e| e.to_string())?;
                self.stream_seqs.insert(window.stream_id, loaded);
                loaded
            }
        };

        let media_seq = seq_state.next_media_seq;
        let discontinuity_seq = if window.discontinuity {
            seq_state.discontinuity_seq + 1
        } else {
            seq_state.discontinuity_seq
        };

        let init_key = format!("stream-{}/init-{}.mp4", window.stream_id, window.session_start);
        let s3_key = format!("stream-{}/{}.m4s", window.stream_id, window.segment_start);

        if window.is_first_in_session
            || !self
                .uploaded_inits
                .contains(&(window.stream_id, window.session_id))
        {
            let init_bytes = build_init_segment(&opus_head).map_err(|e| e.to_string())?;
            self.s3
                .put_object(&init_key, init_bytes, "video/mp4")
                .await
                .map_err(|e| e.to_string())?;
            self.uploaded_inits
                .insert((window.stream_id, window.session_id));
        }

        let seg_seq_u32 = (media_seq as u32).saturating_add(1);
        let seg_bytes = build_media_segment(seg_seq_u32, window.segment_start, &all_packets);
        self.s3
            .put_object(&s3_key, seg_bytes, "video/iso.segment")
            .await
            .map_err(|e| e.to_string())?;

        self.index
            .upsert_segment(
                window.stream_id,
                window.segment_start,
                duration_ms,
                media_seq,
                window.discontinuity,
                discontinuity_seq,
                s3_key.clone(),
                init_key,
            )
            .await
            .map_err(|e| e.to_string())?;

        self.stream_seqs.insert(
            window.stream_id,
            StreamSeqState {
                next_media_seq: media_seq + 1,
                discontinuity_seq,
            },
        );

        info!(
            stream_id = %window.stream_id,
            start_ts = window.segment_start,
            media_seq,
            duration_ms,
            discontinuity = window.discontinuity,
            %s3_key,
            "persisted HLS segment"
        );
        Ok(())
    }

    /// Buffers or discards one stream entry and persists any windows it closed.
    async fn handle_entry(&mut self, entry: StreamEntry, window_mgr: &mut WindowManager) {
        let StreamEntry { id, payload } = entry;
        let packet = match payload {
            EntryPayload::Packet(packet) => packet,
            EntryPayload::Trimmed => {
                warn!(entry_id = %id, "pending entry was trimmed before it was persisted, audio lost");
                self.acker.ack(vec![id]);
                return;
            }
            EntryPayload::Malformed => {
                warn!(entry_id = %id, "stream entry has no packet field");
                self.acker.ack(vec![id]);
                return;
            }
            EntryPayload::Redelivered => {
                // Unpersisted entries must stay pending; the others only need a new ack.
                if !self.unpersisted.contains(&id) {
                    self.acker.ack(vec![id]);
                }
                return;
            }
        };

        let (header, webm_bytes) = match PacketHeader::parse(&packet) {
            Ok(parsed) => parsed,
            Err(err) => {
                warn!(%err, entry_id = %id, "invalid packet header");
                self.acker.ack(vec![id]);
                return;
            }
        };

        let outcome = window_mgr.ingest(header, webm_bytes.to_vec(), id, Instant::now());
        if outcome.dropped_late {
            warn!(stream_id = %header.streamer_id, seq = header.session_seq, "dropped late packet");
            self.acker.ack(vec![id]);
        } else {
            self.unpersisted.insert(id);
        }
        self.persist_and_ack(outcome.closed).await;
    }

    /// Persists closed windows and acknowledges the entries of each one that succeeded. Entries of
    /// a failed window stay pending in Redis and are replayed on the next start.
    async fn persist_and_ack(&mut self, windows: Vec<ClosedWindow>) {
        for window in windows {
            let ids: Vec<EntryId> = window.chunks.iter().map(|c| c.entry_id).collect();
            if let Err(err) = self.persist_window(window).await {
                error!(%err, entries = ids.len(), "failed to persist window, entries stay pending");
                continue;
            }
            for id in &ids {
                self.unpersisted.remove(id);
            }
            self.acker.ack(ids);
        }
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "audio_disk_saver=info".into()),
        )
        .init();

    let cfg = Config::from_env();

    let db = Database::connect(&cfg.database_url)
        .await
        .expect("failed to connect to postgres");
    let s3 = S3Store::new(
        &cfg.s3_endpoint,
        cfg.s3_bucket.clone(),
        &cfg.s3_access_key,
        &cfg.s3_secret_key,
        &cfg.s3_region,
    );
    s3.ensure_bucket()
        .await
        .expect("failed to ensure S3 bucket exists");

    let mut entries = redis_stream::spawn_reader(&cfg.redis).expect("failed to start Redis reader");
    let acker = Acker::spawn(&cfg.redis).expect("failed to start Redis acknowledgement task");

    let app = Router::new().route("/health/check", get(health_check));
    let addr = SocketAddr::from(([0, 0, 0, 0], *API_PORT));
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    tracing::info!("Webserver running on {}", addr);
    tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            error!(%err, "health-check server error");
        }
    });

    info!(
        redis_host = %cfg.redis.host,
        redis_port = cfg.redis.port,
        redis_stream = %cfg.redis.stream,
        redis_group = %cfg.redis.group,
        redis_consumer = %cfg.redis.consumer,
        s3_bucket = %cfg.s3_bucket,
        "starting audio-disk-saver"
    );

    let mut window_mgr = WindowManager::new(cfg.idle_timeout);
    let mut pipeline = PipelineState {
        s3,
        index: SegmentIndex::new(db),
        stream_seqs: HashMap::new(),
        uploaded_inits: HashSet::new(),
        acker,
        unpersisted: HashSet::new(),
    };

    let mut idle_tick = tokio::time::interval(IDLE_TICK_INTERVAL);
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    let reader_stopped = loop {
        tokio::select! {
            _ = &mut shutdown => break false,
            _ = idle_tick.tick() => {
                let closed = window_mgr.flush_idle(Instant::now());
                pipeline.persist_and_ack(closed).await;
            }
            entry = entries.recv() => match entry {
                Some(entry) => pipeline.handle_entry(entry, &mut window_mgr).await,
                None => break true,
            }
        }
    };

    info!("flushing open windows before shutdown");
    pipeline.persist_and_ack(window_mgr.flush_all()).await;
    pipeline.acker.shutdown().await;

    if reader_stopped {
        error!("redis reader task stopped unexpectedly");
        std::process::exit(1);
    }
}

async fn health_check() -> impl IntoResponse {
    (StatusCode::OK, "ok")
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
