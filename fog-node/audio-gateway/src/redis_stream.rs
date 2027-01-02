use std::{sync::Arc, time::Duration};

use redis::{
    AsyncCommands, Client, ConnectionAddr, IntoConnectionInfo, RedisConnectionInfo, RedisError,
    RedisResult, RetryMethod,
    aio::{ConnectionManager, ConnectionManagerConfig},
};
use tokio::time::{sleep, timeout};
use tracing::warn;

/// Name of the single entry field that holds the raw binary packet. Consumers rely on it.
const PACKET_FIELD: &str = "packet";

/// Upper bound for storing one packet, retries included.
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const RETRY_DELAY: Duration = Duration::from_millis(500);
/// Kept well below `PUBLISH_TIMEOUT`, so that a recovered Redis is noticed before packets fail.
const RECONNECT_DELAY_MAX: Duration = Duration::from_secs(1);

/// Redis connection settings and the target stream.
pub struct RedisConfig {
    pub host: String,
    pub port: u16,
    pub password: Option<String>,
    pub db: i64,
    pub stream: String,
}

/// Appends audio packets to a Redis Stream. Clones share one multiplexed connection.
#[derive(Clone)]
pub struct StreamPublisher {
    conn: ConnectionManager,
    stream: Arc<str>,
}

impl StreamPublisher {
    /// Prepares the publisher without connecting: the connection is opened on first use and
    /// re-established when lost, so the gateway can start before Redis is reachable.
    pub fn new(cfg: &RedisConfig) -> Result<Self, String> {
        let mut settings = RedisConnectionInfo::default().set_db(cfg.db);
        if let Some(password) = &cfg.password {
            settings = settings.set_password(password);
        }
        let info = ConnectionAddr::Tcp(cfg.host.clone(), cfg.port)
            .into_connection_info()
            .map_err(|e| e.to_string())?
            .set_redis_settings(settings);

        let manager_cfg = ConnectionManagerConfig::new()
            .set_connection_timeout(Some(CONNECTION_TIMEOUT))
            .set_response_timeout(Some(PUBLISH_TIMEOUT))
            .set_max_delay(RECONNECT_DELAY_MAX);
        let conn = Client::open(info)
            .and_then(|client| client.get_connection_manager_lazy(manager_cfg))
            .map_err(|e| e.to_string())?;

        Ok(Self {
            conn,
            stream: Arc::from(cfg.stream.as_str()),
        })
    }

    /// Appends one unmodified packet to the stream and waits until Redis has accepted it.
    ///
    /// Connection failures are retried until `PUBLISH_TIMEOUT`. If the connection breaks after
    /// Redis stored the packet but before it replied, the retry stores the packet a second time;
    /// consumers deduplicate by `session_seq`.
    pub async fn publish(&self, packet: &[u8]) -> Result<(), String> {
        let append_with_retry = async {
            loop {
                match self.append(packet).await {
                    Ok(()) => return Ok(()),
                    Err(err) if is_transient(&err) => {
                        warn!(%err, "redis append failed, retrying");
                        sleep(RETRY_DELAY).await;
                    }
                    Err(err) => return Err(err.to_string()),
                }
            }
        };

        timeout(PUBLISH_TIMEOUT, append_with_retry)
            .await
            .unwrap_or_else(|_| Err(format!("no success within {PUBLISH_TIMEOUT:?}")))
    }

    async fn append(&self, packet: &[u8]) -> RedisResult<()> {
        let mut conn = self.conn.clone();
        let _id: String = conn
            .xadd(&*self.stream, "*", &[(PACKET_FIELD, packet)])
            .await?;
        Ok(())
    }
}

/// Permanent rejections, such as a full Redis (`OOM`), must reach the streamer immediately.
fn is_transient(err: &RedisError) -> bool {
    !matches!(err.retry_method(), RetryMethod::NoRetry)
}
