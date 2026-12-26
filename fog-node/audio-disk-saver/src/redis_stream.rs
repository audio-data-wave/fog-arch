use std::{fmt, time::Duration};

use redis::{
    AsyncConnectionConfig, Client, ConnectionAddr, IntoConnectionInfo, ProtocolVersion,
    RedisConnectionInfo, RedisResult, Value, aio::MultiplexedConnection,
};
use tokio::{sync::mpsc, task::JoinHandle, time::sleep};
use tracing::{error, info, warn};

/// Name of the single entry field that holds the raw binary packet.
const PACKET_FIELD: &[u8] = b"packet";

/// Entries requested per read. Kept small, together with `CHANNEL_CAPACITY`, because every
/// buffered entry holds one second of audio in memory.
const READ_COUNT: usize = 16;
const CHANNEL_CAPACITY: usize = 16;

const READ_BLOCK: Duration = Duration::from_secs(5);
/// Must exceed `READ_BLOCK`: the client's default (500 ms) would cut off every blocking read. It is
/// still finite, so that a silently dead connection gets noticed.
const READ_RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
const ACK_RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

const RETRY_DELAY_MIN: Duration = Duration::from_millis(250);
const RETRY_DELAY_MAX: Duration = Duration::from_secs(5);
const ACK_RETRY_DELAY: Duration = Duration::from_secs(1);
const ACK_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

/// Redis connection settings and the consumer group identity of this instance.
#[derive(Clone)]
pub struct RedisConfig {
    pub host: String,
    pub port: u16,
    pub password: Option<String>,
    pub db: i64,
    pub stream: String,
    pub group: String,
    pub consumer: String,
}

impl RedisConfig {
    fn client(&self) -> Result<Client, String> {
        // RESP2 is pinned because `parse_read_reply` relies on its reply layout.
        let mut settings = RedisConnectionInfo::default()
            .set_db(self.db)
            .set_protocol(ProtocolVersion::RESP2);
        if let Some(password) = &self.password {
            settings = settings.set_password(password);
        }
        let info = ConnectionAddr::Tcp(self.host.clone(), self.port)
            .into_connection_info()
            .map_err(|e| e.to_string())?
            .set_redis_settings(settings);
        Client::open(info).map_err(|e| e.to_string())
    }
}

/// Redis Stream entry ID (`<milliseconds>-<sequence>`), ordered like the stream itself.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EntryId {
    ms: u64,
    seq: u64,
}

impl EntryId {
    #[cfg(test)]
    pub fn new(ms: u64, seq: u64) -> Self {
        Self { ms, seq }
    }

    fn parse(raw: &[u8]) -> Option<Self> {
        let (ms, seq) = std::str::from_utf8(raw).ok()?.split_once('-')?;
        Some(Self {
            ms: ms.parse().ok()?,
            seq: seq.parse().ok()?,
        })
    }
}

impl fmt::Display for EntryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

/// What a delivered stream entry carries.
#[derive(Debug, PartialEq, Eq)]
pub enum EntryPayload {
    /// Raw binary packet, header included.
    Packet(Vec<u8>),
    /// The entry was still pending, but its data has already been trimmed from the stream.
    Trimmed,
    /// The entry has no `packet` field.
    Malformed,
    /// The entry was already forwarded by this process. Redis delivers it again when it lost the
    /// delivery record, e.g. the last second of its append-only file, or the whole group.
    Redelivered,
}

/// A stream entry delivered to this consumer.
#[derive(Debug, PartialEq, Eq)]
pub struct StreamEntry {
    pub id: EntryId,
    pub payload: EntryPayload,
}

/// Starts the reader task and returns the bounded channel it forwards entries to.
///
/// Reading happens in its own task because a blocking `XREADGROUP` is not cancel-safe: dropping it
/// halfway can lose a reply whose entries Redis already marked as delivered.
pub fn spawn_reader(cfg: &RedisConfig) -> Result<mpsc::Receiver<StreamEntry>, String> {
    let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
    let reader = StreamReader {
        client: cfg.client()?,
        cfg: cfg.clone(),
        conn: None,
        last_id: EntryId::default(),
        replaying: true,
    };
    tokio::spawn(reader.run(tx));
    Ok(rx)
}

struct StreamReader {
    client: Client,
    cfg: RedisConfig,
    conn: Option<MultiplexedConnection>,
    /// Last entry forwarded by this process; nothing at or before it is forwarded again.
    last_id: EntryId,
    /// `true` while reading this consumer's own pending entries instead of new ones.
    replaying: bool,
}

impl StreamReader {
    async fn run(mut self, tx: mpsc::Sender<StreamEntry>) {
        let mut retry_delay = RETRY_DELAY_MIN;
        loop {
            let entries = match self.read_batch().await {
                Ok(entries) => entries,
                Err(err) => {
                    warn!(%err, ?retry_delay, "redis read failed, retrying");
                    self.conn = None;
                    // The lost reply may have contained entries. They are pending now, and `>`
                    // never returns them again, so go through the pending entries first.
                    self.replaying = true;
                    sleep(retry_delay).await;
                    retry_delay = (retry_delay * 2).min(RETRY_DELAY_MAX);
                    continue;
                }
            };
            retry_delay = RETRY_DELAY_MIN;

            if self.replaying && entries.is_empty() {
                info!(last_id = %self.last_id, "no more pending entries, reading new ones");
                self.replaying = false;
            }
            for mut entry in entries {
                if entry.id > self.last_id {
                    self.last_id = entry.id;
                } else {
                    entry.payload = EntryPayload::Redelivered;
                }
                if tx.send(entry).await.is_err() {
                    return; // The main loop is gone: shutting down.
                }
            }
        }
    }

    /// Reads the next entries; an empty result means none are available right now.
    async fn read_batch(&mut self) -> Result<Vec<StreamEntry>, String> {
        let conn = connected(&mut self.conn, &self.client, READ_RESPONSE_TIMEOUT).await?;

        let mut cmd = redis::cmd("XREADGROUP");
        cmd.arg("GROUP")
            .arg(&self.cfg.group)
            .arg(&self.cfg.consumer);
        cmd.arg("COUNT").arg(READ_COUNT);
        if self.replaying {
            cmd.arg("STREAMS")
                .arg(&self.cfg.stream)
                .arg(self.last_id.to_string());
        } else {
            cmd.arg("BLOCK").arg(READ_BLOCK.as_millis() as u64);
            cmd.arg("STREAMS").arg(&self.cfg.stream).arg(">");
        }

        let reply: RedisResult<Value> = cmd.query_async(conn).await;
        match reply {
            Ok(reply) => parse_read_reply(reply),
            // First start, or Redis lost its data. The group is created only when it is missing,
            // since `XGROUP CREATE` is refused while Redis is at `maxmemory`, unlike reads.
            Err(err) if err.code() == Some("NOGROUP") => {
                self.create_group().await?;
                Ok(Vec::new())
            }
            Err(err) => Err(err.to_string()),
        }
    }

    async fn create_group(&mut self) -> Result<(), String> {
        let conn = connected(&mut self.conn, &self.client, READ_RESPONSE_TIMEOUT).await?;
        let created: RedisResult<()> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(&self.cfg.stream)
            .arg(&self.cfg.group)
            .arg("0")
            .arg("MKSTREAM")
            .query_async(conn)
            .await;
        match created {
            Ok(()) => {
                info!(stream = %self.cfg.stream, group = %self.cfg.group, "created consumer group");
                Ok(())
            }
            Err(err) if err.code() == Some("BUSYGROUP") => Ok(()),
            Err(err) => Err(err.to_string()),
        }
    }
}

/// Acknowledges entries from a background task, so that a slow or unreachable Redis never delays
/// ingestion. Failed acknowledgements are kept and retried.
pub struct Acker {
    tx: mpsc::UnboundedSender<Vec<EntryId>>,
    task: JoinHandle<()>,
}

impl Acker {
    /// Starts the acknowledgement task on its own connection.
    pub fn spawn(cfg: &RedisConfig) -> Result<Self, String> {
        // Unbounded is fine: it only carries IDs, and without Redis no new entries arrive either.
        let (tx, rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(run_acker(cfg.client()?, cfg.clone(), rx));
        Ok(Self { tx, task })
    }

    /// Queues entries for acknowledgement. IDs passed together are acknowledged atomically.
    pub fn ack(&self, ids: Vec<EntryId>) {
        if self.tx.send(ids).is_err() {
            error!("redis acknowledgement task is not running, entries stay pending");
        }
    }

    /// Sends the remaining acknowledgements, giving up after a short timeout.
    pub async fn shutdown(self) {
        drop(self.tx);
        if tokio::time::timeout(ACK_SHUTDOWN_TIMEOUT, self.task)
            .await
            .is_err()
        {
            warn!("could not acknowledge all entries before shutdown, they will be replayed");
        }
    }
}

async fn run_acker(
    client: Client,
    cfg: RedisConfig,
    mut rx: mpsc::UnboundedReceiver<Vec<EntryId>>,
) {
    let mut conn = None;
    let mut unacked: Vec<EntryId> = Vec::new();
    loop {
        if unacked.is_empty() {
            match rx.recv().await {
                Some(ids) => unacked = ids,
                None => return,
            }
        }
        while let Ok(ids) = rx.try_recv() {
            unacked.extend(ids);
        }

        match send_ack(&mut conn, &client, &cfg, &unacked).await {
            Ok(()) => unacked.clear(),
            Err(err) => {
                warn!(%err, entries = unacked.len(), "failed to acknowledge entries, will retry");
                conn = None;
                sleep(ACK_RETRY_DELAY).await;
            }
        }
    }
}

/// Acknowledges all `ids` in one command. Splitting them could acknowledge only part of a window,
/// and a crash at that point would replay the rest as a different, overlapping segment.
async fn send_ack(
    conn: &mut Option<MultiplexedConnection>,
    client: &Client,
    cfg: &RedisConfig,
    ids: &[EntryId],
) -> Result<(), String> {
    let conn = connected(conn, client, ACK_RESPONSE_TIMEOUT).await?;
    let mut cmd = redis::cmd("XACK");
    cmd.arg(&cfg.stream).arg(&cfg.group);
    for id in ids {
        cmd.arg(id.to_string());
    }
    cmd.query_async(conn).await.map_err(|e| e.to_string())
}

/// Returns the open connection, or establishes a new one.
async fn connected<'a>(
    conn: &'a mut Option<MultiplexedConnection>,
    client: &Client,
    response_timeout: Duration,
) -> Result<&'a mut MultiplexedConnection, String> {
    if conn.is_none() {
        let config = AsyncConnectionConfig::new().set_response_timeout(Some(response_timeout));
        let new_conn = client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .map_err(|e| e.to_string())?;
        *conn = Some(new_conn);
    }
    conn.as_mut()
        .ok_or_else(|| "no redis connection".to_string())
}

/// Parses the `XREADGROUP` reply for a single stream: `[[key, [[id, [field, value, ...]], ...]]]`.
///
/// Done by hand instead of with the crate's `StreamReadReply`, which copies the audio while parsing
/// and rejects the whole batch if a single entry has a field name that is not valid UTF-8.
fn parse_read_reply(reply: Value) -> Result<Vec<StreamEntry>, String> {
    let streams = match reply {
        Value::Nil => return Ok(Vec::new()), // BLOCK timed out
        Value::Array(streams) => streams,
        _ => return Err("unexpected XREADGROUP reply".to_string()),
    };

    let mut parsed = Vec::new();
    for stream in streams {
        let Value::Array(key_and_entries) = stream else {
            return Err("unexpected stream in XREADGROUP reply".to_string());
        };
        let Some(Value::Array(entries)) = key_and_entries.into_iter().nth(1) else {
            return Err("missing entries in XREADGROUP reply".to_string());
        };
        for entry in entries {
            parsed.push(parse_entry(entry)?);
        }
    }
    Ok(parsed)
}

fn parse_entry(entry: Value) -> Result<StreamEntry, String> {
    let Value::Array(parts) = entry else {
        return Err("unexpected entry in XREADGROUP reply".to_string());
    };
    let mut parts = parts.into_iter();
    let id = match parts.next() {
        Some(Value::BulkString(raw)) => EntryId::parse(&raw),
        _ => None,
    }
    .ok_or_else(|| "invalid entry ID in XREADGROUP reply".to_string())?;

    let payload = match parts.next() {
        Some(Value::Array(fields)) => find_packet(fields),
        _ => EntryPayload::Trimmed,
    };
    Ok(StreamEntry { id, payload })
}

fn find_packet(fields: Vec<Value>) -> EntryPayload {
    let mut fields = fields.into_iter();
    while let (Some(name), Some(value)) = (fields.next(), fields.next()) {
        if let (Value::BulkString(name), Value::BulkString(packet)) = (name, value)
            && name == PACKET_FIELD
        {
            return EntryPayload::Packet(packet);
        }
    }
    EntryPayload::Malformed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(bytes: &[u8]) -> Value {
        Value::BulkString(bytes.to_vec())
    }

    #[test]
    fn entry_ids_are_ordered_numerically() {
        let id = EntryId::parse(b"1764064800000-9").expect("valid ID");
        assert_eq!(id.to_string(), "1764064800000-9");
        assert!(id < EntryId::new(1_764_064_800_000, 10));
        assert!(id < EntryId::new(1_764_064_800_001, 0));
        assert_eq!(EntryId::parse(b"1764064800000"), None);
        assert_eq!(EntryId::parse(b"a-b"), None);
    }

    #[test]
    fn parses_packets_trimmed_and_malformed_entries() {
        let entries = Value::Array(vec![
            Value::Array(vec![
                bulk(b"1-0"),
                Value::Array(vec![bulk(b"packet"), bulk(&[0xFF, 0x00])]),
            ]),
            Value::Array(vec![bulk(b"2-0"), Value::Nil]),
            Value::Array(vec![
                bulk(b"3-0"),
                Value::Array(vec![bulk(&[0xFF]), bulk(b"x")]),
            ]),
        ]);
        let reply = Value::Array(vec![Value::Array(vec![bulk(b"audio-streams"), entries])]);

        let parsed = parse_read_reply(reply).expect("valid reply");
        let expected = [
            EntryPayload::Packet(vec![0xFF, 0x00]),
            EntryPayload::Trimmed,
            EntryPayload::Malformed,
        ];
        assert_eq!(parsed.len(), expected.len());
        for (i, (entry, payload)) in parsed.into_iter().zip(expected).enumerate() {
            assert_eq!(entry.id, EntryId::new(i as u64 + 1, 0));
            assert_eq!(entry.payload, payload);
        }
    }

    #[test]
    fn block_timeout_is_an_empty_read() {
        assert_eq!(parse_read_reply(Value::Nil), Ok(Vec::new()));
        assert!(parse_read_reply(Value::Okay).is_err());
    }
}
