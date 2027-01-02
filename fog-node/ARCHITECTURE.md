# Architecture

> High-level overview of the project structure, tech stack, and how everything connects.

Scalable microservices architecture for real-time audio ingestion, acoustic event classification,
and HLS DVR playback.

## 01 System Overview

Main services and storage components:

- **Frontend**: React SPA (`hls.js`, TanStack) served by Nginx.
- **Audio Gateway**: Stateless REST and WebSocket API; receives streamer audio chunks and appends
  them to a Redis Stream. Also trims entries older than 15 minutes.
- **Redis Streams**: Lightweight message broker, chosen over Kafka to fit a Raspberry Pi 5 (8 GB).
  Holds all raw chunks in one stream, `audio-streams`; each consuming service reads it through its
  own consumer group.
- **Audio Disk Saver**: Stateful Rust consumer; groups 1-second Opus/WebM packets into aligned
  6-second windows, remuxes each window to an fMP4 segment in S3, and indexes it in Postgres.
  Rebuilds in-memory windows from its pending (unacknowledged) Redis entries on crash.
- **Audio Classifier**: Stateful consumer; reads chunks from Redis through its own consumer group
  to detect acoustic events and publishes notifications on a separate stream.
- **HLS Server**: Serves S3 segments over HTTP/HLS; builds live and DVR playlists from the
  Postgres `hls_segment` index.
- **Core Backend**: Axum + SeaORM REST API for metadata, batch audio analysis, and custom
  reference sounds.
- **Postgres**: Relational database storing application metadata and the `hls_segment` index.
- **RustFS (S3)**: Object storage with bucket `real-time-streams` for stream segments and
  per-dataset buckets (`acustic-classification-dataset-1` through
  `acustic-classification-dataset-n`).

```mermaid
flowchart LR
    subgraph Input [External Streamers]
        S1[stream 1]
        S2[stream 2]
        SN[stream n]
    end

    AG[audio gateway]
    R[(redis streams)]
    ADS[audio disk saver]
    AC[audio classifier]
    S3B[(S3 real-time-streams)]
    PG[(postgres)]
    HS[HLS server]
    HLS([HTTP / HLS])

    S1 --> AG
    S2 --> AG
    SN --> AG

    AG -->|XADD| R
    R -->|consumer group| ADS
    R -->|consumer group| AC
    ADS --> S3B
    ADS -->|segment index| PG

    S3B --> HS
    PG --> HS
    HS --> HLS
```

```mermaid
flowchart TD
    subgraph Frontend ["Frontend (React)"]
        nginx["Nginx"]
    end

    hls["hls-server"]
    core["core-backend"]
    pg[("Postgres")]
    s3_streams[("S3<br/>bucket: real-time-streams")]
    s3_datasets[("S3<br/>buckets: acoustic classification datasets")]

    nginx --> hls
    nginx --> core
    hls --> s3_streams
    core --> pg
    hls -->|segment index| pg
    core --> s3_datasets
```

## 02 Tech Stack

- **Frontend**: React, TanStack, `hls.js`, Nginx
- **Services**: Rust (Python only as a justified exception; lacks compiler feedback loop)
- **REST APIs**: Axum, SeaORM (no hardcoded SQL queries; always use ORM queries)
- **Message Queue**: Redis Streams
- **Database**: PostgreSQL
- **Object Storage**: RustFS (S3-compatible)
- **Deployment**: Docker Compose
- **UI Prototyping**: HTML, CSS, and JS in `ui-design/`

## 03 Project Structure

Repository layout:

```text
/
├── docs/                    # Architecture decisions (ADRs) and concept notes
├── experiments/             # Standalone PoCs and benchmarks
├── simulate-real-streamers/ # Streamer simulator, frontend, and test suite
├── skills/                  # Agent skills and conventions
├── ui-design/               # Static HTML/CSS/JS UI prototypes
├── ARCHITECTURE.md          # System blueprint
├── PRD.md                   # Product requirements
└── README.md                # Project overview
```

Standard Rust service layout:

```text
<service>/
├── Cargo.lock
├── Cargo.toml
├── Dockerfile
├── docs/                    # REST API documentation (Swagger, Markdown)
├── scripts -> ../scripts    # Script to convert Swagger JSON to Markdown
└── src/
    ├── main.rs
    ├── endpoints.rs
    ├── models/              # SeaORM structs
    │   ├── mod.rs
    │   └── <model>.rs
    ├── routes/              # CRUD operations grouped by resource (split into folder if large)
    │   ├── mod.rs
    │   └── <group>.rs
    └── utils/               # External service clients and shared helpers
        ├── mod.rs
        ├── db_utils.rs
        └── vault_utils.rs
```

## 04 Data Flow

1. Streamer sends 1-second Opus/WebM audio packets over WebSocket.
2. `audio-gateway` appends each packet to the Redis stream `audio-streams` (`XADD`, one `packet`
   field holding the unmodified binary frame).
3. `audio-disk-saver` reads its consumer group and groups packets per stream into aligned
   6-second windows, remuxes each closed window to fMP4 (`.m4s` plus per-session
   `init-<session_start>.mp4`) in S3, and upserts `hls_segment` in Postgres before acknowledging
   the entries (`XACK`).
4. `audio-classifier` consumes the same Redis stream through its own consumer group and emits
   acoustic-event notifications on a separate stream.
5. User interacts with the frontend (`hls.js`) to play the live edge or seek the DVR cursor to a
   past timestamp.
6. `hls-server` builds `live.m3u8`, `dvr.m3u8`, and `segments` JSON from Postgres `hls_segment`
   and streams segment bytes from S3.

### Audio Disk Saver State & Stream Indexing

```mermaid
flowchart TD
    R_S[("Redis Stream<br/>audio-streams")] -->|"XREADGROUP: own pending<br/>entries first, then new"| W["In-Memory Open Window<br/>one per stream"]
    PG_R[("Postgres: hls_segment")] -->|"on restart: load last media_seq"| W

    W -->|"close: 6th chunk, seq gap,<br/>new session, or idle timeout"| R["Remux Opus packets<br/>WebM to fMP4"]
    R -->|"1. upload init (if new session)<br/>and segment .m4s"| S3[("S3: real-time-streams")]
    S3 -->|"2. upsert (stream_id, start_ts)<br/>media_seq, discontinuity_seq"| PG_W[("Postgres: hls_segment")]
    PG_W -->|"3. XACK the entries<br/>of the persisted window"| R_S

    PG_W -->|"read segment index"| HS["hls-server"]
    S3 -->|"stream bytes"| HS
```

### Redis Streams: Retention, Memory & Durability

- **Retention**: 15 minutes (`REDIS_STREAM_RETENTION_MS`). `audio-gateway` runs a periodic
  `XTRIM MINID`, separate from publishing. Trimming ignores consumer progress, so a consumer that is
  down for longer than the retention period loses the oldest audio.
- **Memory**: The whole retained stream lives in RAM, capped at 512 MB (`maxmemory`). With
  `noeviction`, a full Redis rejects new packets (the gateway closes the streamer's WebSocket)
  instead of silently evicting stored audio. Trimming still works when full, so Redis recovers by
  itself.
- **Durability**: Append-only file on the `redis-data` volume, synced every second; a power loss can
  lose about the last second of audio.
- **Ordering**: A consumer group hands entries to any free consumer and does not keep one
  `stream_id` on one instance, so `audio-disk-saver` must run as a single instance per stream key.


## 05 Scalability & Future Considerations

- [ ] Decide idle timeout value for closing partial windows on inactive streams
- [ ] Decide whether DVR playback continues into the live edge or ends with `EXT-X-ENDLIST`
- [ ] Define DVR bar-chart histogram contract and verify `hls.js` seek via `EXT-X-PROGRAM-DATE-TIME`
- [ ] Scale `audio-disk-saver` and `audio-classifier` horizontally by sharding `audio-streams` into
      several Redis streams by hash of `stream_id`, with one consumer instance per shard
- [ ] Size Redis `maxmemory` for the expected number of concurrent streamers
- [ ] Scale `hls-server` independently from `core-backend` for listener spikes

### Out of Scope

- Kubernetes (K8s)
- Safari / Apple device HLS support
- User accounts, authorization, and device ownership
