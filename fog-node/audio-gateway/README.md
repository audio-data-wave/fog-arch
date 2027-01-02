# audio-gateway

Stateless HTTP/WebSocket ingest gateway for streamer audio chunks.

## Stateless Design

`audio-gateway` holds no per-streamer or per-session state in memory or on disk:

- No session registry, sequence tracking, or chunk buffering/reordering is performed here.
- No WebM/Opus transcoding or segmenting happens in the gateway.
- Each binary WebSocket frame on `/audio/ingest` is validated independently for the 56-byte
  header and non-empty WebM payload, then immediately appended as-is to a Redis Stream
  (`audio-streams`): one entry per frame, with a single `packet` field holding the raw bytes.
  The `streamer_id` is the first 16 bytes of the packet.
- Downstream consumers handle ordering, deduplication, and stream assembly.
- Because no state is retained locally, any gateway instance can serve any connection or reconnect,
  allowing horizontal scaling behind a TLS-terminating reverse proxy or load balancer.

## Endpoints

- `GET /health/check`: Returns `200 OK` (`ok`) for liveness/readiness probes.
- `GET /audio/ingest` (WebSocket upgrade, `WSS` via upstream TLS proxy): Accepts binary frames
  matching:
  `[streamer_id 16 B UUID][session_id 16 B UUID][session_start i64 LE][session_seq u64 LE][start_timestamp i64 LE][WebM bytes]`

## Configuration

- `LISTEN_ADDR`: Socket address to bind (default: `0.0.0.0:4444`).
- `REDIS_HOST`: Redis host (default: `localhost`).
- `REDIS_PORT`: Redis port (default: `6379`).
- `REDIS_PASSWORD`: Redis password (default: none).
- `REDIS_DB`: Redis database number (default: `0`).
- `REDIS_STREAM`: Target Redis Stream (default: `audio-streams`).
