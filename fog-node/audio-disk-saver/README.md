# audio-disk-saver

Stateful Redis Streams consumer that groups 1-second streamer audio chunks into 6-second HLS fMP4
segments, stores them in S3, and indexes them in Postgres.

## Role in the Pipeline

Audio arrives from streamers as tiny 1-second WebM/Opus packets. Browsers cannot play a live stream
made of 1-second WebM files directly over HTTP Live Streaming (HLS), and fetching thousands of
tiny files would overload storage and playback.

`audio-disk-saver` sits between Redis and storage to solve this:

- **Batches tiny chunks into 6-second segments**: It collects six consecutive 1-second packets per
  stream into one 6-second window aligned to the wall clock.
- **Repackages without re-encoding (remuxing)**: It unwraps the Opus audio frames from each 1-second
  WebM container and wraps them into a single fragmented MP4 (fMP4) file. Because the audio itself
  is not decoded or re-encoded, CPU usage stays low and audio quality stays identical.
- **Keeps a searchable table of contents**: After uploading each segment to S3 object storage, it
  records the segment's timestamp, duration, and order in Postgres (`hls_segment`). The HLS server
  reads this table to build live and DVR playlists without scanning S3.
- **Never loses or duplicates work on crash**: State lives in memory for speed, while Redis acts as
  the safety net. If the service restarts, it reloads the last saved segment number from Postgres and
  replays any unfinished audio windows from its pending (unacknowledged) Redis entries.

## How It Moves Data (and Why This Way)

For each active audio stream (identified by `streamer_id`), `audio-disk-saver` keeps one open
6-second window in memory:

1. **Read from Redis**: Consumes the `audio-streams` Redis stream through a consumer group
   (`XREADGROUP`): its own pending entries first, then new ones. Each entry has one `packet` field
   holding the unmodified binary packet. A consumer group does not keep a `streamer_id` on one
   consumer, so run a single instance per Redis stream.
2. **Assign to a 6-second window**: Computes `window_start = floor(start_timestamp / 6) * 6`.
   Using the packet's own timestamp instead of arrival time guarantees that replaying entries after a
   crash always groups the exact same chunks together.
3. **Close the window when ready**: A window closes and flushes when any of these happen:
   - Six consecutive chunks for that window have arrived (full 6-second segment).
   - A chunk arrives for a later 6-second window (closes the old window as a short segment).
   - A sequence gap (`session_seq != prev + 1`) or new session (`session_seq == 0`) is detected
     (closes the old window short and marks the next segment as an HLS discontinuity).
   - No new chunk arrives within the idle timeout (closes the partial window so live listeners do
     not wait forever when a streamer disconnects).
4. **Remux to fMP4**: Extracts raw Opus packets in sequence order and writes an fMP4 media segment
   (`<segment_start>.m4s`), plus a per-session init segment (`init-<session_start>.mp4`) on the
   first window of a session.
5. **Commit side effects in strict idempotent order**:
   1. Upload `stream-<UUID>/init-<session_start>.mp4` to S3 (first window of session only).
   2. Upload `stream-<UUID>/<segment_start>.m4s` to S3.
   3. Upsert the segment metadata row into Postgres `hls_segment` (preserving `media_seq` on
      replay).
   4. Acknowledge (`XACK`) the entries of that window, all in one command.

If a window fails to persist, its entries stay pending and are retried on the next start, as long as
they have not been trimmed from the stream by then. Entries that can never be used (invalid, late or
already trimmed) are logged and acknowledged.

Because every S3 key and Postgres primary key `(stream_id, start_ts)` is derived from the packet
timestamps, crashing between any two steps and replaying from Redis simply overwrites the same
objects and rows cleanly.

## Endpoints

- `GET /health/check`: Returns `200 OK` (`ok`) for container liveness/readiness probes.

## Configuration

- `LISTEN_ADDR`: HTTP health-check bind address (default: `0.0.0.0:8081`).
- `REDIS_HOST`: Redis host (default: `localhost`).
- `REDIS_PORT`: Redis port (default: `6379`).
- `REDIS_PASSWORD`: Redis password (default: none).
- `REDIS_DB`: Redis database number (default: `0`).
- `REDIS_STREAM`: Source Redis stream (default: `audio-streams`).
- `REDIS_GROUP`: Consumer group name (default: `audio-disk-saver`).
- `REDIS_CONSUMER`: Consumer name within the group (default: `audio-disk-saver-1`). Must stay the
  same across restarts, since pending entries are replayed per consumer name.
- `DATABASE_URL`: Postgres connection string for `hls_segment` indexing.
- `S3_ENDPOINT`: S3-compatible (RustFS) endpoint URL (default: `http://localhost:9000`).
- `S3_BUCKET`: Target bucket for stream segments (default: `real-time-streams`).
- `S3_ACCESS_KEY`: S3 access key.
- `S3_SECRET_KEY`: S3 secret key.
- `S3_REGION`: S3 region (default: `us-east-1`).
- `IDLE_TIMEOUT_MS`: Idle timeout before closing an open partial window (default: `2500`).
