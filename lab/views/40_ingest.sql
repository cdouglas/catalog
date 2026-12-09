-- The ingest benchmark (IngestRun). Per run: how far its measured pass got in its time, and its
-- rates in records/s: folding alone (replay, and building the state after each batch) and with its
-- compactions (GC record and checkpoint encode), over the run and over its second half, where the
-- JIT is warm and the tables have reached the snapshots they retain.
CREATE OR REPLACE TABLE ingest_metrics AS
WITH w AS (
  SELECT run_id, position, records, record_bytes, fold_ms, compact_ms, committed_bytes,
         max(position) OVER (PARTITION BY run_id) AS last
  FROM windows)
SELECT
  run_id,
  max(position) AS ingested,
  sum(record_bytes) / sum(records) AS record_bytes,
  sum(records) / (sum(fold_ms) / 1000) AS fold_records_s,
  sum(records) / ((sum(fold_ms) + sum(compact_ms)) / 1000) AS records_s,
  sum(records) FILTER (WHERE position > last / 2)
    / (sum(fold_ms) FILTER (WHERE position > last / 2) / 1000) AS fold_records_s_late,
  sum(records) FILTER (WHERE position > last / 2)
    / (sum(fold_ms + compact_ms) FILTER (WHERE position > last / 2) / 1000) AS records_s_late,
  sum(compact_ms) / (sum(fold_ms) + sum(compact_ms)) AS compact_share,
  max(committed_bytes) AS committed_bytes
FROM w
GROUP BY run_id;

-- Per run, its compactions: how many, the last checkpoint's bytes (and the committed set's share),
-- the mean time to encode one and to decode one (a cold reader), and how the checkpoint grew per
-- record ingested between the first compaction and the last.
CREATE OR REPLACE TABLE ingest_compaction_metrics AS
SELECT
  run_id,
  count(*) AS compactions,
  arg_max(checkpoint_bytes, position) AS last_checkpoint_bytes,
  arg_max(committed_bytes, position) AS last_committed_bytes,
  avg(encode_ms) AS encode_ms,
  avg(decode_ms) AS decode_ms,
  (arg_max(checkpoint_bytes, position) - arg_min(checkpoint_bytes, position))
    / nullif(max(position) - min(position), 0) AS checkpoint_bytes_per_record
FROM compactions
GROUP BY run_id;

-- Per ingest run, the paging its checkpoints ran (docs/SNAPSHOT_PAGING.md, COMMITTED_PAGING.md):
-- its snapshot paging, the log's unless the run set its own (snapshot_paging off, or
-- <block>/<window>), the log's being what its checkpoint or first record fixed (the trace's or capture's snapshot_block; a
-- capture that recorded none ran the catalog's default then: 256 from 2026-11-06, none before);
-- and the committed set's, the run's own (committed page; keep, the default, and discard page
-- nothing). paging is 'on' where both page, 'off' where neither does, else the one that does
-- ('snapshots' or 'committed').
CREATE OR REPLACE VIEW ingest_paging AS
WITH r AS (
  SELECT run_id,
         CASE WHEN snapshot_paging = 'off' THEN 0
              WHEN snapshot_paging LIKE '%/%'
                THEN CAST(split_part(snapshot_paging, '/', 1) AS INTEGER)
              ELSE coalesce(snapshot_block,
                            CASE WHEN json_extract_string(manifest, '$.capture.manifest.started')
                                      >= '2026-11-06' THEN 256 ELSE 0 END) END AS snapshot_block,
         coalesce("committed", 'keep') AS "committed"
  FROM runs
  WHERE source = 'ingest')
SELECT run_id, snapshot_block, "committed",
       snapshot_block > 0 AS snapshots_paged,
       "committed" = 'page' AS committed_paged,
       CASE WHEN snapshot_block > 0 AND "committed" = 'page' THEN 'on'
            WHEN snapshot_block = 0 AND "committed" <> 'page' THEN 'off'
            WHEN "committed" = 'page' THEN 'committed'
            ELSE 'snapshots' END AS paging
FROM r;

-- Per ingest run and compaction, the checkpoint at its position, with the run's paging: records
-- is the records ingested before it (an oracle trace's are all committed: oracle true; a
-- contended trace's or a capture's include those replay rejected), and the checkpoint's bytes
-- whole and in parts (the committed set's, the state's, inline tables' history: their metadata,
-- lists, pool and sealed blocks' references), and its digest (checkpoint_sha256, since 2026-12-09:
-- two runs' checkpoints at a position compare byte for byte). Beside it, the pages at rest in the
-- store, which no reader fetches with the checkpoint: snapshot paging's (snapshot_pages,
-- snapshot_page_bytes) and the committed set's (pages, committed_page_bytes: the pages its
-- checkpoint names, 0 where it pages nothing). IngestRun has recorded committed_page_bytes since
-- 2026-12-09; for an earlier run it is the bytes of every page put so far while no GC record has
-- dropped one (pages = the pages sealed so far), else null. The run's workload: whether the
-- trace's writer expired snapshots (expiry: a capture's expire_every_s or a trace's expire_every,
-- false for a rewrite that stripped them), and ids_s, the ids a second its committed set saw (the
-- ingest's rate, or a trace's simulated rate as drawn at rate 0). Paper u4's Figure 6b reads it
-- (catalog-bench lab/paperfigs, FIG6B).
CREATE OR REPLACE VIEW ingest_checkpoints AS
WITH c AS (
  -- columns a later IngestRun added, null where no ingested run has them
  SELECT * FROM compactions
  UNION ALL BY NAME
  SELECT NULL::BIGINT AS pages_dropped, NULL::BIGINT AS committed_page_bytes,
         NULL::BIGINT AS pages_sealed, NULL::BIGINT AS page_bytes, NULL::BIGINT AS pages,
         NULL::VARCHAR AS checkpoint_sha256
  WHERE false),
w AS (
  SELECT c.*,
         sum(coalesce(pages_sealed, 0)) OVER run AS sealed_so_far,
         sum(coalesce(page_bytes, 0)) OVER run AS put_so_far
  FROM c
  WINDOW run AS (PARTITION BY run_id ORDER BY position
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)),
r AS (
  SELECT run_id, trace_oracle,
         coalesce(TRY_CAST(json_extract(manifest, '$.capture.manifest.config.expire_every')
                           AS DOUBLE), 0) > 0
           AND coalesce(trace_rewrite, '') <> 'strip-expiries'
         OR coalesce(TRY_CAST(json_extract(manifest, '$.capture.manifest.config.expire_every_s')
                              AS DOUBLE), 0) > 0 AS expiry,
         CASE WHEN rate > 0 THEN rate
              WHEN TRY_CAST(json_extract(manifest, '$.capture.manifest.config.sim_rate') AS DOUBLE)
                   > 0
                THEN CAST(json_extract(manifest, '$.capture.manifest.config.sim_rate') AS DOUBLE)
                     * CASE json_extract_string(manifest, '$.capture.manifest.config.sim_rate_per')
                         WHEN 'table'
                           THEN CAST(json_extract(manifest, '$.capture.manifest.config.tables')
                                     AS DOUBLE)
                         ELSE 1 END END AS ids_s
  FROM runs
  WHERE source = 'ingest')
SELECT w.run_id, p.paging, r.trace_oracle AS oracle, r.expiry, r.ids_s, w.position AS records,
       w.checkpoint_bytes, w.committed_bytes, w.state_bytes, w.inline_metadata, w.inline_lists,
       w.inline_pool, w.inline_sealed, w.snapshot_pages, w.snapshot_page_bytes,
       coalesce(w.pages, 0) AS pages, w.pages_dropped,
       CAST(CASE WHEN NOT p.committed_paged THEN 0
                 WHEN w.committed_page_bytes IS NOT NULL THEN w.committed_page_bytes
                 WHEN w.pages = w.sealed_so_far THEN w.put_so_far END AS BIGINT)
         AS committed_page_bytes,
       w.checkpoint_sha256, w.encode_ms, w.decode_ms
FROM w
JOIN ingest_paging p USING (run_id)
JOIN r USING (run_id);
