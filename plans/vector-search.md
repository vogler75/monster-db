# Add native vector storage, exact similarity search and time-series matching to MonsterDB

**Status** — Proposed. The first milestone delivers durable vectors and exact nearest-neighbor queries. An approximate index is a separate decision based on measured latency and recall.

## What users should be able to do

- Find earlier operating cycles that resemble a selected pressure, power or temperature trace. Overlay the closest matches and inspect the underlying readings.
- Retrieve related alarms, maintenance reports and manual passages by meaning. Return the source, revision and matched text so an operator or AI client can check the answer.
- Suggest sensors from descriptions, then use property graph membership and signal bindings to restrict the search to the right equipment at the requested time.
- Compare a new operating window with labeled historical incidents or normal cycles. Evaluate anomaly and failure-detection quality against known outcomes before using a distance threshold for alerts.

A combined workflow could start with the last two hours of a heating system, resolve the devices connected during that period, find similar historical windows, join their alarms and energy totals, and retrieve relevant maintenance notes.

## Baseline available in 0.5.1

MonsterDB already evaluates DataFusion's `cosine_distance` and `array_distance` on SQL array expressions. This read-only example was verified on 0.5.1 with synthetic power profiles. Each array contains four consecutive hourly averages in watts.

```sql
WITH profiles(day_id, watts) AS (
    VALUES
        (1, ARRAY[0.0, 1.0, 2.0, 1.0]),
        (2, ARRAY[0.0, 2.0, 4.0, 2.0]),
        (3, ARRAY[0.0, 1.0, 1.0, 2.0])
)
SELECT p.day_id,
       cosine_distance(p.watts, ref.watts) AS shape_distance,
       array_distance(p.watts, ref.watts) AS l2_distance
FROM profiles p CROSS JOIN profiles ref
WHERE ref.day_id = 1 AND p.day_id <> ref.day_id
ORDER BY shape_distance NULLS LAST, p.day_id
LIMIT 2;
```

| Day | Cosine distance | Euclidean distance |
| --- | ---: | ---: |
| 2 | 0.0000 | 2.4495 |
| 3 | 0.1667 | 1.4142 |

Day 2 follows the reference shape at twice the power. Day 3 is closer in absolute watts. The choice of metric changes which day ranks first.

For real readings, group samples by signal and hour with `time_bucket('1 hour', time)` and `avg(value)`, then construct each daily profile with `array_agg(watts ORDER BY hour_start)`. For an 08:00–16:00 UTC comparison, require eight distinct populated hourly buckets per day and exclude the reference day. Use this exact SQL approach as the baseline for the window search below.

## Phase 1 — Durable vectors and exact search

Proposed SQL for a first vertical slice, using an ordinary table and a bound query vector.

```sql
CREATE TABLE document_chunks (
    chunk_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    source_revision TEXT NOT NULL,
    model_version TEXT NOT NULL,
    content TEXT NOT NULL,
    embedding VECTOR(768) NOT NULL
);

SELECT chunk_id, source_id, source_revision, content,
       cosine_distance(embedding, $1) AS distance
FROM document_chunks
WHERE model_version = $2
  AND cosine_distance(embedding, $1) IS NOT NULL
ORDER BY distance NULLS LAST, chunk_id
LIMIT 10;
```

- [ ] Add `VECTOR(n)` to the catalog, DDL, row values and casts. Store exactly `n` finite float32 elements with no null elements. Validate dimensions, bound allocations and include payload bytes in write, replication, memory and result limits. Allow a nullable vector column. Start with ordinary, non-key columns.
- [ ] Map the type to Arrow `FixedSizeList<Float32>`. Preserve the dimension and logical type through Parquet, checkpoint, compaction, backup and restore. Verify the list shape on read and test existing files with no vector columns.
- [ ] Reuse DataFusion distance functions where compatible. Support cosine distance and Euclidean distance in ascending order and inner product in descending order. Define errors for mismatched dimensions, propagate SQL nulls and return null for cosine distance to a zero vector. Exclude undefined scores from nearest-neighbor results. Require a stable secondary key for reproducible ties.
- [ ] Support PostgreSQL prepared statements, including an explicit text-to-vector input path for existing drivers. Verify parameter typing, round trips and result metadata with JDBC and a second client. Keep ordinary SQL distance ordering exact.
- [ ] Generate embeddings in the calling application. Store the model identifier, version, preprocessing policy and source revision alongside the vector. Restrict retrieval to the same embedding space and current source revision. Test replacement, deletion and delayed embedding jobs.

**Exit criteria** — Compare filtered top-k results with an independent brute-force implementation. Cover nulls, zero vectors, ties, dimension errors, unflushed rows, transactions, updates and deletes. Repeat after restart and restore. Document upgrade compatibility before enabling vector writes on replicated nodes.

## Phase 2 — Replication, APIs and graph integration

- [ ] Replicate the vector bytes as ordinary row data. Verify recovery through snapshot transfer and log replay. Test active/passive switching and concurrent active-active edits to the same document. Keep the winning text, revision and embedding consistent under whole-row conflict resolution.
- [ ] Expose type, dimension and bounded search through GraphQL and MCP. Accept a query vector or an existing source ID, metric, filters and result count. Return stable IDs, scores, model version and provenance. Apply existing database grants, query limits and cancellation. Avoid returning large vector payloads by default.
- [ ] Add dashboard controls for choosing a reference, metric and result count. Show the execution mode and score. For semantic graph lookup, present candidates for disambiguation and resolve exact IDs with the same `asOf` instant before reading signals.
- [ ] Support retrieval-augmented generation over document chunks with an example client that embeds a query externally, selects relevant passages and links each result back to its source.

**Exit criteria** — The same filtered query produces consistent results through SQL, GraphQL and MCP at the same visible snapshot. Tests cover denied access, stale revisions, changed graph membership and replica convergence.

## Phase 3 — Time-series similarity

Start with reusable SQL over bounded ranges. Introduce a table function once the resampling and filtering rules are stable. The following interface is proposed.

```sql
SELECT *
FROM similarity_search(
    'events', 'power.watts',
    '2026-01-15T08:00:00Z', '2026-01-15T16:00:00Z',
    '1 hour', 10,
    '2025-01-01T00:00:00Z', '2026-01-15T08:00:00Z'
);
```

- [ ] The example supplies the table, signal, reference start and end, bucket width, result count and history start and end. Define options for aggregation, stride, normalization, missing-data policy and metric. Use half-open UTC intervals. Require bounded history and cap the number of candidate windows.
- [ ] Default to complete windows and exclude overlap with the reference. Report coverage and preserve original magnitudes for display. Offer raw values and shape-based comparison. Handle flat or zero profiles explicitly.
- [ ] Store reusable features per signal and window with a feature version, source revision and time bounds. Recompute affected windows after late samples or corrections. Keep the raw series available for drill-down.
- [ ] Return signal ID, start, end, distance and coverage. Overlay the reference and matches in the dashboard and allow joins to alarms, asset history and maintenance records.

**Exit criteria** — Check rankings against the SQL baseline using scaled, shifted, incomplete, overlapping and corrected profiles. Verify that graph scope and time filters apply before ranking.

## Phase 4 — Optional approximate indexing

Benchmark exact search first. If it misses an agreed latency target on representative workloads, prototype a hierarchical navigable small world (HNSW) index. Proposed DDL follows.

```sql
CREATE INDEX documents_embedding_idx
ON document_chunks USING HNSW (embedding)
WITH (metric = 'cosine', m = 16, ef_construction = 128);
```

- [ ] Make approximate search an explicit opt-in. Show the chosen plan in `EXPLAIN`. Treat the example tuning values as benchmark inputs.
- [ ] Build indexes locally in the background. Bind each index to its table, column, dimension, metric, format version and immutable source segments. Publish atomically and rebuild after compaction, restore or a failed integrity check. Replicate index definitions and source rows, with each node building its own index files.
- [ ] Combine candidates with exact scans of pending and uncovered rows. Check visibility, current versions, tombstones, permissions and filters against the pinned read snapshot. Deduplicate and rerank with exact distances. Fall back to an exact scan when the index is unavailable or too few eligible candidates survive.
- [ ] Measure recall@10 against the filtered exact result, p50/p95/p99 latency, index build and recovery time, RAM, disk overhead, ingestion throughput and replication lag. Include selective filters, cold and warm caches, concurrent updates and index rebuilds.

**Decision gate** — Publish the benchmark and agree on latency, recall and resource budgets before shipping ANN. Reject any implementation that returns stale, deleted or unauthorized rows.

## Capacity planning

Raw payload equals the number of vectors multiplied by dimensions and four bytes. Values below use decimal units for one copy, before compression, metadata, temporary buffers and indexes.

| Dimensions | Bytes per vector | 1 million vectors | 10 million vectors |
| ---: | ---: | ---: | ---: |
| 64 | 256 | 256 MB | 2.56 GB |
| 128 | 512 | 512 MB | 5.12 GB |
| 384 | 1,536 | 1.536 GB | 15.36 GB |
| 768 | 3,072 | 3.072 GB | 30.72 GB |
| 1,536 | 6,144 | 6.144 GB | 61.44 GB |

At one billion samples, one 768-dimensional vector per sample would consume 3.072 TB per replica. Use windows, events, cycles and document chunks as the units of search. Benchmark a small collection first, then scale to one million and ten million vectors under explicit memory limits.

## Implementation map

| Area | Starting points |
| --- | --- |
| Types, validation and Arrow conversion | `src/value.rs`, `src/schema.rs`, `src/columnar.rs` |
| Parquet persistence and visible row versions | `src/storage.rs`, `src/table.rs` |
| SQL planning, distance evaluation and filter pushdown | `src/sql/query.rs`, `src/sql/provider.rs` |
| PostgreSQL types and parameters | `src/postgres/codec.rs` |
| Local index lifecycle and recovery | `src/tag_index.rs`, `src/replication/` |
| Graph traversal, API contracts and console | `src/graph/`, `api/schema.graphql`, `docs/mcp.md`, `ui/` |

See the [DataFusion distance functions](https://datafusion.apache.org/user-guide/sql/scalar_functions.html#cosine-distance) and [Arrow fixed-size list layout](https://arrow.apache.org/docs/format/Columnar.html#fixed-size-list-layout) for the execution and storage primitives.
