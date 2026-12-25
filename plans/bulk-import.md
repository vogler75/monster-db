# Generic Parquet bulk import

**Goal** — Import historical points into any valid MonsterDB time-series table using its catalog schema. SCADA should work as an ordinary client, with no server rules for its column names, tag count, ordering or duplicate numbering.

## Completion

Implemented and verified with synthetic data. See the [loader guide](../docs/bulk-import.md), [server integration test](../scripts/test_bulk_server.py), [offline tests](../scripts/test_import_parquet.py), [authorization checks](../api/secure.mjs) and [measured comparison](../docs/benchmarks.md#native-parquet-import). The live SCADA installation was left untouched. Run the optional Windows comparison with a saved old binary for the legacy segment check.

## Starting point before this change

Commit `5e11f03` already generalized much of this path. Build on that work.

- [Server](../src/bulk.rs) looks up the time column by role, decodes typed rows and checks uniqueness using `Schema::key` across the whole upload. Input rows can arrive in any order. The server rejected every generated column.
- [Python importer](../scripts/import_parquet.py) can create a table with repeated tag and field options. It emits a column named `time` first, requires non-null tags and infers a subset of types. The previous `--resume` skipped creation without adapting to the target schema.
- [Existing tests](../src/bulk/tests.rs) cover reordered table columns, nullable tags and the original SCADA shape. Extend these fixtures and retain the existing checks.

## Contract to preserve

| Area | Behavior |
| --- | --- |
| Transport | Admin listener, cluster administrator access. POST one Parquet file to `/bulk?db=<database>&table=<table>`. GET the same URL for inventory. |
| Target | Existing time-series table with one required UTC nanosecond time column, zero or more text tags and at least one field. Any legal names and declaration order. |
| Layout | The uploaded Parquet schema matches the target's column order, names, types, nullability and required metadata. The loader maps source columns by name and reorders them before upload. |
| Identity | Timestamp plus the complete tag set, using the same null handling and key limits as normal writes. Reject duplicate keys within a file, including across row groups. A tagless table has one point per timestamp. |
| Limits | 8 MiB request, 1–600,000 rows, 128 MiB total uncompressed row groups and 96 MiB key budget. Keep validation bounded. |
| Retry | Keep the SHA-256 of the uploaded bytes, `affected` and `index`. An identical retry returns zero affected rows. Different bytes covering a sealed range conflict. |
| History | Seal the inclusive minimum-to-maximum time interval across the whole table. Reject overlap with live points or other runs, even with disjoint tags. Allow writes outside sealed intervals. |

This work keeps native Parquet segments, Raft replication and existing on-disk data. It does not add other file formats, change ordinary SQL tables or introduce historical upserts.

## Implementation sequence

### 1. Complete server validation

- [x] Use [schema.rs](../src/schema.rs) and [columnar.rs](../src/columnar.rs) as the authority for column roles, Arrow representation and row semantics. Exercise Boolean, I32, I64, U64, F32, F64, text, timestamp fields, decimal precision and scale, JSON and JSONB. Apply time bounds only to the time **role**.
- [x] Support stored generated fields. For the native upload format, require their materialized values. Recompute them from the document source with `Schema::complete` on a working row and reject any mismatch, including null mismatches. Validate document syntax and canonical representation first. This preserves the original bytes, checksums and retry behavior without trusting derived data.
- [x] Report invalid column names, expected types and offending row positions where available. Reject the entire batch before commit on any error. Keep table identity and revision checks at commit to protect against concurrent schema changes.
- [x] Keep the existing fast path for tables without generated fields. Measure validation memory and throughput against the current baseline before changing batch sizes or duplicate detection.

### 2. Make the loader follow the destination schema

- [x] Preserve the existing create-table workflow and flags. For existing tables, use [catalog metadata](../api/schema.graphql) to resolve ordered columns, roles, exact types, nullability and generated projections. Allow a saved schema for offline dry runs. Fail clearly when the destination or required mapping is missing.
- [x] Map by target name by default, with explicit source-to-target aliases for renamed columns. Distinguish the primary time column from timestamp fields. Emit the exact Arrow schema, including document metadata. Use checked conversions and reject truncation, overflow, ambiguous timestamps and missing required values. Preserve nullable tags and reject empty strings.
- [x] Accept precomputed generated values for server verification. Explain how to prepare them and identify missing generated columns before uploading. Keep JSON projection semantics in MonsterDB.
- [x] Keep input time ranges disjoint across files and batches. Carry equal timestamps across source boundaries before assigning optional duplicate ordinals. Bound the pending group, split oversized batches only between timestamps and report an indivisible oversized group without dropping rows.
- [x] Keep batch formation deterministic on resume. Check inventory and receipts against the exact payload hash. Never skip a batch solely because its time range or row count matches.

### 3. Verify reads, recovery and SCADA compatibility

- [x] Audit [bulk scans](../src/bulk.rs), [tag indexing](../src/tag_index.rs) and [SQL projections](../src/sql/provider.rs) for assumptions about column positions. Test tagless scans, nullable tag filters, partial time windows, tag discovery, projected fields, counts and ordered limits with ties. Compare results with the same points written normally to a separate table.
- [x] Exercise HTTP authorization, malformed files, duplicate retries, conflicting ranges, live writes at both sealed boundaries and writes immediately outside them. Verify rejected imports leave inventory and row counts unchanged.
- [x] Verify checksums, inventory and query results after restart, snapshot restore and follower catch-up. Include a segment produced before this change. Use isolated temporary databases and synthetic fixtures, leaving the local SCADA installation untouched.
- [x] Keep SCADA-specific transformations in the client. Test both layouts documented in [scada-import.md](../docs/scada-import.md). The original uses `tag`, `type` and `occurrence` as tags. The newer sample uses `tag` and `seq` as tags with `type` as a field. Verify repeated readings, nonfinite sentinels, original timestamps, row counts and a second identical import.

## Acceptance tests

| Fixture | Required result |
| --- | --- |
| No tags, required Boolean field, time declared last | Unsorted unique timestamps import. Repeated timestamps fail. |
| Four mixed-nullability tags interleaved with fields | Distinct complete tag sets at one timestamp survive. Duplicate keys split across row groups fail. |
| All supported field kinds, including a second timestamp and generated JSON projection | Values and nulls round-trip exactly. Incorrect generated values, malformed documents and invalid decimals fail atomically. |
| Source columns reordered and renamed | Loader matches an existing table without recreating it. A raw file with mismatched layout fails clearly. |
| Both SCADA layouts and a pre-change segment | Existing data remains readable. New imports preserve duplicates through explicit tags. Identical retries add no rows. |

Run from the repository root with `cargo test --locked --lib bulk`, then `cargo test --locked --all-features` and `cargo test --locked --manifest-path tests/cluster/Cargo.toml`. Add Python fixture tests for mapping, batching and resume, then run an end-to-end loader test against a disposable cluster following [testing.md](../docs/testing.md). Record peak memory, rows per second and verified row counts for the same generic and SCADA fixtures before and after the change.

## Documentation and completion

- [x] Publish a generic bulk import guide linked from [README.md](../README.md). Include an existing-table example unrelated to SCADA, a tagless example, raw POST and GET requests, exact Arrow mappings, generated field requirements, limits, retries and sealed-range errors.
- [x] Keep [scada-import.md](../docs/scada-import.md) as a worked example. Confirm both example layouts use the same endpoint and validator as every other table.
- [x] Finish when the acceptance tests pass, legacy segments require no migration and no server code depends on SCADA names or conventions.
