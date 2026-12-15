# Managed Delta vs managed Iceberg under Unity Catalog: what each format actually unlocks

**The question.** You've decided on UC managed tables with Liquid clustering. Should they be **Delta** or **Iceberg**? The usual reasons to stay on Delta are change data feed, Structured Streaming, and existing `df.write…saveAsTable` code. The usual reason to pick Iceberg is that outside engines like DuckDB can write to it. Both have shifted recently, so this experiment measures where the line sits today.

**Answer (2026-11-02).**
- **Databricks features no longer rule Iceberg out.** Automatic CDF, streaming reads and streaming writes all work on managed Iceberg v3. The code changes involved are small and listed below.
- **Iceberg is the only format outside engines can write.** Managed Delta is read-only from DuckDB and PyIceberg.
- **The real catch is cross-engine deletion vectors.** Once *Databricks* runs `UPDATE`/`DELETE`/`MERGE` on an Iceberg v3 table, DuckDB and PyIceberg refuse to read it under their default settings ([research note](docs/research/2026-11-02-iceberg-v3-deletion-vector-files.md)).
- **The choice is not cheap to reverse (2026-11-14).** Neither direction has a zero-copy switch today. Dropping a managed table and re-registering its files is blocked, so changing format later means a full rewrite (CTAS) that restarts table history.
- **Older jobs can read but not write v3 (2026-11-14).** DBR 16.4 LTS reads every shape tested, including Iceberg v3 with deletion vectors, but can't write to any Iceberg v3 shape (managed Iceberg *or* Delta with Iceberg v3 reads). DBR 17.3 LTS reads, writes and runs `table_changes()` on all of them.
- **Zero-copy Iceberg registration works via Iceberg REST, with gaps (2026-12-08).** On a workspace with registration enabled, `RestCatalog.register_table` adopts an existing Iceberg v2/v3 table in place as a UC managed Iceberg table without copying Parquet files; DBSQL reads/writes, DuckDB IRC reads, and PyIceberg IRC writes all succeed, while DBSQL `WITH METADATA_PATH` and IRC `/unregister` were disabled in that run. [December 14](results/registration-reads.md): SQL now works on the control; check partition values before relying on it.

Setup: one real AWS workspace, an isolated UC catalog in a customer-owned S3 prefix, synthetic 3-row tables, all clustered with `CLUSTER BY (cat)`.
- **Delta column:** managed Delta with catalog commits, Iceberg v3 reads (UniForm) and row tracking.
- **Iceberg column:** managed Iceberg `format-version = 3`.

Clients:
- serverless SQL warehouse (DBSQL 2026.42)
- a single-node classic job cluster on DBR 19 (Spark 4.2.0)
- DuckDB 2.0.0 (`iceberg` + `unity_catalog` extensions)
- PyIceberg 0.12.0

Every cell traces to a numbered script and an entry in [`results/matrix_results.json`](results/matrix_results.json).

## Findings matrix

| # | Capability | Managed Delta | Managed Iceberg v3 | Evidence |
|---|---|:---:|:---:|---|
| 01 | DuckDB read + `INSERT`/`UPDATE`/`DELETE`/`MERGE` | ◑ read-only | ◑ | `01_duckdb_dml.py` |
| 02 | Automatic CDF: batch, `table_changes()`, streaming `readChangeFeed`, DBSQL | ✅ | ✅ includes DuckDB-written commits | `02_change_data_feed.py` |
| 03 | Structured Streaming sink + plain streaming source (incremental) | ✅ | ◑ sink needs `.format("iceberg")` | `03_structured_streaming.py` |
| 04 | DataFrame writers into an existing table | ✅ | ◑ `saveAsTable` w/o `format("iceberg")` fails | `04_dataframe_writers.py` |
| 05 | PyIceberg read/append/delete/overwrite/upsert via Iceberg REST catalog | ❌ | ◑ v2 only, partial | `05_pyiceberg_writes.py` |
| 06 | Mitigation: Liquid Iceberg v3 with deletion vectors **off** | n/a | ◑ external reads restored; DuckDB DML lost | `06_iceberg_dv_off_mitigation.py` |
| 07 | Switch format later without copying data | ❌ CTAS rewrite only | ❌ CTAS rewrite only | `07_format_reversibility.py` |
| 08 | DBR 16.4 LTS jobs read + write the table | ◑ read-only (v3 reads shape) | ◑ read-only | `08_older_dbr_access.py` |
| 09 | Register existing Iceberg table into UC without copying data | n/a | ◑ IRC and SQL work on native controls; see [legacy file limits](results/registration-reads.md) | `09_zero_copy_iceberg_registration.py` |

Legend:
- ✅ every operation tested worked
- ◑ some operations worked (the details below say which)
- ❌ none worked
- ❓ inconclusive (no cell this run)

## Row details

### 01: DuckDB 2.0 DML

- **Iceberg:**
  - **Clean table:** on a table Databricks has only appended to, DuckDB's `INSERT`, `UPDATE`, `DELETE` and `MERGE INTO` all commit through the UC Iceberg REST catalog. Databricks SQL reads back exactly the expected rows. Liquid clustering doesn't get in the way.
  - **After Databricks DML:** once Databricks has run `UPDATE`/`DELETE` on the table, DuckDB's default reader fails with `Puffin file … has invalid trailing magic`.
  - **With the opt-in setting:** after `SET iceberg_unsafe_skip_puffin_verification = true`, the same DML succeeds and Databricks reads the correct result.
- **Delta:**
  - **Reads work two ways:**
    - the `unity_catalog` extension attached `READ_ONLY`. The secret needs an explicit `AWS_REGION`; without it DuckDB builds an `s3.null` hostname.
    - the `iceberg` extension, but only with the Puffin skip setting, because the Delta table's Iceberg metadata lists the same deletion-vector files.
  - **Writes are refused on both paths:**
    - **`unity_catalog` read-write attach:** the UC Delta API rejects READ_WRITE credentials with `The UC Delta API requires clients to identify the calling application in the User-Agent header … is insufficient`. That also breaks plain `SELECT` on a read-write attach. Setting DuckDB's `custom_user_agent` doesn't help. External managed-Delta writes are in Public Preview and appear to be limited to recognized connectors.
    - **Iceberg REST path:** it vends read-only credentials for Delta, so writes fail with S3 `PutObject` denied.

### 02: Automatic change data feed

Both formats pass every CDF read path on DBR 19 and on the serverless warehouse. On Iceberg v3, the commits DuckDB made in row 01 show up in the feed with the correct update pre-images and post-images. In `DESCRIBE HISTORY`, Iceberg REST commits appear as `Kernel-…/Iceberg REST Catalog`.

### 03: Structured Streaming

- **Sink, default writer:** writing to a managed Iceberg sink without a format fails with `[MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED] Managed Iceberg tables do not support Delta streaming writes.`
- **Sink, `.format("iceberg")`:** works and makes incremental progress (3 → 5 rows across two `availableNow` runs).
- **Plain source:** `spark.readStream.table(<iceberg>)` works incrementally, with no CDF needed.
- **Iceberg → Iceberg:** works with `.format("iceberg")`.

### 04: DataFrame writers

| Writer → existing table | Delta | Iceberg |
|---|:---:|:---:|
| `df.write.mode("append").saveAsTable(t)` (no format) | ✅ | ❌ `Managed Iceberg tables do not support Delta writes.` |
| `df.write.format("delta")…saveAsTable(t)` | ✅ | ❌ same error |
| `df.write.format("iceberg")…saveAsTable(t)` | ✅ ¹ | ✅ |
| `df.write.insertInto(t)` | ✅ | ✅ |
| `df.writeTo(t).append()` | ✅ | ✅ |
| `DeltaTable.forName(spark, t).merge(…)` | ✅ | ✅ |

¹ On an existing Delta table, `format("iceberg")` is effectively ignored: the rows land and the table stays Delta.

Creating tables: `format("iceberg").saveAsTable` and `writeTo().using("iceberg").create()` both create managed Iceberg. A plain `saveAsTable` creates Delta.

### 05: PyIceberg 0.12

- **Iceberg v3:** reads fail on the Databricks deletion-vector files (`Incorrect magic bytes, expected b'PFA1'`). Writes fail inside PyIceberg itself, because 0.12 can't write v3 manifests (`Cannot write manifest for table version: 3`).
- **Iceberg v2 control:** read, `append` and `delete` work. UC rejects `overwrite` and `upsert` with `Adding multiple snapshots in a single update is not supported`, because PyIceberg commits a delete snapshot and an append snapshot together.
- **Delta with Iceberg reads:** reads fail on the same deletion-vector files, and writes fail because the vended credentials are read-only.

### 06: Mitigation, deletion vectors off

- **What it fixes:** `'iceberg.enableDeletionVectors' = 'false'` on a Liquid v3 table makes Databricks `UPDATE`/`DELETE` rewrite files instead. Strict DuckDB and PyIceberg reads then work, and automatic CDF still works.
- **What it costs:** DuckDB `UPDATE` on that table fails at commit with **HTTP 500** from the Iceberg REST catalog, because DuckDB only writes merge-on-read deletes.
- **Row tracking stays on:** v3 can't turn it off (`IcebergCompatV3 requires … 'delta.enableRowTracking' … 'true'`).

### 07: Switching format later (2026-11-14)

A managed Iceberg table is Delta underneath: `DESCRIBE DETAIL` lists Delta protocol features (`catalogManaged`, `v2Checkpoint`, `deletionVectors`, `rowTracking`, …) next to its live Iceberg metadata. The hoped-for zero-copy exit was to drop the table from UC, keep its files, and re-register them as the other format. That doesn't work today:

| Attempt (Iceberg v3 → Delta) | Result |
|---|---|
| `ALTER TABLE … SET TBLPROPERTIES ('delta.universalFormat…')` | ❌ `MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED` |
| `SHALLOW CLONE` | ❌ `MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED` |
| `DEEP CLONE` | ✅ but the copy is still Iceberg |
| `DROP TABLE`, then `CREATE TABLE … USING DELTA\|ICEBERG LOCATION '<old path>'` | ❌ `LOCATION_OVERLAP`: the path stays reserved as managed storage during the `UNDROP` window |
| `UNDROP TABLE` | ✅ table back, rows intact |
| CTAS into a managed Delta table | ✅ rows match, but every file is rewritten and history restarts (1 version vs 3) |

The reverse direction (Delta → Iceberg) is the same: `DEEP CLONE` stays Delta, and CTAS works only with `'format-version' = '3'` on Liquid (the v2 default hits the setup-time error below). The Delta → managed conversion path, `SET MANAGED`, only applies to external and foreign tables, and it copies files.

### 08: Older DBR LTS jobs (2026-11-14)

Each table was seeded from DBSQL (insert → update → delete, so v3 shapes carry deletion vectors), then one job ran the same checks on DBR 16.4 LTS, 17.3 LTS and 18 LTS in sequence.

| Table shape | 16.4 LTS | 17.3 LTS | 18 LTS |
|---|---|---|---|
| Managed Iceberg v3 (Liquid) | read ✅ · write ❌ | read, write, `table_changes` ✅ | ✅ |
| Managed Delta, Iceberg v3 reads + catalog commits | read ✅ · write ❌ | ✅ | ✅ |
| Managed Iceberg v2 (Liquid, DVs + row tracking off) | read, write ✅ | read, write ✅ · `table_changes` ❌ (no row tracking) | same as 17.3 |
| Managed Delta, Iceberg v2 reads | read, write ✅ | ✅ | ✅ |
| Managed Delta, no Iceberg reads | read, write ✅ | ✅ | ✅ |

- **16.4 writes to v3 shapes** fail with `DELTA_UNIVERSAL_FORMAT_VIOLATION: … Requires IcebergCompat to be explicitly enabled`. Reading through the Delta side doesn't help: managed Delta with Iceberg v3 reads fails the same way.
- **`table_changes()` fails on 16.4** for every shape (`DELTA_MISSING_CHANGE_DATA`), and works from 17.3 on every row-tracked shape.
- **Practical upshot:** a fleet still on 16.4 can read Iceberg v3 tables during a migration. Writers need 17.3+. Iceberg v2 keeps 16.4 writers working, but costs row-level concurrency and CDF (DVs and row tracking off).

### 09: Zero-copy Iceberg table registration (2026-12-08)

**[December 14 read compatibility follow-up](results/registration-reads.md):** SQL registration now worked on the tested warehouse. Both managed entry points rejected name mapping and returned NULL for a manifest-only identity partition. GCP federation read both correctly. Seven hidden transforms passed all three paths; managed registration reported clustering instead of partition columns. [Single-row-group controls](results/registration-reads.md#why-a-partitioned-parquet-file-can-need-two-changes) isolate why adding field IDs alone can still lose rows in a filter.

Tested on a workspace with Iceberg table registration enabled by staging standalone Iceberg tables in cloud storage and registering them via PyIceberg `RestCatalog.register_table` (`POST .../register`) and DBSQL `CREATE TABLE ... USING ICEBERG WITH METADATA_PATH`:

| Check | Result | Notes |
|---|---:|---|
| IRC `POST .../register` (PyIceberg `register_table`) | ✅ | Creates a UC managed Iceberg table pointing at the original S3 root; original Parquet `_metadata.file_path` entries remain untouched (true zero-copy) |
| DBSQL `CREATE TABLE ... USING ICEBERG WITH METADATA_PATH` | ❌ | `MANAGED_ICEBERG_REGISTRATION_NOT_ENABLED` on the SQL warehouse tested |
| IRC `POST .../unregister` | ❌ | HTTP 405 (`UnsupportedOperationException`, not enabled) |
| Supported shapes: v2 unpartitioned, multi-snapshot, empty, custom tag/branch refs, non-standard metadata subdir under root | ✅ | All register zero-copy; custom tags and branches survive subsequent DBSQL inserts |
| Partitioned v2 (identity `cat` and hidden `bucket[4](id)`) | ◑ | Registers zero-copy and converts partition keys into Liquid clustering (`clusteringColumns=["cat"]` / `["id"]`, `partitionColumns=[]`); existing files stay readable, new DBSQL writes are unpartitioned |
| Iceberg v3 (empty) | ✅ | Registers as `format-version = 3` with deletion vectors and row tracking on; DBSQL `INSERT`/`DELETE` and `ALTER TABLE ... CLUSTER BY` succeed |
| Rejected shapes: Iceberg v1, `write.data.path` outside table root, duplicate path | ✅ rejected | Rejected (`FORMAT_VERSION`, `ROOT_NOT_AN_INPUT_LOCATION`, and `EXISTING_TRANSACTION_LOG` / `LOCATION_OVERLAP` respectively) |
| Post-registration reads: DBSQL, PyIceberg (IRC), DuckDB (IRC) | ✅ | All read original data zero-copy and immediately reflect Databricks DML |
| Post-registration writes: DBSQL `INSERT`/`UPDATE`/`DELETE`/`ADD COLUMN` | ✅ | Succeed and keep Iceberg metadata in sync |
| Post-registration writes: PyIceberg `append` via IRC | ✅ | Succeeds end-to-end when the catalog/schema has external access enabled (`EXTERNAL USE SCHEMA`) |
| Time travel & managed lifecycle | ◑ | Iceberg `?snapshots=all` retains pre-registration snapshots, whereas Delta `VERSION AS OF 0` fails (`DELTA_VERSION_NOT_FOUND`, history begins at the register commit). `DROP TABLE` -> `UNDROP TABLE` works |

Re-run `make registration` as the capability matures to re-verify entry points, external writes, and `/unregister`.

### Setup-time finding

Liquid clustering on a managed Iceberg **v2** table is rejected unless deletion vectors and row tracking are both off (`MANAGED_ICEBERG_ATTEMPTED_TO_ENABLE_CLUSTERING_WITHOUT_DISABLING_DVS_OR_ROW_TRACKING`). The error says this reduces concurrency control.

## What this means for the format choice

- **Pick Iceberg v3 if outside engines need to write.** Delta isn't writable from DuckDB or PyIceberg today. Plan for the deletion-vector problem by doing one of these:
  - keep Databricks-side changes on shared tables append-only
  - have DuckDB readers set `iceberg_unsafe_skip_puffin_verification`
  - turn deletion vectors off and give up DuckDB DML (row 06)
- **CDF and streaming no longer favor Delta**, provided you're on DBR 19+ or DBSQL and your streaming writes use `.format("iceberg")`.
- **Expect to touch every `saveAsTable` that lacks `format("iceberg")`.** `insertInto`, `writeTo().append()` and `DeltaTable.merge` work unchanged.
- **Choose once.** There is no zero-copy format switch today (row 07), so picking the format that keeps external writes open avoids a later rewrite.
- **Plan the runtime floor.** Readers can stay on DBR 16.4 LTS; anything that writes v3 tables needs 17.3 LTS+ (row 08).
- **Pick Delta (with Iceberg reads) if outside engines only read,** and you want Delta-only features this experiment didn't test (generated columns, CHECK constraints, shallow clone). Outside readers still hit the deletion-vector problem on tables Databricks has updated.

## Not tested

- Iceberg Java / Spark-with-Iceberg-runtime, Trino and Snowflake as external clients.
- BigQuery federation.
- Private-preview features.
- Performance.
- Whether the deletion-vector framing behavior is specific to this workspace's release.

## Run it

Copy `.env.example` to `.env`. You need an OAuth profile, a serverless SQL warehouse, metastore external data access turned on, a writable external-location path (not Default Storage), and permission to run DBR 16.4 / 17.3 / 18 / 19 job clusters.

```bash
make sync
make verify
make matrix     # setup -> 01 -> spark job (~15 min) -> 02 -> 03 -> 04 -> 05 -> 06 -> 07 -> 08 (~25 min, 3 DBRs) -> 09
make check
make cleanup
```

See [`scripts/README.md`](scripts/README.md) for what each script does.

Safety:
- OAuth only; PATs are refused.
- Hosts, identities, buckets, account ids, table ids and request ids are scrubbed before evidence is written.
- `results/.spark_raw.json` and `results/.legacy_dbr_raw.json` (unscrubbed) are gitignored.
