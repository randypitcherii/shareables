# Registration can succeed and return incorrect values

**December 14, 2026.** On the AWS warehouse tested, both Iceberg REST registration and SQL `WITH METADATA_PATH` worked on the native control. SQL had been disabled in the December 8 run. Neither path fixed migrated files. This does not establish rollout on GCP or support for unregister.

Use [Google Cloud Lakehouse federation](https://docs.databricks.com/gcp/en/query-federation/google-cloud-lakehouse) to keep Google authoritative. A foreign table is read-only; the UC metadata root needs separate writable storage. **UC federation passed all 13 valid cases**, including aliases and omitted identity columns. The Google reference column uses PyIceberg, not UC. Do not register a live Google-owned root as UC managed. Registration itself commits metadata. SELECT grants and disabling optimization do not make that safe or track future Google commits.

| Iceberg v2, one Parquet file per case | Google REST + PyIceberg 0.12 | UC REST + DBSQL | UC SQL + DBSQL |
|---|---|---|---|
| Reordered fields, embedded IDs | Correct | Correct | Correct |
| No IDs, name mapping | Correct | Registration rejected | Registration rejected |
| No IDs, alias `old_v` → `v` in mapping | Correct | Registration rejected | Registration rejected |
| No IDs or mapping (negative control) | Read error | Registered; read error | Registered; read error |
| Identity partition, `cat` also in Parquet | Correct | Correct | Correct |
| Identity partition, `cat` only in manifest | Correct | **Two NULLs** | **Two NULLs** |
| Manifest-only `cat`, no IDs, mapping | Correct | Registration rejected | Registration rejected |
| IDs plus mapping property | Not run | Registration rejected | Not run |

**Two independent failures in managed registration.** Iceberg uses stable field IDs, not column positions. Older Parquet files may lack IDs in their footer. Iceberg's [name mapping](https://iceberg.apache.org/spec/#column-projection) supplies the correspondence, including old names. SQL returned `MANAGED_ICEBERG_INITIAL_CONVERSION_UNSUPPORTED_SOURCE.PROPERTY` and named `schema.name-mapping.default`. Do not strip it: the no-map control failed on read. Adding footer IDs could address that issue, but an absent identity column is different: the reader must recover its constant from the manifest or the writer must materialize it in the file.

**Wrong-result check.** Expected `(1, west, 90), (2, west, 70)` in every valid case. With the identity column omitted, both UC entry points returned both IDs and measures but no `west` values. `WHERE cat='west' AND v=70` returned zero rows instead of ID 2. The full-column control returned ID 2. A row count alone would pass. File paths matched the original Parquet on successful scans; this is not a byte comparison on S3.

**Isolation.** Independent synthetic GCS and S3 roots, not dual registration. Google REST `/register` required `biglake.tables.register` (403), so we used new tables and committed snapshots referencing staged manifests. Only the corrected reference fixtures count: an earlier staging adapter emitted local manifest paths. Read table metadata via Google's REST endpoint, fetched manifests and Parquet from GCS and verified bytes against staging. All seven metadata pointers and the bucket's 108 object generations stayed unchanged across reads. This checks one interval, not an IAM write barrier. UC managed tables used disposable S3 copies only. All ten reported predictive optimization disabled, only SELECT and READ_METADATA in effective grants, and only REGISTER ICEBERG TABLE in history. Owner rights remain. This reference test alone did not exercise the GCP SQL warehouse.

## Why a partitioned Parquet file can need two changes

A Spark-style export can store `cat=west` in a directory and only `id` and `v` in each file. A dataset reader discovers `cat` from the path. A single-file reader sees no such column. Separately, a [Spark Parquet writer](https://spark.apache.org/docs/latest/sql-data-sources-parquet.html) can propagate field IDs when supplied by the schema; ordinary exports need not have them. These are valid Parquet files, not necessarily damaged or old. Importing the files into Iceberg without rewriting them leaves those physical choices intact.

Iceberg can supply the missing identifiers through name mapping and the constant through the identity partition in the manifest. Managed registration on the tested AWS warehouse did not handle either fallback here. The following **single-row-group synthetic controls** isolate the two changes. The original control has a mapping; the other cases omit it unless noted.

| File presented to managed registration | REST + SQL warehouse | SQL registration + SQL warehouse |
|---|---|---|
| No IDs, no physical partition, mapping supplied | Mapping rejected | Mapping rejected |
| Only add field IDs in footer | NULL partition, filter misses row | NULL partition, filter misses row |
| Only append constant column, no IDs | Read fails | Read fails |
| Append constant column and add IDs | Correct rows and filtered ID 2 | Correct rows and filtered ID 2 |
| Same complete file, mapping property retained | Mapping rejected | Mapping rejected |

**What the splice simulates.** Copy everything before the original footer, append a [column chunk](https://parquet.apache.org/docs/file-format/) with one constant value per row, then replace the footer to describe the added column and all field IDs. This makes the file wider, not taller. The fixture uses a deterministic second write as a suffix template and verifies the original bytes match before joining them. It is not a general-purpose file converter. It avoids changing the original encoded pages, not the need to produce a new object.

**Scope.** These are managed Iceberg reads on a regular SQL warehouse, not a test of [Lakehouse Real-Time](https://docs.databricks.com/aws/en/compute/sql-warehouse/real-time). Its table restrictions exclude foreign Iceberg tables, so successful federation alone is not a solution for that engine. Prefer a native Iceberg writer for new data when possible. Never remove a mapping from a live table based on one file: older snapshots or other files may still depend on it.

## GCP federation recovered the missing values

In the GCP SQL warehouse, all six valid legacy cases returned the same rows and filtered ID 2 as the Google reference reader. The alias resolved, and both manifest-only cases recovered `west`, even with no embedded IDs when a mapping was present. The no-ID/no-mapping negative control failed (`FAILED_READ_FILE.NO_HINT`). The comparison uses equivalent fixtures on two clouds, not a same-runtime A/B. It does not cover Lakehouse RT.

**Location mattered.** Google assigned a generated subdirectory beneath each requested location. In the first layout Google could read manifest lists in the parent, while UC federation could list tables but failed opening those manifests. Moving only manifests inside still left Parquet outside and scans failed. For the successful run we created new fixtures entirely under the location returned by Google. Use that location when testing existing tables; widening the external location alone did not resolve this. Refresh the foreign catalog after creating tables before diagnosing a missing table. This setup recreated synthetic fixtures, not a migration of existing data.

## Hidden partition transforms: all seven read correctly

| Transform | Files | UC foreign on GCP | Managed REST and SQL on AWS | Managed clustering keys |
|---|---:|---|---|---|
| `bucket(4, id)` | 3 | Pass | Pass | `id` |
| `truncate(2, cat)` | 2 | Pass | Pass | `cat` |
| `year(ts)` | 2 | Pass | Pass | `ts` |
| `month(ts)` | 3 | Pass | Pass | `ts` |
| `day(ts)` | 3 | Pass | Pass | `ts` |
| `hour(ts)` | 4 | Pass | Pass | `ts` |
| `day(ts)` + `bucket(4, id)` | 4 | Pass | Pass | `ts, id` |

Unlike the omitted identity column, each transform's **source** column remains in Parquet. Across all 21 combinations, ordered scans matched the four expected rows, and equality, prefix and UTC day filters returned `[3]`, `[1, 2]` and `[2, 3]`. Both managed entry points read original paths, but `DESCRIBE DETAIL` showed empty partition columns and clustering on the source columns. This tests correctness, not pruning, physical reclustering or future write layout. All 14 new managed tables had predictive optimization off and only registration in history.

**Read-only check.** UC connection, storage credential and source external location were read-only; UC metadata used a separate writable bucket. All 304 object generations and 14 Google metadata pointers stayed unchanged during the final comparison. A Google-only append to the combined transform added four objects without changing existing generations. ID 5 appeared on the next UC query before an explicit refresh, and after `REFRESH FOREIGN TABLE` a March filter returned only ID 5. All 308 generations were unchanged after those reads. This is one refresh observation, not a freshness guarantee. The temporary connection key was disabled and its viewer grants removed after verification.

**Evidence:** [scans, predicates and layout](hidden-partitions.json). `09c_hidden_partitions.py` generates the four-row local controls. `09d_verify_projection.py catalog.schema --legacy-schema catalog.legacy --output results.json` queries existing synthetic tables only. For managed tables omit `--legacy-schema` and supply `--prefix` for each registration run. Reproduce the four-row matrix before appending the fifth row.

**Repeat.** Run `python scripts/09b_read_compatibility.py` for local controls in the experiment environment (SQLAlchemy required). With a dedicated AWS catalog and a fresh `registration_probe` schema with predictive optimization disabled, `--synthetic-uc` and `--synthetic-sql` each create new, retained synthetic tables and storage. The former includes a SQL control; the latter includes an IDs-plus-mapping REST control. Never use the original row 09 DML or cleanup on a shared root. For a foreign catalog, use a bucket-scoped read-only external location, a separate metadata root and a SELECT-only reader. Compare values, filters and generations, then append from Google alone and verify refresh.


**Reproduce the splice.** From this experiment directory run `uv run pytest -q tests/test_read_compatibility.py` for local byte, schema, row and filter checks. For live registration use the dedicated disposable AWS setup above and run `uv run python scripts/09b_read_compatibility.py --splice-rest` and `uv run python scripts/09b_read_compatibility.py --splice-sql` separately. Each generates five fresh fixtures and retains storage and managed tables for inspection. Match the printed rows and filters against the table above; negative cases are expected and the runner does not fail on individual query errors.
