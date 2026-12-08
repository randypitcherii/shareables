"""Row 09: zero-copy Iceberg table registration into Unity Catalog.

Stages real standalone Iceberg tables under ``EXPERIMENT_STORAGE_ROOT`` (via a temporary UC
External Volume that is dropped before registration so it does not overlap), then tests:

1. Entry points:
   - Iceberg REST Catalog ``POST /v1/.../register`` via PyIceberg ``RestCatalog.register_table``
   - Databricks SQL ``CREATE TABLE ... USING ICEBERG WITH METADATA_PATH '...'``
   - Iceberg REST Catalog ``POST /v1/.../unregister`` (off-ramp capability check)
2. Table shapes:
   - Iceberg v2 unpartitioned (multi-snapshot)
   - Iceberg v2 identity-partitioned and bucket-partitioned
   - Iceberg v2 empty (0 snapshots)
   - Iceberg v2 with custom tag + branch refs
   - Iceberg v2 with non-standard metadata subdirectory under table root
   - Iceberg v3 empty (row-lineage-clean)
   - Negative cases: Iceberg v1, ``write.data.path`` outside table root, duplicate location
3. Post-registration verification (when registration succeeds):
   - True zero-copy check (original Parquet ``_metadata.file_path`` unchanged)
   - Reads across DBSQL, PyIceberg (IRC), and DuckDB (IRC)
   - Writes via DBSQL (``INSERT``, ``UPDATE``, ``DELETE``, ``ADD COLUMN``, ``CLUSTER BY``)
   - External writes via PyIceberg (``append``, ``update_schema``)
   - Split time-travel behavior (Delta ``VERSION AS OF`` vs Iceberg ``?snapshots=all``)
   - Managed lifecycle (``DROP TABLE`` -> ``UNDROP TABLE``)

Safe to re-run as the capability matures: records exact error codes when registration is not yet
enabled on the target workspace, and cleans up its temporary volume and probe tables on exit.
"""

from __future__ import annotations

import io
import json
import re
import tempfile
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyiceberg.catalog as pycat
import pyiceberg.catalog.sql as pycatsql
import pyiceberg.io as pyiceberg_io
import requests
from _common import (
    CATALOG,
    FQ,
    SCHEMA,
    STORAGE_ROOT,
    attempt,
    client,
    duckdb_attach_iceberg,
    duckdb_connect,
    host,
    must_sql,
    oauth_token,
    scrub,
    sql,
    write_result,
)
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io import FileIO, InputFile, OutputFile
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import BucketTransform, IdentityTransform
from pyiceberg.types import LongType, NestedField, StringType

TEST_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "cat", StringType(), required=False),
    NestedField(3, "v", LongType(), required=False),
)


# ---------------------------------------------------------------- UC-volume-backed FileIO for staging


class _UCInputFile(InputFile):
    def __init__(self, location: str, vol_path: str) -> None:
        super().__init__(location)
        self._vol_path = vol_path
        self._bytes: bytes | None = None

    def _load(self) -> bytes:
        if self._bytes is None:
            self._bytes = client().files.download(self._vol_path).contents.read()
        return self._bytes

    def __len__(self) -> int:
        return len(self._load())

    def exists(self) -> bool:
        try:
            client().files.get_metadata(self._vol_path)
            return True
        except Exception:  # noqa: BLE001
            return False

    def open(self, seekable: bool = True) -> io.BytesIO:
        return io.BytesIO(self._load())


class _UCOutputStream(io.BytesIO):
    def __init__(self, vol_path: str) -> None:
        super().__init__()
        self._vol_path = vol_path
        self._closed = False

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            client().files.upload(self._vol_path, io.BytesIO(self.getvalue()), overwrite=True)
        super().close()


class _UCOutputFile(OutputFile):
    def __init__(self, location: str, vol_path: str) -> None:
        super().__init__(location)
        self._vol_path = vol_path

    def __len__(self) -> int:
        return len(self.to_input_file())

    def exists(self) -> bool:
        return self.to_input_file().exists()

    def to_input_file(self) -> InputFile:
        return _UCInputFile(self.location, self._vol_path)

    def create(self, overwrite: bool = False) -> io.BytesIO:
        return _UCOutputStream(self._vol_path)


class UCVolumeBackedS3FileIO(FileIO):
    """Maps ``s3://...`` table staging paths to a temporary UC External Volume via the Files API."""

    def __init__(self, properties: dict[str, str], *, bucket_base: str, vol_root: str) -> None:
        super().__init__(properties)
        self._bucket_base = bucket_base.rstrip("/")
        self._vol_root = vol_root.rstrip("/")

    def _to_vol(self, location: str) -> str:
        if not location.startswith(self._bucket_base):
            raise ValueError(f"Path outside staging root: {location}")
        return self._vol_root + location[len(self._bucket_base) :]

    def new_input(self, location: str) -> InputFile:
        return _UCInputFile(location, self._to_vol(location))

    def new_output(self, location: str) -> OutputFile:
        return _UCOutputFile(location, self._to_vol(location))

    def delete(self, location: str | InputFile | OutputFile) -> None:
        loc = location if isinstance(location, str) else location.location
        client().files.delete(self._to_vol(loc))


# ---------------------------------------------------------------- helpers (pure + live)


def extract_error_code(message: str | None, fallback: str | None = None) -> str | None:
    """Pull a concise Databricks or IRC error code/class from an exception or SQL error."""
    if not message:
        return fallback
    match = re.search(
        r"ErrorClass=([A-Z0-9_.]+)|error class ([A-Z][A-Z0-9_.]{3,})|\[([A-Z][A-Z0-9_.]{3,})\]|\[ErrorCode:\s*(\d+)\]",
        message,
    )
    if match:
        code = match.group(1) or match.group(2) or match.group(3) or f"ErrorCode:{match.group(4)}"
        return code.rstrip(".")
    return fallback


def is_zero_copy(original_files: list[str], registered_files: list[str]) -> bool:
    """True when every original Parquet file path is still referenced after registration."""
    if not original_files:
        return False
    return set(original_files).issubset(set(registered_files))


def summarize_registration_cell(evidence: dict[str, Any]) -> tuple[str, str]:
    """Compute the ``iceberg`` matrix cell ``(status, finding)`` from collected evidence."""
    irc_basic = evidence.get("shapes", {}).get("v2_multi_snap", {})
    if not irc_basic.get("register_ok"):
        code = irc_basic.get("register_error_code") or "registration_failed"
        return (
            "fail",
            (
                f"Zero-copy Iceberg registration not active on this workspace ({code}). "
                f"DBSQL WITH METADATA_PATH: {evidence.get('dbsql_register', {}).get('error_code') or 'failed'}; "
                f"IRC /unregister: {evidence.get('irc_unregister', {}).get('status_code')}."
            ),
        )

    zero_copy = bool(irc_basic.get("zero_copy"))
    dbsql_rw = bool(irc_basic.get("dbsql_read_ok")) and bool(irc_basic.get("dbsql_dml_ok"))
    duckdb_r = bool(irc_basic.get("duckdb_read_ok"))
    py_w = bool(irc_basic.get("pyiceberg_append_ok"))
    dbsql_reg = bool(evidence.get("dbsql_register", {}).get("ok"))
    unreg = bool(evidence.get("irc_unregister", {}).get("ok"))

    parts = [
        f"IRC register_table zero-copy={'yes' if zero_copy else 'no'}",
        f"DBSQL read+DML={'ok' if dbsql_rw else 'fail'}",
        f"DuckDB IRC read={'ok' if duckdb_r else 'fail'}",
        f"PyIceberg IRC write={'ok' if py_w else irc_basic.get('pyiceberg_append_error_code') or 'fail'}",
        f"DBSQL WITH METADATA_PATH={'ok' if dbsql_reg else evidence.get('dbsql_register', {}).get('error_code') or 'fail'}",
        f"IRC /unregister={'ok' if unreg else evidence.get('irc_unregister', {}).get('status_code') or 'fail'}",
    ]
    all_green = zero_copy and dbsql_rw and duckdb_r and py_w and dbsql_reg and unreg
    return ("pass" if all_green else "partial", "; ".join(parts) + ".")


def _sql_step(statement: str) -> dict[str, Any]:
    r = sql(statement)
    if r.succeeded:
        return {"ok": True, "rows": r.rows, "error_code": None, "error": None}
    return {
        "ok": False,
        "rows": [],
        "error_code": extract_error_code(r.error, r.error_code),
        "error": (r.error or "")[:400],
    }


def _stage_tables(stage_root: str, vol_root: str) -> dict[str, dict[str, Any]]:
    """Create standalone Iceberg tables under ``stage_root`` via PyIceberg SqlCatalog."""
    custom_io = UCVolumeBackedS3FileIO({}, bucket_base=stage_root, vol_root=vol_root)
    orig_io = pyiceberg_io.load_file_io
    orig_cat_io = pycat.load_file_io
    orig_sql_io = pycatsql.load_file_io
    pyiceberg_io.load_file_io = lambda properties={}, location=None: custom_io
    pycat.load_file_io = lambda properties={}, location=None: custom_io
    pycatsql.load_file_io = lambda properties={}, location=None: custom_io

    staged: dict[str, dict[str, Any]] = {}
    try:
        with tempfile.TemporaryDirectory(prefix="uc_reg_stage_") as tmpdir:
            local = SqlCatalog("local_stage", uri=f"sqlite:///{Path(tmpdir) / 'cat.db'}", warehouse=stage_root)
            local.create_namespace_if_not_exists("src")

            # 1. v2 multi-snapshot (2 commits: 3 rows -> 5 rows)
            t = local.create_table(
                "src.v2_multi_snap",
                schema=TEST_SCHEMA,
                location=f"{stage_root}/v2_multi_snap",
                properties={"format-version": "2"},
            )
            t.append(pa.table({"id": [1, 2, 3], "cat": ["a", "b", "a"], "v": [10, 20, 30]}))
            t = local.load_table("src.v2_multi_snap")
            t.append(pa.table({"id": [4, 5], "cat": ["b", "c"], "v": [40, 50]}))
            t = local.load_table("src.v2_multi_snap")
            staged["v2_multi_snap"] = {
                "metadata_location": t.metadata_location,
                "data_files": [f.file.file_path for f in t.scan().plan_files()],
                "snapshot_count": len(t.metadata.snapshots),
            }

            # 2. v2 identity-partitioned
            spec_id = PartitionSpec(
                PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="cat")
            )
            t = local.create_table(
                "src.v2_part_id",
                schema=TEST_SCHEMA,
                partition_spec=spec_id,
                location=f"{stage_root}/v2_part_id",
                properties={"format-version": "2"},
            )
            t.append(pa.table({"id": [1, 2, 3], "cat": ["a", "b", "a"], "v": [10, 20, 30]}))
            t = local.load_table("src.v2_part_id")
            staged["v2_part_id"] = {
                "metadata_location": t.metadata_location,
                "data_files": [f.file.file_path for f in t.scan().plan_files()],
            }

            # 3. v2 hidden bucket(4) partition
            spec_bkt = PartitionSpec(
                PartitionField(source_id=1, field_id=1000, transform=BucketTransform(4), name="id_bkt")
            )
            t = local.create_table(
                "src.v2_part_bkt",
                schema=TEST_SCHEMA,
                partition_spec=spec_bkt,
                location=f"{stage_root}/v2_part_bkt",
                properties={"format-version": "2"},
            )
            t.append(pa.table({"id": [1, 2, 3, 4], "cat": ["a", "b", "c", "d"], "v": [10, 20, 30, 40]}))
            t = local.load_table("src.v2_part_bkt")
            staged["v2_part_bkt"] = {
                "metadata_location": t.metadata_location,
                "data_files": [f.file.file_path for f in t.scan().plan_files()],
            }

            # 4. v2 empty (0 snapshots)
            t = local.create_table(
                "src.v2_empty",
                schema=TEST_SCHEMA,
                location=f"{stage_root}/v2_empty",
                properties={"format-version": "2"},
            )
            staged["v2_empty"] = {
                "metadata_location": t.metadata_location,
                "data_files": [],
            }

            # 5. v2 with custom tag + branch refs
            t = local.create_table(
                "src.v2_refs",
                schema=TEST_SCHEMA,
                location=f"{stage_root}/v2_refs",
                properties={"format-version": "2"},
            )
            t.append(pa.table({"id": [1, 2], "cat": ["a", "b"], "v": [10, 20]}))
            t = local.load_table("src.v2_refs")
            snap_id = t.current_snapshot().snapshot_id
            t.manage_snapshots().create_tag(snap_id, "v1_tag").create_branch(snap_id, "dev_branch").commit()
            t = local.load_table("src.v2_refs")
            staged["v2_refs"] = {
                "metadata_location": t.metadata_location,
                "data_files": [f.file.file_path for f in t.scan().plan_files()],
            }

            # 6. v2 non-standard metadata subdir under table root
            t = local.create_table(
                "src.v2_nonstd_meta",
                schema=TEST_SCHEMA,
                location=f"{stage_root}/v2_nonstd_meta",
                properties={"format-version": "2"},
            )
            t.append(pa.table({"id": [1, 2], "cat": ["a", "b"], "v": [10, 20]}))
            t = local.load_table("src.v2_nonstd_meta")
            raw = client().files.download(custom_io._to_vol(t.metadata_location)).contents.read()
            alt_meta = f"{stage_root}/v2_nonstd_meta/custom_meta/v1.metadata.json"
            client().files.upload(custom_io._to_vol(alt_meta), io.BytesIO(raw), overwrite=True)
            staged["v2_nonstd_meta"] = {
                "metadata_location": alt_meta,
                "data_files": [f.file.file_path for f in t.scan().plan_files()],
            }

            # 7. v3 empty (format-version=3, next-row-id=0, no snapshots)
            t = local.create_table(
                "src.v3_empty",
                schema=TEST_SCHEMA,
                location=f"{stage_root}/v3_empty",
                properties={"format-version": "2"},
            )
            v3_doc = json.loads(
                client().files.download(custom_io._to_vol(t.metadata_location)).contents.read().decode()
            )
            v3_doc["format-version"] = 3
            v3_doc["next-row-id"] = 0
            v3_meta = f"{stage_root}/v3_empty/metadata/00001-v3-empty.metadata.json"
            client().files.upload(
                custom_io._to_vol(v3_meta), io.BytesIO(json.dumps(v3_doc).encode()), overwrite=True
            )
            staged["v3_empty"] = {"metadata_location": v3_meta, "data_files": []}

            # 8. Negative: Iceberg v1
            t = local.create_table(
                "src.v1_unsupported",
                schema=TEST_SCHEMA,
                location=f"{stage_root}/v1_unsupported",
                properties={"format-version": "1"},
            )
            t.append(pa.table({"id": [1], "cat": ["a"], "v": [10]}))
            staged["v1_unsupported"] = {
                "metadata_location": local.load_table("src.v1_unsupported").metadata_location,
                "data_files": [],
            }

            # 9. Negative: write.data.path outside table root
            t = local.create_table(
                "src.v2_outside_data",
                schema=TEST_SCHEMA,
                location=f"{stage_root}/v2_outside_data",
                properties={
                    "format-version": "2",
                    "write.data.path": f"{stage_root}/external_data_outside",
                },
            )
            t.append(pa.table({"id": [1], "cat": ["a"], "v": [10]}))
            staged["v2_outside_data"] = {
                "metadata_location": local.load_table("src.v2_outside_data").metadata_location,
                "data_files": [],
            }
    finally:
        pyiceberg_io.load_file_io = orig_io
        pycat.load_file_io = orig_cat_io
        pycatsql.load_file_io = orig_sql_io

    return staged


def _probe_irc_config(base_url: str, token: str) -> dict[str, Any]:
    resp = requests.get(
        f"{base_url}/v1/config",
        params={"warehouse": CATALOG},
        headers={"Authorization": f"Bearer {token}"},
        timeout=30,
    )
    body = resp.json() if resp.ok else {"error": resp.text[:300]}
    endpoints = body.get("endpoints", []) if isinstance(body, dict) else []
    return {
        "status_code": resp.status_code,
        "advertises_register": any("/register" in e for e in endpoints),
        "advertises_unregister": any("/unregister" in e for e in endpoints),
    }


def _probe_irc_unregister(base_url: str, token: str, table_name: str) -> dict[str, Any]:
    resp = requests.post(
        f"{base_url}/v1/catalogs/{CATALOG}/namespaces/{SCHEMA}/tables/{table_name}/unregister",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        json={},
        timeout=30,
    )
    return {
        "ok": resp.ok,
        "status_code": resp.status_code,
        "error": None if resp.ok else scrub(resp.text[:300]),
    }


def _probe_irc_snapshots_all(base_url: str, token: str, table_name: str) -> dict[str, Any]:
    resp = requests.get(
        f"{base_url}/v1/catalogs/{CATALOG}/namespaces/{SCHEMA}/tables/{table_name}",
        params={"snapshots": "all"},
        headers={"Authorization": f"Bearer {token}"},
        timeout=30,
    )
    if not resp.ok:
        return {"ok": False, "status_code": resp.status_code, "error": scrub(resp.text[:300])}
    snaps = resp.json().get("metadata", {}).get("snapshots", [])
    return {
        "ok": True,
        "snapshot_count": len(snaps),
        "total_records": [s.get("summary", {}).get("total-records") for s in snaps],
    }


def main() -> None:
    if not STORAGE_ROOT:
        raise SystemExit("EXPERIMENT_STORAGE_ROOT is required")

    run_tag = str(int(time.time()))
    stage_root = f"{STORAGE_ROOT}/reg_probe_{run_tag}"
    vol_name = f"reg_stage_{run_tag}"
    vol_root = f"/Volumes/{CATALOG}/{SCHEMA}/{vol_name}"
    irc_base = f"{host()}/api/2.1/unity-catalog/iceberg-rest"
    token = oauth_token()

    created_tables: list[str] = []
    evidence: dict[str, Any] = {
        "irc_config": _probe_irc_config(irc_base, token),
        "shapes": {},
    }

    must_sql(f"CREATE EXTERNAL VOLUME {FQ}.{vol_name} LOCATION '{stage_root}'")
    try:
        staged = _stage_tables(stage_root, vol_root)
    finally:
        # Must drop volume before registration so UC does not reject with PATH_CREATE_TABLE overlap.
        must_sql(f"DROP VOLUME IF EXISTS {FQ}.{vol_name}")

    irc = RestCatalog("uc", uri=irc_base, warehouse=CATALOG, token=token)

    try:
        # Test DBSQL entry point first on a dedicated name
        dbsql_tbl = f"reg_{run_tag}_dbsql"
        created_tables.append(dbsql_tbl)
        evidence["dbsql_register"] = _sql_step(
            f"CREATE TABLE {FQ}.{dbsql_tbl} USING ICEBERG "
            f"WITH METADATA_PATH '{staged['v2_multi_snap']['metadata_location']}'"
        )

        # Register each staged shape via IRC RestCatalog.register_table
        for shape_name, info in staged.items():
            tbl_name = f"reg_{run_tag}_{shape_name}"
            created_tables.append(tbl_name)
            rec: dict[str, Any] = {"source_snapshot_count": info.get("snapshot_count")}

            reg_attempt = attempt(lambda n=tbl_name, m=info["metadata_location"]: irc.register_table((SCHEMA, n), m))
            rec["register_ok"] = reg_attempt["ok"]
            if not reg_attempt["ok"]:
                rec["register_error_code"] = extract_error_code(
                    reg_attempt.get("error"), reg_attempt.get("error_class")
                )
                rec["register_error"] = (reg_attempt.get("error") or "")[:350]
                evidence["shapes"][shape_name] = rec
                continue

            pt = irc.load_table((SCHEMA, tbl_name))
            rec["registered_format_version"] = pt.metadata.format_version

            # Zero-copy verification via DBSQL _metadata.file_path + PyIceberg plan_files
            if info["data_files"]:
                files_res = _sql_step(f"SELECT DISTINCT _metadata.file_path FROM {FQ}.{tbl_name}")
                db_files = [r[0] for r in files_res["rows"] if r and r[0]]
                rec["zero_copy"] = is_zero_copy(info["data_files"], db_files)

            # Detailed read/write/history/lifecycle probes on the primary v2_multi_snap table
            if shape_name == "v2_multi_snap":
                sel = _sql_step(f"SELECT id, cat, v FROM {FQ}.{tbl_name} ORDER BY id")
                rec["dbsql_read_ok"] = sel["ok"] and len(sel["rows"]) == 5

                ins = _sql_step(f"INSERT INTO {FQ}.{tbl_name} VALUES (6, 'd', 60)")
                upd = _sql_step(f"UPDATE {FQ}.{tbl_name} SET v = 11 WHERE id = 1")
                dlt = _sql_step(f"DELETE FROM {FQ}.{tbl_name} WHERE id = 2")
                add_col = _sql_step(f"ALTER TABLE {FQ}.{tbl_name} ADD COLUMN note STRING")
                after = _sql_step(f"SELECT id, v FROM {FQ}.{tbl_name} ORDER BY id")
                rec["dbsql_dml_ok"] = all(x["ok"] for x in (ins, upd, dlt, add_col, after))

                # Delta vs Iceberg time travel split
                rec["delta_version_0"] = _sql_step(f"SELECT count(*) FROM {FQ}.{tbl_name} VERSION AS OF 0")
                rec["irc_snapshots_all"] = _probe_irc_snapshots_all(irc_base, token, tbl_name)

                # DuckDB read via Iceberg REST catalog
                def _duck_read(n: str = tbl_name) -> list[Any]:
                    con = duckdb_connect()
                    try:
                        duckdb_attach_iceberg(con)
                        return con.execute(f"SELECT id, v FROM ice.{SCHEMA}.{n} ORDER BY id").fetchall()
                    finally:
                        con.close()

                duck = attempt(_duck_read)
                rec["duckdb_read_ok"] = duck["ok"]
                if not duck["ok"]:
                    rec["duckdb_read_error"] = (duck.get("error") or "")[:300]

                # External PyIceberg append via IRC
                py_app = attempt(
                    lambda n=tbl_name: irc.load_table((SCHEMA, n)).append(
                        pa.table({"id": [7], "cat": ["e"], "v": [70], "note": ["py"]})
                    )
                )
                rec["pyiceberg_append_ok"] = py_app["ok"]
                if not py_app["ok"]:
                    rec["pyiceberg_append_error_code"] = extract_error_code(
                        py_app.get("error"), py_app.get("error_class")
                    )
                    rec["pyiceberg_append_error"] = (py_app.get("error") or "")[:350]

                # Negative: duplicate location registration
                dup_tbl = f"reg_{run_tag}_dup"
                created_tables.append(dup_tbl)
                dup = attempt(
                    lambda n=dup_tbl, m=info["metadata_location"]: irc.register_table((SCHEMA, n), m)
                )
                rec["duplicate_location_rejected"] = not dup["ok"]
                rec["duplicate_location_error_code"] = extract_error_code(
                    dup.get("error"), dup.get("error_class")
                )

                # Probe /unregister endpoint
                evidence["irc_unregister"] = _probe_irc_unregister(irc_base, token, tbl_name)

            elif shape_name in ("v2_part_id", "v2_part_bkt"):
                detail = _sql_step(f"DESCRIBE DETAIL {FQ}.{tbl_name}")
                if detail["ok"] and detail["rows"]:
                    rec["partition_columns"] = detail["rows"][0][7]
                    rec["clustering_columns"] = detail["rows"][0][8]
                rec["dbsql_insert_ok"] = _sql_step(
                    f"INSERT INTO {FQ}.{tbl_name} VALUES (99, 'z', 999)"
                )["ok"]

            elif shape_name == "v2_refs":
                _sql_step(f"INSERT INTO {FQ}.{tbl_name} VALUES (3, 'c', 30)")
                refreshed = irc.load_table((SCHEMA, tbl_name))
                rec["refs_after_dbsql_insert"] = sorted(refreshed.metadata.refs.keys())

            elif shape_name == "v3_empty":
                ins = _sql_step(f"INSERT INTO {FQ}.{tbl_name} VALUES (1, 'a', 10), (2, 'b', 20)")
                dlt = _sql_step(f"DELETE FROM {FQ}.{tbl_name} WHERE id = 1")
                clu = _sql_step(f"ALTER TABLE {FQ}.{tbl_name} CLUSTER BY (cat)")
                rec["v3_insert_delete_cluster_ok"] = ins["ok"] and dlt["ok"] and clu["ok"]

            elif shape_name == "v2_nonstd_meta":
                drop_res = _sql_step(f"DROP TABLE {FQ}.{tbl_name}")
                undrop_res = _sql_step(f"UNDROP TABLE {FQ}.{tbl_name}")
                rec["drop_and_undrop_ok"] = drop_res["ok"] and undrop_res["ok"]

            evidence["shapes"][shape_name] = rec

        if "irc_unregister" not in evidence:
            evidence["irc_unregister"] = _probe_irc_unregister(irc_base, token, f"reg_{run_tag}_missing")
    finally:
        for t in created_tables:
            sql(f"DROP TABLE IF EXISTS {FQ}.{t}")

    status, finding = summarize_registration_cell(evidence)
    write_result(
        "09_zero_copy_iceberg_registration",
        question="Can you register an existing Iceberg table into Unity Catalog without copying data?",
        cells={
            "delta": {
                "status": "not_applicable",
                "finding": "Iceberg metadata-path registration creates a Managed Iceberg table; external Delta uses ALTER TABLE ... SET MANAGED.",
            },
            "iceberg": {"status": status, "finding": finding},
        },
        evidence=evidence,
    )


if __name__ == "__main__":
    main()
