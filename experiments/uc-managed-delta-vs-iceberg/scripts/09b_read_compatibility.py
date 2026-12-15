"""Run only on new synthetic roots. Never accepts a source table or existing path."""

import importlib
import io
import json
import sys
import tempfile
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from parquet_splice import VARIANTS, fixture
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.typedef import Record

r = importlib.import_module("09_zero_copy_iceberg_registration")
shapes = ["ids", "mapped", "alias", "no_map", "part_full", "part_missing", "both", "ids_map", "sql_ids"]


def build(root, fs, cases=shapes):
    with tempfile.TemporaryDirectory() as temp:
        cat = r.SqlCatalog("fixtures", uri=f"sqlite:///{temp}/db", warehouse=root)
        cat.create_namespace("src")
        out = {}
        for s in cases:
            part = s.startswith("part") or s == "both" or s in VARIANTS
            missing = s in ("part_missing", "both")
            ids = s in ("ids", "ids_map", "part_full", "part_missing", "sql_ids")
            spec = (
                r.PartitionSpec(
                    r.PartitionField(source_id=2, field_id=1000, transform=r.IdentityTransform(), name="cat")
                )
                if part
                else r.PartitionSpec()
            )
            loc = root + "/" + s
            path = loc + "/data/legacy.parquet"
            mapping = json.loads(r.TEST_SCHEMA.name_mapping.model_dump_json())
            if s == "alias":
                mapping[2]["names"].append("old_v")
            props = {"format-version": "2"}
            if s in {"mapped", "alias", "both", "ids_map", "original", "spliced_mapped"}:
                props["schema.name-mapping.default"] = json.dumps(mapping)
            t = cat.create_table(
                "src." + s, schema=r.TEST_SCHEMA, location=loc, partition_spec=spec, properties=props
            )
            if s in VARIANTS:
                payload = fixture(s)
            else:
                fields = []
                values = []
                for i, k, v in [
                    (3, "old_v" if s == "alias" else "v", [90, 70]),
                    (1, "id", [1, 2]),
                    (2, "cat", ["west", "west"]),
                ]:
                    if i == 2 and missing:
                        continue
                    values.append(pa.array(v))
                    fields.append(
                        pa.field(k, values[-1].type, metadata={"PARQUET:field_id": str(i)} if ids else None)
                    )
                b = io.BytesIO()
                pq.write_table(pa.Table.from_arrays(values, schema=pa.schema(fields)), b, store_schema=False)
                payload = b.getvalue()
            with fs.new_output(path).create() as f:
                f.write(payload)
            df = DataFile.from_args(
                content=DataFileContent.DATA,
                file_path=path,
                file_format=FileFormat.PARQUET,
                partition=Record("west") if part else Record(),
                record_count=2,
                file_size_in_bytes=len(payload),
            )
            with t.transaction() as tx, tx._append_snapshot_producer({}) as add:
                add.append_data_file(df)
            t = cat.load_table("src." + s)
            out[s] = (t.metadata_location, path)
            if root.startswith("file:"):
                try:
                    print(s, t.scan().to_arrow().to_pylist())
                except Exception as e:  # noqa: BLE001 - preserve per-case engine errors
                    print(s, type(e).__name__, str(e)[:140])
        return out


if __name__ == "__main__" and not sys.argv[1:]:
    with tempfile.TemporaryDirectory() as d:
        build(Path(d).as_uri(), PyArrowFileIO())
if __name__ == "__main__" and sys.argv[1:] in (
    ["--synthetic-uc"],
    ["--synthetic-sql"],
    ["--splice-rest"],
    ["--splice-sql"],
):
    w = r.client()
    schema = "registration_probe"
    fq = r.CATALOG + "." + schema
    if w.schemas.get(fq).effective_predictive_optimization_flag.value.value != "DISABLE":
        raise SystemExit("Disable predictive optimization on the disposable schema first")
    if w.catalogs.get(r.CATALOG).owner != w.current_user.me().user_name:
        raise SystemExit("Use a dedicated catalog you own")
    tag = "probe_" + uuid.uuid4().hex[:10]
    root = w.catalogs.get(r.CATALOG).storage_root + "/" + tag
    print(tag)
    vol = f"/Volumes/{r.CATALOG}/{schema}/{tag}"
    fs = r.UCVolumeBackedS3FileIO({}, bucket_base=root, vol_root=vol)
    r.must_sql(f"CREATE EXTERNAL VOLUME {fq}.{tag} LOCATION '{root}'")
    try:
        for mod in [r.pycat, r.pycatsql, r.pyiceberg_io]:
            mod.load_file_io = lambda *a, **kw: fs
        staged = build(root, fs, VARIANTS if sys.argv[1].startswith("--splice-") else shapes)
    finally:
        r.must_sql(f"DROP VOLUME {fq}.{tag}")
    irc = r.RestCatalog(
        "uc", uri=r.host() + "/api/2.1/unity-catalog/iceberg-rest", warehouse=r.CATALOG, token=r.oauth_token()
    )
    for s, (meta, path) in staged.items():
        name = tag + "_" + s
        table = fq + "." + name
        try:
            if (
                "--splice-sql" in sys.argv
                or s == "sql_ids"
                or (s != "ids_map" and "--synthetic-sql" in sys.argv)
            ):
                res = r.sql(f"CREATE TABLE {table} USING ICEBERG WITH METADATA_PATH '{meta}'")
                if not res.succeeded:
                    print(s, r.scrub(res.error or "")[:270])
                    continue
            else:
                irc.register_table((schema, name), meta)
            a = w.tables.get(table)
            print(s, a.table_type, a.effective_predictive_optimization_flag)
            res = r.sql(f"SELECT id,cat,v,_metadata.file_path FROM {table} ORDER BY id")
            print(s, [(row[:3], row[3] == path) for row in res.rows], (res.error or "")[:300])
            filtered = r.sql(f"SELECT id FROM {table} WHERE cat='west' AND v=70")
            print(s, "filter", filtered.rows, r.scrub(filtered.error or "")[:200])
        except Exception as e:  # noqa: BLE001 - preserve per-case engine errors
            print(s, type(e).__name__, r.scrub(str(e))[:330])
