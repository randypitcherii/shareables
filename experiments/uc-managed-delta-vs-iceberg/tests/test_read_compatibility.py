import importlib

import pyarrow.parquet as pq
import pytest
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.table import StaticTable

probe = importlib.import_module("09b_read_compatibility")


def test_legacy_parquet_controls(tmp_path):
    for case, (meta, path) in probe.build(tmp_path.as_uri(), PyArrowFileIO()).items():
        table = StaticTable.from_metadata(meta)
        schema = pq.read_schema(path)
        assert ("cat" in schema.names) == (case not in {"part_missing", "both"})
        assert ("old_v" in schema.names) == (case == "alias")
        assert ((schema.field("id").metadata or {}).get(b"PARQUET:field_id") == b"1") == (
            case in {"ids", "part_full", "part_missing", "ids_map", "sql_ids"}
        )
        if case == "no_map":
            with pytest.raises(ValueError, match="field-ids"):
                table.scan().to_arrow()
        else:
            assert table.scan().to_arrow().to_pydict() == {
                "id": [1, 2],
                "cat": ["west", "west"],
                "v": [90, 70],
            }


def test_hidden_transform_boundaries(tmp_path):
    hidden = importlib.import_module("09c_hidden_partitions")
    cases = hidden.build(tmp_path.as_uri(), PyArrowFileIO())
    assert {k: len(v[1]) for k, v in cases.items()} == {
        "bucket4": 3,
        "prefix2": 2,
        "year_ts": 2,
        "month_ts": 3,
        "day_ts": 3,
        "hour_ts": 4,
        "day_bucket": 4,
    }
    for meta, paths in cases.values():
        assert all(pq.read_schema(path).names == ["id", "cat", "ts"] for path in paths)
        table = StaticTable.from_metadata(meta)
        assert table.scan().to_arrow().sort_by("id").to_pylist() == hidden.ROWS.to_pylist()
        for predicate, ids in [
            ("id=3", [3]),
            ("cat LIKE 'we%'", [1, 2]),
            ("ts >= '2026-01-01T00:00:00+00:00' AND ts < '2026-01-02T00:00:00+00:00'", [2, 3]),
        ]:
            assert sorted(table.scan(row_filter=predicate).to_arrow()["id"].to_pylist()) == ids


def test_synthetic_splice_preserves_original_pages_and_rows(tmp_path):
    import pyarrow as pa
    from parquet_splice import VARIANTS, body, fixture

    original = fixture("original")
    before = pq.ParquetFile(pa.BufferReader(original))
    cases = probe.build(tmp_path.as_uri(), PyArrowFileIO(), VARIANTS)
    for name, (ids, constant) in VARIANTS.items():
        data = fixture(name)
        assert body(data).startswith(body(original))
        assert (len(body(data)) > len(body(original))) == constant
        file = pq.ParquetFile(pa.BufferReader(data))
        assert file.num_row_groups == before.num_row_groups == 1
        assert file.read(columns=["v", "id"]).equals(before.read())
        assert file.schema_arrow.names == ["v", "id"] + (["cat"] if constant else [])
        for field in file.schema_arrow:
            fid = (field.metadata or {}).get(b"PARQUET:field_id")
            assert fid == ({"v": b"3", "id": b"1", "cat": b"2"}[field.name] if ids else None)
        if constant:
            assert file.read(columns=["cat"]).column(0).to_pylist() == ["west", "west"]
        table = StaticTable.from_metadata(cases[name][0])
        if name == "constant_only":
            with pytest.raises(ValueError, match="field-ids"):
                table.scan().to_arrow()
        else:
            assert table.scan(row_filter="cat='west' AND v=70").to_arrow()["id"].to_pylist() == [2]
