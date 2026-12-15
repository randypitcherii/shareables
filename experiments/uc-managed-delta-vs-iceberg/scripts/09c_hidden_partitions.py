"""Generate independent v2 tables with hidden transforms, never adopt an existing table."""

import importlib
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import (
    BucketTransform,
    DayTransform,
    HourTransform,
    MonthTransform,
    TruncateTransform,
    YearTransform,
)
from pyiceberg.types import LongType, NestedField, StringType, TimestamptzType

r = importlib.import_module("09_zero_copy_iceberg_registration")
SCHEMA = Schema(
    NestedField(1, "id", LongType()),
    NestedField(2, "cat", StringType()),
    NestedField(3, "ts", TimestamptzType()),
)
TRANSFORMS = {
    "bucket4": (1, BucketTransform(4)),
    "prefix2": (2, TruncateTransform(2)),
    "year_ts": (3, YearTransform()),
    "month_ts": (3, MonthTransform()),
    "day_ts": (3, DayTransform()),
    "hour_ts": (3, HourTransform()),
}
CASES = {k: [k] for k in TRANSFORMS} | {"day_bucket": ["day_ts", "bucket4"]}
ROWS = pa.table(
    {
        "id": [1, 2, 3, 4],
        "cat": ["west", "well", "east", "eats"],
        "ts": pa.array(
            [
                datetime.fromisoformat(v).replace(tzinfo=UTC)
                for v in [
                    "2025-12-31T23:59:59",
                    "2026-01-01T00:00:00",
                    "2026-01-01T01:00:00",
                    "2026-02-01T00:00:00",
                ]
            ],
            type=pa.timestamp("us", tz="UTC"),
        ),
    }
)


def build(root, fs):
    out = {}
    with tempfile.TemporaryDirectory() as temp:
        cat = r.SqlCatalog("hidden", uri=f"sqlite:///{temp}/db", warehouse=root)
        cat.create_namespace("src")
        for name, keys in CASES.items():
            spec = PartitionSpec(
                *(
                    PartitionField(
                        source_id=TRANSFORMS[k][0],
                        field_id=1000 + i,
                        transform=TRANSFORMS[k][1],
                        name=k + "_key",
                    )
                    for i, k in enumerate(keys)
                )
            )
            table = cat.create_table(
                "src." + name,
                schema=SCHEMA,
                location=root + "/" + name,
                partition_spec=spec,
                properties={"format-version": "2"},
            )
            table.append(ROWS)
            table = cat.load_table("src." + name)
            out[name] = (table.metadata_location, sorted(f.file.file_path for f in table.scan().plan_files()))
    return out


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        print({k: len(v[1]) for k, v in build(Path(tmp).as_uri(), PyArrowFileIO()).items()})
