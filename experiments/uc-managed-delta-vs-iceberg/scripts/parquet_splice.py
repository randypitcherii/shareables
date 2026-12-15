"""Construct only tiny, synthetic single-row-group Parquet controls."""

import io

import pyarrow as pa
import pyarrow.parquet as pq

# (supply field IDs, physically include the identity partition)
VARIANTS = {
    "original": (False, False),
    "footer_only": (True, False),
    "constant_only": (False, True),
    "spliced": (True, True),
    "spliced_mapped": (True, True),
}


def _encode(ids, constant):
    arrays = [pa.array([90, 70]), pa.array([1, 2]), pa.array(["west", "west"])]
    fields = [
        pa.field(name, arr.type, metadata={"PARQUET:field_id": str(fid)} if ids else None)
        for (name, fid), arr in zip([("v", 3), ("id", 1), ("cat", 2)], arrays, strict=True)
    ]
    n = 3 if constant else 2
    buf = io.BytesIO()
    pq.write_table(
        pa.Table.from_arrays(arrays[:n], schema=pa.schema(fields[:n])),
        buf,
        store_schema=False,
        row_group_size=2,
    )
    return buf.getvalue()


def body(data):
    return data[: -8 - int.from_bytes(data[-8:-4], "little")]


def fixture(case):
    original = _encode(False, False)
    if case == "original":
        return original
    prefix = body(original)
    # Use a second deterministic write as an offset-correct suffix template, not a
    # general footer editor. Never combine bytes if a writer changed the old pages.
    template = _encode(*VARIANTS[case])
    if not body(template).startswith(prefix):
        raise ValueError("Parquet writer did not preserve the original column chunks")
    return prefix + template[len(prefix) :]
