"""Filesystem-confined format writer regressions."""

import json

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from fsspec.implementations.dirfs import DirFileSystem

import fsspeckit.core.ext  # noqa: F401


def confined_fs(tmp_path, monkeypatch):
    root = tmp_path / "root"
    cwd = tmp_path / "cwd"
    root.mkdir()
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    return DirFileSystem(str(root)), root, cwd


class NoAppendDirFileSystem(DirFileSystem):
    """DirFileSystem that refuses append opens, like append-less remotes."""

    def open(self, path, mode="rb", *args, **kwargs):
        if "a" in mode:
            raise NotImplementedError("append is not supported by this filesystem")
        return super().open(path, mode, *args, **kwargs)


def test_parquet_keeps_arrow_tables_and_path_boundary(tmp_path, monkeypatch):
    fs, root, cwd = confined_fs(tmp_path, monkeypatch)
    table = pa.table({"x": [1]})

    metadata = fs.write_parquet(table, "data.parquet")
    fs.write_parquet([table, pa.table({"x": [2]})], "many.parquet")

    assert metadata.num_rows == 1
    assert metadata.to_dict()["row_groups"][0]["columns"][0]["file_path"] == "data.parquet"
    assert fs.read_parquet("data.parquet").to_pydict() == {"x": [1]}
    assert fs.read_parquet("many.parquet").to_pydict() == {"x": [1, 2]}
    assert (root / "data.parquet").exists()
    assert not (cwd / "data.parquet").exists()

    with pytest.raises(ValueError, match="empty|Unsupported"):
        fs.write_parquet([], "empty.parquet")
    with pytest.raises(ValueError, match="Unsupported"):
        fs.write_parquet("not-a-table", "unsupported.parquet")
    assert not (root / "empty.parquet").exists()
    assert not (cwd / "empty.parquet").exists()


def test_csv_normalizes_inputs_and_appends_without_escape(tmp_path, monkeypatch):
    fs, root, cwd = confined_fs(tmp_path, monkeypatch)
    inputs = [
        (pa.table({"x": [1]}), "arrow.csv", 1),
        (pd.DataFrame({"x": [2]}), "pandas.csv", 2),
        (pl.DataFrame({"x": [3]}), "polars.csv", 3),
        ({"x": [4]}, "dict.csv", 4),
        ([{"x": 5}], "records.csv", 5),
    ]

    for data, path, expected in inputs:
        fs.write_csv(data, path)
        assert fs.read_csv(path)["x"].to_list() == [expected]
        assert not (cwd / path).exists()

    fs.write_csv(pl.DataFrame({"x": [6]}), "append.csv", append=True)
    fs.write_csv(pl.DataFrame({"x": [7]}), "append.csv", append=True)
    assert fs.read_csv("append.csv")["x"].to_list() == [6, 7]
    assert (root / "append.csv").read_bytes() == b"x\n6\n7\n"

    fs.write_csv(pl.DataFrame({"x": [8]}), "conflict.csv")
    before = (root / "conflict.csv").read_bytes()
    with pytest.raises(ValueError, match="include_header"):
        fs.write_csv(pl.DataFrame({"x": [9]}), "conflict.csv", append=True, include_header=True)
    assert (root / "conflict.csv").read_bytes() == before


def test_json_append_is_valid_json_lines_and_plain_shape_stays_columnar(
    tmp_path, monkeypatch
):
    fs, root, cwd = confined_fs(tmp_path, monkeypatch)

    fs.write_json({"x": 1}, "events.jsonl")
    fs.write_json({"x": 2}, "events.jsonl", append=True)
    assert fs.read_json("events.jsonl", jsonlines=True).to_dict(as_series=False) == {"x": [1, 2]}
    assert (root / "events.jsonl").read_bytes() == b'{"x":1}\n{"x":2}\n'
    assert not (cwd / "events.jsonl").exists()

    fs.write_json(pl.DataFrame({"x": [1, 2]}), "frame.json")
    assert json.loads((root / "frame.json").read_text()) == {"x": [1, 2]}


def test_write_files_dispatch_and_overwrite_stay_on_supplied_filesystem(
    tmp_path, monkeypatch
):
    fs, root, cwd = confined_fs(tmp_path, monkeypatch)
    (root / "data.csv").write_text("x\n1\n")
    (cwd / "data.csv").write_text("outside\n")

    fs.write_files({"x": [2]}, "data.csv", format="csv", mode="overwrite")

    assert (root / "data.csv").read_text() == "x\n2\n"
    assert (cwd / "data.csv").read_text() == "outside\n"


def test_csv_arrow_append_surfaces_capability_error_without_escape(
    tmp_path, monkeypatch
):
    """Appending CSV through an append-less filesystem fails explicitly (spec 2)."""
    root = tmp_path / "root"
    cwd = tmp_path / "cwd"
    root.mkdir()
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    fs = NoAppendDirFileSystem(str(root))

    with pytest.raises(NotImplementedError):
        fs.write_csv(pa.table({"x": [1]}), "cap.csv", append=True)
    assert not (root / "cap.csv").exists()
    assert not (cwd / "cap.csv").exists()

    with pytest.raises(NotImplementedError):
        fs.write_json({"x": 1}, "cap.jsonl", append=True)
    assert not (root / "cap.jsonl").exists()
    assert not (cwd / "cap.jsonl").exists()


def test_json_append_writes_one_record_per_list_element(tmp_path, monkeypatch):
    """Plain write then list append yields separate JSON Lines values (spec 3)."""
    fs, root, cwd = confined_fs(tmp_path, monkeypatch)

    fs.write_json({"x": 1}, "events.jsonl")
    fs.write_json([{"x": 2}, {"x": 3}], "events.jsonl", append=True)

    assert (root / "events.jsonl").read_bytes() == b'{"x":1}\n{"x":2}\n{"x":3}\n'
    assert fs.read_json("events.jsonl", jsonlines=True).to_dict(as_series=False) == {
        "x": [1, 2, 3]
    }
    assert not (cwd / "events.jsonl").exists()


def test_parquet_supplied_schema_casts_and_returns_metadata(tmp_path, monkeypatch):
    """A supplied schema is cast on write and metadata names the logical path."""
    import pyarrow.parquet as pq

    fs, root, cwd = confined_fs(tmp_path, monkeypatch)
    schema = pa.schema([("x", pa.float64())])

    metadata = fs.write_parquet(pa.table({"x": [1]}), "typed.parquet", schema=schema)

    assert metadata.num_rows == 1
    assert metadata.to_dict()["row_groups"][0]["columns"][0]["file_path"] == (
        "typed.parquet"
    )
    written = pq.read_table(str(root / "typed.parquet"))
    assert written.schema.field("x").type == pa.float64()
    assert written.to_pydict() == {"x": [1.0]}
    assert not (cwd / "typed.parquet").exists()


def test_csv_append_to_empty_and_unterminated_files(tmp_path, monkeypatch):
    """Empty targets get a header; unterminated nonempty targets get separated."""
    fs, root, _ = confined_fs(tmp_path, monkeypatch)

    with fs.open("empty.csv", "wb"):
        pass
    fs.write_csv(pl.DataFrame({"x": [5]}), "empty.csv", append=True)
    assert (root / "empty.csv").read_bytes() == b"x\n5\n"

    (root / "unterminated.csv").write_bytes(b"x\n1")
    fs.write_csv(pl.DataFrame({"x": [7]}), "unterminated.csv", append=True)
    assert (root / "unterminated.csv").read_bytes() == b"x\n1\n7\n"
    assert fs.read_csv("unterminated.csv")["x"].to_list() == [1, 7]
