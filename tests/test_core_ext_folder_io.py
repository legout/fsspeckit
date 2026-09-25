"""Folder and JSONL part-file I/O regressions."""

import json

import pandas as pd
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


def test_folder_reads_filter_suffix_union_columns_and_batch_by_file(tmp_path, monkeypatch):
    fs, root, _ = confined_fs(tmp_path, monkeypatch)
    (root / "csv").mkdir()
    (root / "csv" / "a.csv").write_text("x\n1\n")
    (root / "csv" / "b.csv").write_text("y\n2\n")

    result = fs.read_csv("csv")
    batches = list(fs.read_csv("csv", batch_size=1))

    assert result.to_dict(as_series=False) == {"x": [1, None], "y": [None, 2]}
    assert [batch.shape for batch in batches] == [(1, 1), (1, 1)]
    assert all(not isinstance(batch, list) for batch in batches)
    assert fs.read_csv("unmatched/*.csv").shape == (0, 0)
    with pytest.raises(FileNotFoundError):
        fs.read_csv("missing.csv")


def test_jsonl_reads_do_not_mix_json_and_union_records(tmp_path, monkeypatch):
    fs, root, _ = confined_fs(tmp_path, monkeypatch)
    (root / "logs").mkdir()
    (root / "logs" / "a.jsonl").write_bytes(b'{"x":1}\n')
    (root / "logs" / "b.jsonl").write_bytes(b'{"y":2}\n')
    (root / "logs" / "ignored.json").write_bytes(b'{"z":3}')

    result = fs.read_json("logs", jsonlines=True)
    dispatched = fs.read_files("logs", format="jsonl")

    assert result.to_dict(as_series=False) == {"x": [1, None], "y": [None, 2]}
    assert dispatched.to_dict(as_series=False) == result.to_dict(as_series=False)
    assert fs.read_json("unmatched/*.jsonl", jsonlines=True).shape == (0, 0)
    assert fs.read_json("unmatched/*.jsonl", jsonlines=True, concat=False) == []


def test_jsonl_parts_are_row_oriented_and_collision_safe(tmp_path, monkeypatch):
    fs, root, cwd = confined_fs(tmp_path, monkeypatch)
    (root / "parts").mkdir()

    fs.write_files(
        pa.table({"x": [1, 2]}), "parts", format="jsonl", mode="append"
    )
    fs.write_files(
        pd.DataFrame({"x": [3]}), "parts", format="jsonl", mode="append"
    )
    parts = sorted(fs.glob("parts/*.jsonl"))

    assert len(parts) == 2
    values = [
        json.loads(line)["x"]
        for part in parts
        for line in fs.open(part).read().splitlines()
    ]
    assert sorted(values) == [1, 2, 3]
    assert not list(cwd.glob("*.jsonl"))

    fs.write_files({"x": [4]}, "parts", basename="fixed", format="jsonl", mode="append")
    with pytest.raises(FileExistsError):
        fs.write_files({"x": [5]}, "parts", basename="fixed", format="jsonl", mode="append")
    with pytest.raises(ValueError, match="mode='append'"):
        fs.write_files({"x": [6]}, "parts", format="jsonl", mode="overwrite")



def test_folder_list_reads_empty_vs_missing_and_logical_file_paths(
    tmp_path, monkeypatch
):
    """Empty folders and unmatched globs read as empty; missing paths raise."""
    fs, root, _ = confined_fs(tmp_path, monkeypatch)
    (root / "csv").mkdir()
    (root / "csv" / "a.csv").write_text("x\n1\n")

    assert fs.read_csv("csv", include_file_path=True)["file_path"].to_list() == [
        "csv/a.csv"
    ]
    (root / "emptydir").mkdir()
    assert fs.read_csv("emptydir", concat=False) == []
    assert fs.read_json("emptydir", as_dataframe=False) == []
    assert list(fs.read_csv("emptydir", batch_size=1)) == []
    with pytest.raises(FileNotFoundError):
        fs.read_csv("missing.csv", concat=False)
    with pytest.raises(FileNotFoundError):
        fs.read_json("missing.json", as_dataframe=False)


def test_read_files_json_jsonlines_discovers_only_jsonl(tmp_path, monkeypatch):
    """read_files(format='json', jsonlines=True) selects .jsonl discovery only."""
    import polars as pl

    fs, root, _ = confined_fs(tmp_path, monkeypatch)
    (root / "logs").mkdir()
    (root / "logs" / "a.jsonl").write_bytes(b'{"x":1}\n')

    result = fs.read_files("logs", format="json", jsonlines=True)
    assert isinstance(result, pl.DataFrame)
    assert result.to_dict(as_series=False) == {"x": [1]}
    assert fs.read_files("logs", format="jsonl").to_dict(as_series=False) == {
        "x": [1]
    }


def test_jsonl_parts_accept_all_record_inputs_and_preserve_prior_parts(
    tmp_path, monkeypatch
):
    """Folder JSONL parts accept dict/frame rows; prior parts survive (spec 4-5)."""
    import polars as pl

    fs, root, cwd = confined_fs(tmp_path, monkeypatch)
    (root / "parts").mkdir()

    fs.write_files({"x": [1]}, "parts", format="jsonl", mode="append")
    fs.write_files(pl.DataFrame({"x": [2]}), "parts", format="jsonl", mode="append")
    parts_after_two = sorted(fs.glob("parts/*.jsonl"))
    first_bytes = fs.open(parts_after_two[0]).read()

    fs.write_files({"x": [3]}, "parts", format="csv", mode="append")
    assert len(fs.glob("parts/*.csv")) == 1
    assert sorted(fs.glob("parts/*.jsonl")) == parts_after_two
    assert fs.open(parts_after_two[0]).read() == first_bytes
    assert not list(cwd.glob("*.jsonl"))

    for part in parts_after_two:
        lines = fs.open(part).read().splitlines()
        assert len(lines) == 1
        assert isinstance(json.loads(lines[0])["x"], int)


def test_jsonl_explicit_full_path_collision_fails_without_overwrite(
    tmp_path, monkeypatch
):
    """A caller-supplied colliding .jsonl name fails before overwriting."""
    fs, root, _ = confined_fs(tmp_path, monkeypatch)
    (root / "parts").mkdir()

    fs.write_files({"x": [1]}, "parts/fixed.jsonl", format="jsonl", mode="append")
    before = fs.open("parts/fixed.jsonl").read()

    with pytest.raises(FileExistsError):
        fs.write_files({"x": [2]}, "parts/fixed.jsonl", format="jsonl", mode="append")
    assert fs.open("parts/fixed.jsonl").read() == before
    assert sorted(fs.glob("parts/*.jsonl")) == ["parts/fixed.jsonl"]


def test_explicit_file_globs_select_only_matching_files(tmp_path, monkeypatch):
    """Extensionless explicit globs keep the caller's filename constraint."""
    fs, root, _ = confined_fs(tmp_path, monkeypatch)
    (root / "logs").mkdir()
    (root / "logs" / "part-a.csv").write_text("x\n1\n")
    (root / "logs" / "part-b.csv").write_text("x\n2\n")
    (root / "logs" / "other.csv").write_text("x\n3\n")

    assert fs.read_csv("logs/part*")["x"].to_list() == [1, 2]
    assert fs.read_csv("logs/part-?")["x"].to_list() == [1, 2]


def test_jsonl_file_glob_selects_only_matching_parts(tmp_path, monkeypatch):
    """A JSONL file glob reads only its matches, not a subdirectory pattern."""
    fs, root, _ = confined_fs(tmp_path, monkeypatch)
    (root / "logs").mkdir()
    (root / "logs" / "part-1.jsonl").write_bytes(b'{"x":1}\n')
    (root / "logs" / "other.jsonl").write_bytes(b'{"y":2}\n')

    assert fs.read_json("logs/part*", jsonlines=True).to_dict(as_series=False) == {
        "x": [1]
    }
    assert fs.read_files("logs/part*", format="jsonl").to_dict(as_series=False) == {
        "x": [1]
    }


def test_raw_jsonl_reads_stay_grouped_by_file(tmp_path, monkeypatch):
    """Raw multi-file JSONL reads keep one grouped list per file."""
    fs, root, _ = confined_fs(tmp_path, monkeypatch)
    (root / "logs").mkdir()
    (root / "logs" / "a.jsonl").write_bytes(b'{"x":1}\n{"x":2}\n')
    (root / "logs" / "b.jsonl").write_bytes(b'{"x":3}\n')

    grouped = fs.read_json("logs", jsonlines=True, as_dataframe=False)
    assert grouped == [[{"x": 1}, {"x": 2}], [{"x": 3}]]


def test_csv_part_basename_collision_preserves_prior_bytes(tmp_path, monkeypatch):
    """A colliding caller-supplied CSV part name fails without replacing bytes."""
    fs, root, _ = confined_fs(tmp_path, monkeypatch)
    (root / "parts").mkdir()

    fs.write_files({"x": [1]}, "parts", basename="fixed", format="csv", mode="append")
    before = (root / "parts" / "fixed-0.csv").read_bytes()

    with pytest.raises(FileExistsError):
        fs.write_files(
            {"x": [2]}, "parts", basename="fixed", format="csv", mode="append"
        )
    assert (root / "parts" / "fixed-0.csv").read_bytes() == before
