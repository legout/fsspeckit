"""Key-selection semantics used by the merge fast path."""

import pyarrow as pa

from fsspeckit.core.merge import select_rows_by_keys_common


def test_key_selection_single_and_composite_keys():
    table = pa.table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]})
    result = select_rows_by_keys_common(table, ["id"], {2, 4})
    assert result.column("id").to_pylist() == [2, 4]

    composite = pa.table(
        {"user_id": [1, 1, 2, 2], "session_id": [100, 101, 100, 101]}
    )
    result = select_rows_by_keys_common(
        composite, ["user_id", "session_id"], {(1, 100), (2, 101)}
    )
    assert result.to_pydict() == {
        "user_id": [1, 2],
        "session_id": [100, 101],
    }


def test_key_selection_empty_duplicates_and_missing_keys():
    table = pa.table({"id": [1, 2, 2, 3, 3, 3]})
    assert select_rows_by_keys_common(table, ["id"], set()).num_rows == 0
    assert select_rows_by_keys_common(table, ["id"], {2, 3}).num_rows == 5
    assert select_rows_by_keys_common(table, ["id"], {999}).num_rows == 0
    assert select_rows_by_keys_common(table.slice(0, 0), ["id"], {1}).num_rows == 0
