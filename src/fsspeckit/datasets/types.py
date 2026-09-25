"""Type conversion and data transformation utilities."""

from collections.abc import Generator as GeneratorABC
from typing import Any


def dict_to_dataframe(data: Any, unique: bool | list[str] | str = False) -> Any:
    """Convert a dictionary or list of dictionaries to a Polars DataFrame.

    Handles various input formats:
    - Single dict with list values → DataFrame rows
    - Single dict with scalar values → Single row DataFrame
    - List of dicts with scalar values → Multi-row DataFrame
    - List of dicts with list values → DataFrame with list columns

    Args:
        data: Dictionary or list of dictionaries to convert.
        unique: If True, remove duplicate rows. Can also specify columns.

    Returns:
        Polars DataFrame containing the converted data.

    Examples:
        >>> # Single dict with list values
        >>> data = {'a': [1, 2, 3], 'b': [4, 5, 6]}
        >>> dict_to_dataframe(data)
        shape: (3, 2)
        ┌─────┬─────┐
        │ a   ┆ b   │
        │ --- ┆ --- │
        │ i64 ┆ i64 │
        ╞═════╪═════╡
        │ 1   ┆ 4   │
        │ 2   ┆ 5   │
        │ 3   ┆ 6   │
        └─────┴─────┘

        >>> # Single dict with scalar values
        >>> data = {'a': 1, 'b': 2}
        >>> dict_to_dataframe(data)
        shape: (1, 2)
        ┌─────┬─────┐
        │ a   ┆ b   │
        │ --- ┆ --- │
        │ i64 ┆ i64 │
        ╞═════╪═════╡
        │ 1   ┆ 2   │
        └─────┴─────┘

        >>> # List of dicts with scalar values
        >>> data = [{'a': 1, 'b': 2}, {'a': 3, 'b': 4}]
        >>> dict_to_dataframe(data)
        shape: (2, 2)
        ┌─────┬─────┐
        │ a   ┆ b   │
        │ --- ┆ --- │
        │ i64 ┆ i64 │
        ╞═════╪═════╡
        │ 1   ┆ 2   │
        │ 3   ┆ 4   │
        └─────┴─────┘
    """
    from fsspeckit.common.optional import _import_polars

    pl = _import_polars()

    if isinstance(data, list):
        # If it's a single-element list, just use the first element
        if len(data) == 1:
            data = data[0]
        # If it's a list of dicts
        else:
            first_item = data[0]
            # Check if the dict values are lists/tuples
            if any(isinstance(v, (list, tuple)) for v in first_item.values()):
                # Each dict becomes a row with list/tuple values
                data = pl.DataFrame(data)
            else:
                # If values are scalars, convert list of dicts to DataFrame
                data = pl.DataFrame(data)

            if unique:
                data = data.unique(
                    subset=None if not isinstance(unique, (str, list)) else unique,
                    maintain_order=True,
                )
            return data

    # If it's a single dict
    if isinstance(data, dict):
        # Check if values are lists/tuples
        if any(isinstance(v, (list, tuple)) for v in data.values()):
            # Get the length of any list value (assuming all lists have same length)
            length = len(next(v for v in data.values() if isinstance(v, (list, tuple))))
            # Convert to DataFrame where each list element becomes a row
            data = pl.DataFrame(
                {
                    k: v if isinstance(v, (list, tuple)) else [v] * length
                    for k, v in data.items()
                }
            )
        else:
            # If values are scalars, wrap them in a list to create a single row
            data = pl.DataFrame({k: [v] for k, v in data.items()})

        if unique:
            data = data.unique(
                subset=None if not isinstance(unique, (str, list)) else unique,
                maintain_order=True,
            )
        return data

    raise ValueError("Input must be a dictionary or list of dictionaries")


# Combined utility that works with multiple data types


def to_pyarrow_table(
    data: Any,
    concat: bool = False,
    unique: bool | list[str] | str = False,
) -> Any:
    """Convert various data formats to PyArrow Table.

    Handles conversion from Polars DataFrames, Pandas DataFrames,
    dictionaries, and lists of these types to PyArrow Tables.

    Args:
        data: Input data to convert.
        concat: Whether to concatenate multiple inputs into single table.
        unique: Whether to remove duplicates. Can specify columns.

    Returns:
        PyArrow Table containing the converted data.

    Example:
        ```python
        df = pl.DataFrame({"a": [1, 2], "b": [3, 4]})
        table = to_pyarrow_table(df)
        print(table.schema)
        # a: int64
        # b: int64
        ```
    """
    from fsspeckit.common.optional import (
        _import_pandas,
        _import_polars,
        _import_pyarrow,
    )
    from fsspeckit.datasets.schema import convert_large_types_to_normal

    pl = _import_polars()
    pd = _import_pandas()
    pa = _import_pyarrow()

    def _cast(table: Any) -> Any:
        return table.cast(convert_large_types_to_normal(table.schema))

    def _unique(table: Any) -> Any:
        if not unique:
            return table
        return (
            pl.from_arrow(table)
            .unique(
                subset=None if not isinstance(unique, (str, list)) else unique,
                maintain_order=True,
            )
            .to_arrow()
        )

    if isinstance(data, pa.RecordBatchReader):
        data = data.read_all()
    elif isinstance(data, GeneratorABC):
        data = list(data)

    if isinstance(data, dict):
        data = dict_to_dataframe(data, unique=unique)
    elif isinstance(data, list):
        if not data:
            raise ValueError("Input data cannot be empty")
        if all(isinstance(item, dict) for item in data):
            data = dict_to_dataframe(data, unique=unique)

    if not isinstance(data, list):
        data = [data]
    if not data:
        raise ValueError("Input data cannot be empty")

    if all(isinstance(item, pl.LazyFrame) for item in data):
        data = [item.collect() for item in data]

    first = data[0]
    if isinstance(first, pa.Table):
        if not all(isinstance(item, pa.Table) for item in data):
            raise ValueError("Input data must contain only PyArrow tables")
        tables = [_cast(item) for item in data]
        if not concat:
            return tables
        table = (
            pa.concat_tables(tables, promote_options="permissive")
            if len(tables) > 1
            else tables[0]
        )
        return _unique(table)

    if isinstance(first, pl.DataFrame):
        if not all(isinstance(item, pl.DataFrame) for item in data):
            raise ValueError("Input data must contain only Polars dataframes")
        frames = data
        if concat:
            frame = pl.concat(frames, how="diagonal_relaxed")
            if unique:
                frame = frame.unique(
                    subset=None if not isinstance(unique, (str, list)) else unique,
                    maintain_order=True,
                )
            return _cast(frame.to_arrow())
        return [_cast(item.to_arrow()) for item in frames]

    if isinstance(first, pd.DataFrame):
        if not all(isinstance(item, pd.DataFrame) for item in data):
            raise ValueError("Input data must contain only Pandas dataframes")
        tables = [pa.Table.from_pandas(item, preserve_index=False) for item in data]
        if concat:
            return _cast(_unique(pa.concat_tables(tables, promote_options="permissive")))
        return [_cast(item) for item in tables]

    if isinstance(first, pa.RecordBatch):
        if not all(isinstance(item, pa.RecordBatch) for item in data):
            raise ValueError("Input data must contain only PyArrow record batches")
        if concat:
            return _cast(_unique(pa.Table.from_batches(data)))
        return [_cast(pa.Table.from_batches([item])) for item in data]

    raise ValueError(f"Unsupported input type: {type(first).__name__}")
