"""PyArrow dataset I/O and maintenance operations.

This module contains the PyarrowDatasetIO class for reading, writing, and
maintaining parquet datasets using PyArrow's high-performance engine.
"""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING, Any, Callable, Literal

if TYPE_CHECKING:
    import pyarrow as pa
    from fsspec import AbstractFileSystem

    from fsspeckit.core.incremental import MergeResult
    from fsspeckit.datasets.pyarrow.adaptive_tracker import AdaptiveKeyTracker
    from fsspeckit.datasets.write_result import WriteDatasetResult

from fsspec import filesystem as fsspec_filesystem

from fsspeckit.common.logging import get_logger
from fsspeckit.common.optional import _import_pyarrow
from fsspeckit.core.filesystem.paths import normalize_path as core_normalize_path
from fsspeckit.core.merge import (
    MergeTargetMetadata,
    plan_merge_operation,
    resolve_merge_plan_early_exit,
)
from fsspeckit.datasets.base import BaseDatasetHandler

logger = get_logger(__name__)
_sql_filter_translator: Callable[[str, Any], Any] | None = None


def _register_sql_filter_translator(
    translator: Callable[[str, Any], Any],
) -> None:
    """Configure SQL string filtering from the package composition root."""
    global _sql_filter_translator
    _sql_filter_translator = translator


def _dnf_tuples_to_expression(filters: list | tuple) -> Any:
    """Convert DNF filter tuples to a ``pyarrow.compute.Expression``.

    Accepts the fsspec/PyArrow DNF forms:

    * a list of ``(column, op, value)`` tuples, AND-ed together, and
    * a list of such lists, OR-ed together (disjunction of conjunctions).

    Supported operators: ``==``/``=``, ``!=``/``<>``, ``<``, ``<=``, ``>``,
    ``>=``, and ``in``. Returns a symbolic expression; no schema is required.
    """
    import pyarrow.compute as pc  # noqa: PLC0415

    _OPS: dict[str, str] = {
        "==": "__eq__",
        "=": "__eq__",
        "!=": "__ne__",
        "<>": "__ne__",
        "<": "__lt__",
        "<=": "__le__",
        ">": "__gt__",
        ">=": "__ge__",
    }

    def clause_to_expr(clause: tuple) -> Any:
        col, op, val = clause
        field = pc.field(col)
        if op == "in":
            return field.isin(list(val))
        method = _OPS.get(op)
        if method is None:
            raise ValueError(f"Unsupported filter operator: {op!r}")
        return getattr(field, method)(val)

    def conjunction(conj: list[tuple]) -> Any:
        exprs = [clause_to_expr(c) for c in conj]
        out = exprs[0]
        for expr in exprs[1:]:
            out = out & expr
        return out

    # A list-of-lists is a disjunction (OR of ANDs); a list-of-tuples is one conjunction.
    if filters and isinstance(filters[0], list):
        disjuncts = [conjunction(conj) for conj in filters]
        out = disjuncts[0]
        for expr in disjuncts[1:]:
            out = out | expr
        return out
    return conjunction(list(filters))


def _best_effort_dirs_filesystem(fs: AbstractFileSystem) -> AbstractFileSystem:
    """Return a write-safe view of ``fs`` with best-effort directory creation.

    On object stores (S3, GCS, Azure, ...) "directories" are virtual: writing
    into an existing bucket never requires creating the bucket. Accounts with
    object-only credentials can neither create buckets nor always answer
    ``HeadBucket``, so the unconditional ``mkdir``/``mkdirs`` calls issued by
    PyArrow's ``dataset.write_dataset`` (see
    ``pyarrow.fs.FSSpecHandler.create_dir``) -- and our own pre-write
    ``mkdirs`` -- fail with ``PermissionError``/``OSError``.

    The returned object is an instance of the *same class* as ``fs`` (so it
    still satisfies ``isinstance(fs, fsspec.AbstractFileSystem)`` checks such
    as PyArrow's) and shares ``fs``'s underlying connection, but its
    ``mkdir``/``mkdirs``/``makedirs`` swallow ``(OSError, PermissionError)``.
    The original ``fs`` is never mutated, so this is safe across concurrent
    writers that share a filesystem.

    If the view cannot be constructed, the original ``fs`` is returned.
    """
    cls = type(fs)
    try:
        view = cls.__new__(cls)
        view.__dict__.update(fs.__dict__)
    except (TypeError, AttributeError):
        # ``__new__`` may reject exotic metaclasses (TypeError) and slot-only
        # classes have no ``__dict__`` (AttributeError); fall back to the
        # original filesystem so writes still work, just without best-effort dirs.
        logger.warning("best_effort_dirs_view_unavailable", fs_type=cls.__name__)
        return fs

    def _swallow(fn: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            try:
                return fn(*args, **kwargs)
            except (OSError, PermissionError):
                logger.debug(
                    "best_effort_dirs_ignored",
                    op=getattr(fn, "__name__", "mkdir"),
                )
                return None

        return wrapper

    for _name in ("mkdir", "mkdirs", "makedirs"):
        if hasattr(view, _name):
            setattr(view, _name, _swallow(getattr(view, _name)))
    return view


class PyarrowDatasetIO(BaseDatasetHandler):
    """PyArrow-based dataset I/O operations.

    This class provides methods for reading and writing parquet files and datasets
    using PyArrow's high-performance parquet engine.

    The class inherits from BaseDatasetHandler to leverage shared implementations
    while providing PyArrow-specific optimizations.

    Args:
        filesystem: Optional fsspec filesystem instance. If None, uses local filesystem.

    Example:
        ```python
        from fsspeckit.datasets.pyarrow import PyarrowDatasetIO

        io = PyarrowDatasetIO()

        # Read parquet
        table = io.read_parquet("/path/to/data.parquet")

        # Write dataset
        io.write_dataset(table, "/path/to/dataset/", mode="append")

        # Merge into dataset
        io.merge(table, "/path/to/dataset/", strategy="upsert", key_columns=["id"])
        ```
    """

    def __init__(
        self,
        filesystem: AbstractFileSystem | None = None,
    ) -> None:
        """Initialize PyArrow dataset I/O.

        Args:
            filesystem: Optional fsspec filesystem. If None, uses local filesystem.
        """
        from fsspeckit.common import optional as optional_module

        if not optional_module._PYARROW_AVAILABLE:
            raise ImportError(
                "pyarrow is required for PyarrowDatasetIO. "
                "Install with: pip install fsspeckit[datasets]"
            )

        if filesystem is None:
            filesystem = fsspec_filesystem("file")

        assert filesystem is not None
        self._filesystem: AbstractFileSystem = filesystem

    @property
    def filesystem(self) -> AbstractFileSystem:
        """Return the filesystem instance."""
        return self._filesystem

    def _normalize_path(self, path: str, operation: str = "other") -> str:
        """Normalize path based on filesystem type and validate it.

        Core handles generic path normalization and security validation; the
        datasets layer then applies dataset-specific checks (path existence,
        parent-directory creation, protocol allow-list) via
        ``validate_dataset_path``. This split keeps core independent of
        dataset semantics (issue #47) while preserving the historical
        filesystem-aware behavior.
        """
        normalized = str(
            core_normalize_path(
                path,
                filesystem=self._filesystem,
                validate=True,
                operation=operation,
            )
        )
        # Dataset-specific validation lives at the datasets boundary.
        from fsspeckit.datasets.path_utils import validate_dataset_path

        validate_dataset_path(normalized, self._filesystem, operation)
        return normalized

    def _clear_dataset_parquet_only(self, path: str) -> None:
        self._clear_parquet_files(path)

    def _normalize_filters(
        self,
        filters: Any,
        path: str,
    ) -> Any:
        """Normalize filters parameter to PyArrow-compatible format.

        Converts SQL-like string filters to PyArrow compute expressions
        for API alignment with the DuckDB backend. DNF filter tuples
        (fsspec/PyArrow list form) are converted to a compute expression;
        native ``pyarrow.compute.Expression`` values pass through unchanged.

        Args:
            filters: Filter specification (SQL string, PyArrow expression, or DNF tuples)
            path: Path to dataset/file (used for schema resolution)

        Returns:
            Normalized filter suitable for PyArrow API

        Raises:
            ValueError: If SQL string parsing fails
            RuntimeError: If SQL string filtering is not configured
        """
        if filters is None:
            return None
        # DNF filter tuples (fsspec/PyArrow list form) become a compute
        # expression; native pa.compute.Expression passes through unchanged.
        if isinstance(filters, (list, tuple)):
            return _dnf_tuples_to_expression(filters)
        if not isinstance(filters, str):
            return filters

        import pyarrow.parquet as pq
        import pyarrow.dataset as ds

        if self._filesystem.isfile(path):
            schema = pq.read_schema(path, filesystem=self._filesystem)
        else:
            dataset = ds.dataset(
                path,
                filesystem=self._filesystem,
                format="parquet",
            )
            schema = dataset.schema

        if _sql_filter_translator is None:
            raise RuntimeError(
                "SQL string filter translation has not been configured by fsspeckit"
            )

        return _sql_filter_translator(filters, schema)

    def read_parquet(
        self,
        path: str,
        columns: list[str] | None = None,
        filters: Any | None = None,
        use_threads: bool = True,
    ) -> pa.Table:
        """Read parquet file(s) using PyArrow.

        Args:
            path: Path to parquet file or directory
            columns: Optional list of columns to read
            filters: Optional row filter expression. Accepts PyArrow compute expressions,
                DNF tuples, or SQL-like strings (converted to PyArrow expressions).
                Note: DuckDB backend only accepts SQL WHERE clause strings.. Accepts PyArrow compute expressions,
                DNF tuples, or SQL-like strings (converted to PyArrow expressions).
                Note: DuckDB backend only accepts SQL WHERE clause strings.
            use_threads: Whether to use parallel reading (default: True)

        Returns:
            PyArrow table containing the data

        Example:
            ```python
            io = PyarrowDatasetIO()
            table = io.read_parquet("/path/to/file.parquet")

            # With column selection
            table = io.read_parquet(
                "/path/to/data/",
                columns=["id", "name", "value"]
            )
            ```
        """
        _import_pyarrow()
        import pyarrow.dataset as ds
        import pyarrow.parquet as pq

        path = self._normalize_path(path, operation="read")
        filters = self._normalize_filters(filters, path)

        # Check if path is a single file or directory
        if self._filesystem.isfile(path):
            return pq.read_table(
                path,
                filesystem=self._filesystem,
                columns=columns,
                filters=filters,
                use_threads=use_threads,
            )
        else:
            # Dataset directory
            dataset = ds.dataset(
                path,
                filesystem=self._filesystem,
                format="parquet",
            )
            return dataset.to_table(
                columns=columns,
                filter=filters,
            )

    def write_parquet(
        self,
        data: pa.Table | list[pa.Table],
        path: str,
        compression: str | None = "snappy",
        row_group_size: int | None = None,
        use_threads: bool = False,
    ) -> None:
        """Write parquet file using PyArrow.

        Args:
            data: PyArrow table or list of tables to write
            path: Output file path
            compression: Compression codec to use (default: snappy)
            row_group_size: Rows per row group
            use_threads: Whether to use parallel writing (ignored by PyArrow)

        Example:
            ```python
            import pyarrow as pa

            table = pa.table({'a': [1, 2, 3], 'b': ['x', 'y', 'z']})
            io = PyarrowDatasetIO()
            io.write_parquet(table, "/tmp/data.parquet")
            ```
        """
        import pyarrow.parquet as pq

        from fsspeckit.common.security import validate_compression_codec

        path = self._normalize_path(path, operation="write")
        if compression is not None:
            validate_compression_codec(compression)
        _ = use_threads

        data = self._combine_tables(data)

        pq.write_table(
            data,
            path,
            filesystem=self._filesystem,
            compression=compression or "NONE",
            row_group_size=row_group_size,
        )

    def write_dataset(
        self,
        data: pa.Table | list[pa.Table],
        path: str,
        *,
        mode: Literal["append", "overwrite"] = "append",
        basename_template: str | None = None,
        schema: pa.Schema | None = None,
        partition_by: str | list[str] | None = None,
        partitioning_flavor: Literal["hive", "directory"] | None = None,
        compression: str | None = "snappy",
        max_rows_per_file: int | None = 5_000_000,
        row_group_size: int | None = 500_000,
    ) -> WriteDatasetResult:
        """Write a parquet dataset and return per-file metadata.

        Args:
            data: PyArrow table or list of tables to write
            path: Target dataset path
            mode: Write mode - "append" or "overwrite"
            basename_template: Template for output filenames
            schema: Optional schema to enforce on the data
            partition_by: Column(s) to partition by
            partitioning_flavor: Partitioning style - "hive" for Hive-style (col=val)
                or "directory" for simple directory partitioning. Default is hive
                when partition_by is provided.
            compression: Compression codec (default: snappy)
            max_rows_per_file: Maximum rows per output file
            row_group_size: Rows per row group in parquet files

        Returns:
            WriteDatasetResult with file metadata and statistics
        """
        import uuid

        import pyarrow as pa
        import pyarrow.dataset as pds
        import pyarrow.parquet as pq

        from fsspeckit.common.security import validate_compression_codec
        from fsspeckit.datasets.write_result import (
            FileWriteMetadata,
            WriteDatasetResult,
        )

        path = self._normalize_path(path, operation="write")
        if compression is not None:
            validate_compression_codec(compression)

        self._validate_write_mode(mode)
        row_group_size = self._validate_write_parameters(
            max_rows_per_file,
            row_group_size,
        )

        table = self._combine_tables(data)

        if schema is not None:
            from fsspeckit.datasets.schema import cast_schema

            table = cast_schema(table, schema)

        # Ensure dataset directory exists. Use a best-effort-dirs view so
        # accounts without bucket-creation rights (object-only credentials on
        # object stores) do not fail here; the same view is passed to PyArrow
        # below, since FSSpecHandler.create_dir also calls mkdir.
        write_fs = _best_effort_dirs_filesystem(self._filesystem)
        write_fs.mkdirs(path, exist_ok=True)

        if mode == "overwrite":
            self._clear_dataset_parquet_only(path)

        if mode == "append" and (
            basename_template is None or basename_template == "part-{i}.parquet"
        ):
            unique_id = uuid.uuid4().hex[:16]
            basename_template = f"part-{unique_id}-{{i}}.parquet"

        if basename_template is None:
            basename_template = "part-{i}.parquet"

        written: list[pds.WrittenFile] = []
        file_options = pds.ParquetFileFormat().make_write_options(
            compression=compression
        )

        write_options: dict[str, Any] = {
            "basename_template": basename_template,
            "max_rows_per_file": max_rows_per_file,
            "max_rows_per_group": row_group_size,
            "existing_data_behavior": "overwrite_or_ignore",
        }
        if partition_by is not None:
            # Handle partitioning flavor
            effective_flavor = partitioning_flavor or "hive"
            if effective_flavor == "hive":
                # Create Hive partitioning with proper schema
                partition_cols = (
                    [partition_by] if isinstance(partition_by, str) else partition_by
                )
                partition_schema = pa.schema(
                    [
                        (col, table.schema.field(col).type)
                        for col in partition_cols
                        if col in table.schema.names
                    ]
                )
                write_options["partitioning"] = pds.partitioning(
                    partition_schema, flavor="hive"
                )
            else:
                # Simple directory partitioning
                write_options["partitioning"] = partition_by

        pds.write_dataset(
            table,
            base_dir=path,
            filesystem=write_fs,
            format="parquet",
            file_options=file_options,
            file_visitor=written.append,
            **write_options,
        )

        files: list[FileWriteMetadata] = []
        for wf in written:
            row_count = 0
            if wf.metadata is not None:
                try:
                    row_count = int(wf.metadata.num_rows)
                except (TypeError, ValueError):
                    row_count = 0
            else:
                try:
                    row_count = int(
                        pq.read_metadata(wf.path, filesystem=self._filesystem).num_rows
                    )
                except (OSError, RuntimeError, ValueError) as e:
                    logger.warning(
                        "failed_to_read_metadata",
                        path=wf.path,
                        error=str(e),
                        operation="write_dataset",
                    )
                    row_count = 0

            size_bytes = None
            if wf.size is not None:
                try:
                    size_bytes = int(wf.size)
                except (TypeError, ValueError):
                    size_bytes = None
            else:
                try:
                    raw_size = self._filesystem.size(wf.path)
                    size_bytes = int(raw_size) if raw_size is not None else None
                except (OSError, RuntimeError) as e:
                    logger.warning(
                        "failed_to_get_file_size",
                        path=wf.path,
                        error=str(e),
                        operation="write_dataset",
                    )
                    size_bytes = None

            files.append(
                FileWriteMetadata(
                    path=wf.path,
                    row_count=row_count,
                    size_bytes=size_bytes,
                )
            )

        return WriteDatasetResult(
            files=files,
            total_rows=sum(f.row_count for f in files),
            mode=mode,
            backend="pyarrow",
        )

    def merge(
        self,
        data: pa.Table | list[pa.Table],
        path: str,
        strategy: Literal["insert", "update", "upsert"],
        key_columns: list[str] | str,
        *,
        partition_columns: list[str] | str | None = None,
        schema: pa.Schema | None = None,
        compression: str | None = "snappy",
        max_rows_per_file: int | None = 5_000_000,
        row_group_size: int | None = 500_000,
        merge_chunk_size_rows: int = 100_000,
        enable_streaming_merge: bool = True,
        merge_max_memory_mb: int = 1024,
        merge_max_process_memory_mb: int | None = None,
        merge_min_system_available_mb: int = 512,
        merge_progress_callback: Callable[[int, int], None] | None = None,
        use_merge: bool | None = None,
    ) -> MergeResult:
        """Merge data into an existing parquet dataset.

        This method performs an incremental merge (insert, update, or upsert)
        of the provided data into the target dataset. It uses PyArrow's
        high-performance operations and supports both in-memory and
        streaming merge strategies.

        Args:
            data: PyArrow table or list of tables to merge
            path: Target dataset path
            strategy: Merge strategy ('insert', 'update', or 'upsert')
            key_columns: Column(s) used as unique identifiers
            partition_columns: Optional column(s) to partition by
            schema: Optional schema to enforce on the source data
            compression: Compression codec (default: snappy)
            max_rows_per_file: Max rows per file in output (default: 5,000,000)
            row_group_size: Rows per row group (default: 500_000)
            merge_chunk_size_rows: Rows per processing chunk (default: 100_000)
            enable_streaming_merge: Whether to use streaming merge (default: True)
            merge_max_memory_mb: Max PyArrow memory in MB (default: 1024)
            merge_max_process_memory_mb: Optional max process RSS in MB
            merge_min_system_available_mb: Min system available memory in MB (default: 512)
            merge_progress_callback: Optional callback for progress updates
            use_merge: Reserved for backward compatibility (ignored by current implementations)

        Returns:
            MergeResult with detailed statistics
        """
        if strategy not in ("insert", "update", "upsert"):
            raise ValueError("strategy must be one of: insert, update, upsert")

        import pyarrow.parquet as pq
        import pyarrow.dataset as ds

        from fsspeckit.core.incremental import (
            IncrementalFileManager,
            MergeFileMetadata,
            MergeResult,
            confirm_affected_files,
            extract_source_partition_values,
            list_dataset_files,
            parse_hive_partition_path,
            plan_incremental_rewrite,
            validate_partition_column_immutability,
        )
        from fsspeckit.common.security import validate_compression_codec, validate_path
        from fsspeckit.datasets.pyarrow.dataset import (
            PerformanceMonitor,
            _filter_by_key_membership,
            _make_struct_safe,
        )
        from fsspeckit.datasets.pyarrow.adaptive_tracker import (
            AdaptiveKeyTracker,
            _arrow_array_to_canonical_keys,
        )

        monitor = PerformanceMonitor(
            max_pyarrow_mb=merge_max_memory_mb,
            max_process_memory_mb=merge_max_process_memory_mb,
            min_system_available_mb=merge_min_system_available_mb,
        )
        monitor.start_op("initialization")

        if use_merge is not None:
            logger.debug("pyarrow_merge_use_merge_ignored", use_merge=use_merge)

        pa_mod = _import_pyarrow()
        validate_path(path)
        if compression is not None:
            validate_compression_codec(compression)
        row_group_size = self._validate_write_parameters(
            max_rows_per_file,
            row_group_size,
        )

        # Convert data to source_table
        source_table = self._combine_tables(data)

        if schema is not None:
            from fsspeckit.datasets.schema import cast_schema

            source_table = cast_schema(source_table, schema)

        key_cols = self._validate_key_columns(
            key_columns,
            source_table.column_names,
            context="source",
        )
        partition_cols = self._validate_partition_columns(
            partition_columns,
            source_table.column_names,
        )

        target_files = list_dataset_files(path, filesystem=self._filesystem)
        target_metadata = MergeTargetMetadata(
            exists=bool(target_files),
            files=target_files,
            row_count=sum(
                pq.read_metadata(f, filesystem=self._filesystem).num_rows
                for f in target_files
            ),
        )

        monitor.start_op("source_deduplication")
        plan = plan_merge_operation(
            source_table=source_table,
            strategy=strategy,
            key_columns=key_cols,
            target_metadata=target_metadata,
            partition_columns=partition_cols,
        )
        monitor.end_op()

        source_table = plan.source_table
        key_cols = plan.key_columns
        partition_cols = plan.partition_columns
        target_files = plan.target_files
        target_exists = plan.target_exists
        target_count_before = plan.target_count_before

        # Keep source keys as PyArrow Table/Array for vectorized operations.
        source_key_table = source_table.select(key_cols)
        source_key_tracker = AdaptiveKeyTracker()
        from fsspeckit.core.merge import canonical_key

        _num_key_components = len(key_cols)
        if len(key_cols) == 1:
            # For single column, keep as PyArrow array for vectorized operations.
            source_key_array = source_key_table.column(0)
            # Bulk-ingest canonical keys; fast path avoids the per-row loop
            # (issue #73).
            source_key_tracker.add_from_arrow(source_key_array, _num_key_components)
        else:
            # For multi-column keys, use vectorized conversion.
            source_key_array = None
            source_key_tracker.add_from_arrow(
                _make_struct_safe(source_key_table, key_cols),
                _num_key_components,
            )

        early_result = resolve_merge_plan_early_exit(plan)
        if early_result is not None:
            return early_result

        if not target_exists:
            _best_effort_dirs_filesystem(self._filesystem).mkdirs(path, exist_ok=True)
            write_res = self.write_dataset(
                source_table,
                path,
                mode="append",
                partition_by=partition_cols or None,
                partitioning_flavor="hive" if partition_cols else None,
                compression=compression,
                max_rows_per_file=max_rows_per_file,
                row_group_size=row_group_size,
            )

            initial_inserted_files = [m.path for m in write_res.files]
            files_meta = [
                MergeFileMetadata(
                    path=m.path,
                    row_count=m.row_count,
                    operation="inserted",
                    size_bytes=m.size_bytes,
                )
                for m in write_res.files
            ]

            return MergeResult(
                strategy=strategy,
                source_count=source_table.num_rows,
                target_count_before=0,
                target_count_after=write_res.total_rows,
                inserted=write_res.total_rows,
                updated=0,
                deleted=0,
                files=files_meta,
                rewritten_files=[],
                inserted_files=initial_inserted_files,
                preserved_files=[],
            )

        def _select_rows_by_keys(
            table: pa.Table, keys: set[object] | AdaptiveKeyTracker
        ) -> pa.Table:
            if isinstance(keys, AdaptiveKeyTracker):
                if keys.get_metrics()["unique_keys_estimate"] == 0:
                    return table.slice(0, 0)

                # If tracker has exact keys, use them for efficiency.
                if keys._tier == "EXACT" and keys._exact_keys is not None:
                    key_set = keys._exact_keys
                else:
                    # Probabilistic or LRU: must filter manually.
                    mask = []
                    if len(key_cols) == 1:
                        col_values = table.column(key_cols[0]).to_pylist()
                        for val in col_values:
                            mask.append(canonical_key(val, _num_key_components) in keys)
                    else:
                        struct_keys = _make_struct_safe(table, key_cols).to_pylist()
                        for d in struct_keys:
                            mask.append(
                                canonical_key(tuple(d.values()), _num_key_components)
                                in keys
                            )
                    return table.filter(pa_mod.array(mask))
            else:
                if not keys:
                    return table.slice(0, 0)
                key_set = keys

            return self._select_rows_by_keys(table, key_cols, key_set)

        source_partition_values: set[tuple[object, ...]] | None = None
        if partition_cols:
            source_partition_values = extract_source_partition_values(
                source_table, partition_cols
            )

        # Prepare keys for planning (using lists for now as the planning utilities expect sequences)
        # TODO: Update planning utilities to support trackers or PyArrow tables directly
        if len(key_cols) == 1:
            source_keys_seq = source_key_table.column(0).to_pylist()
        else:
            source_keys_seq = [
                tuple(d.values())
                for d in _make_struct_safe(source_key_table, key_cols).to_pylist()
            ]

        rewrite_plan = plan_incremental_rewrite(
            dataset_path=path,
            source_keys=source_keys_seq,
            key_columns=key_cols,
            filesystem=self._filesystem,
            partition_columns=partition_cols or None,
            source_partition_values=source_partition_values,
        )

        affected_files = confirm_affected_files(
            candidate_files=rewrite_plan.affected_files,
            key_columns=key_cols,
            source_keys=source_keys_seq,
            filesystem=self._filesystem,
        )

        matched_keys = AdaptiveKeyTracker()
        matched_keys_by_file: dict[str, AdaptiveKeyTracker] = {}
        for file_path in affected_files:
            try:
                key_table = pq.read_table(
                    file_path, columns=key_cols, filesystem=self._filesystem
                )

                # Use vectorized matching helper
                matched_rows = _filter_by_key_membership(
                    key_table, key_cols, source_key_table, keep_matches=True
                )
                if matched_rows.num_rows > 0:
                    file_matched = AdaptiveKeyTracker()
                    if len(key_cols) == 1:
                        # Bulk-ingest matched keys for this file (issue #73).
                        matched_arr = matched_rows.column(0)
                        file_matched.add_from_arrow(matched_arr, _num_key_components)
                        matched_keys.add_from_arrow(matched_arr, _num_key_components)
                    else:
                        # Use struct array for vectorized multi-key extraction
                        matched_struct = _make_struct_safe(matched_rows, key_cols)
                        file_matched.add_from_arrow(matched_struct, _num_key_components)
                        matched_keys.add_from_arrow(matched_struct, _num_key_components)
                    matched_keys_by_file[file_path] = file_matched
            except (OSError, RuntimeError, ValueError) as e:
                logger.error(
                    "failed_to_check_file_for_matching_keys",
                    path=file_path,
                    error=str(e),
                    operation="merge",
                    exc_info=True,
                )
                # Conservative: if we can't confirm, treat all source keys as matched
                matched_keys_by_file[file_path] = source_key_tracker
                if len(key_cols) == 1:
                    assert source_key_array is not None
                    matched_keys.add_from_arrow(source_key_array, _num_key_components)
                else:
                    matched_keys.add_from_arrow(
                        _make_struct_safe(source_key_table, key_cols),
                        _num_key_components,
                    )

        # Calculate inserted keys using trackers
        inserted_key_tracker = AdaptiveKeyTracker()
        if len(key_cols) == 1:
            assert source_key_array is not None
            source_keys = _arrow_array_to_canonical_keys(
                source_key_array, _num_key_components
            )
        else:
            source_keys = _arrow_array_to_canonical_keys(
                _make_struct_safe(source_key_table, key_cols), _num_key_components
            )

        # Filter out matched keys. When matched_keys is in the EXACT tier we
        # snapshot its underlying set to avoid per-row lock acquisition in the
        # membership check (issue #73); otherwise fall back to the tracker's
        # __contains__ (which acquires the lock per check).
        if matched_keys._tier == "EXACT" and matched_keys._exact_keys is not None:
            matched_container: Any = matched_keys._exact_keys
        else:
            matched_container = matched_keys

        inserted = [ck for ck in source_keys if ck not in matched_container]
        if inserted:
            inserted_key_tracker.add_canonical_keys(inserted)

        if strategy == "insert":
            preserved_files = list(target_files)
            if inserted_key_tracker.get_metrics()["unique_keys_estimate"] == 0:
                return MergeResult(
                    strategy="insert",
                    source_count=source_table.num_rows,
                    target_count_before=target_count_before,
                    target_count_after=target_count_before,
                    inserted=0,
                    updated=0,
                    deleted=0,
                    files=[
                        MergeFileMetadata(path=f, row_count=0, operation="preserved")
                        for f in preserved_files
                    ],
                    rewritten_files=[],
                    inserted_files=[],
                    preserved_files=preserved_files,
                )
            insert_table = _select_rows_by_keys(source_table, inserted_key_tracker)
            write_res = self.write_dataset(
                insert_table,
                path,
                mode="append",
                partition_by=partition_cols or None,
                partitioning_flavor="hive" if partition_cols else None,
                compression=compression,
                max_rows_per_file=max_rows_per_file,
                row_group_size=row_group_size,
            )
            insert_only_files = [m.path for m in write_res.files]
            insert_only_meta = [
                MergeFileMetadata(
                    path=m.path,
                    row_count=m.row_count,
                    operation="inserted",
                    size_bytes=m.size_bytes,
                )
                for m in write_res.files
            ]
            files_meta = [
                MergeFileMetadata(path=f, row_count=0, operation="preserved")
                for f in preserved_files
            ] + insert_only_meta
            return MergeResult(
                strategy="insert",
                source_count=source_table.num_rows,
                target_count_before=target_count_before,
                target_count_after=target_count_before + insert_table.num_rows,
                inserted=insert_table.num_rows,
                updated=0,
                deleted=0,
                files=files_meta,
                rewritten_files=[],
                inserted_files=insert_only_files,
                preserved_files=preserved_files,
            )

        file_manager = IncrementalFileManager()
        import uuid

        staging_dir = file_manager.create_staging_directory(
            path, filesystem=self._filesystem
        )
        rewritten_files: list[str] = []
        rewritten_meta: list[MergeFileMetadata] = []
        preserved_files = [f for f in target_files if f not in affected_files]

        try:
            for file_path in affected_files:
                monitor.start_op("file_processing")
                file_key_tracker = matched_keys_by_file.get(file_path)
                if not file_key_tracker:
                    preserved_files.append(file_path)
                    monitor.end_op()
                    continue

                # Load only source rows relevant to this file
                source_for_file = _select_rows_by_keys(source_table, file_key_tracker)

                if partition_cols:
                    file_schema = pq.read_schema(file_path, filesystem=self._filesystem)
                    available_columns = set(file_schema.names)
                    validation_columns = list(
                        dict.fromkeys(
                            list(key_cols)
                            + [
                                col
                                for col in partition_cols
                                if col in available_columns
                            ]
                        )
                    )
                    target_validation = pq.read_table(
                        file_path,
                        columns=validation_columns,
                        filesystem=self._filesystem,
                    )
                    missing_partition_cols = [
                        col
                        for col in partition_cols
                        if col not in target_validation.column_names
                    ]
                    if missing_partition_cols:
                        partition_values = parse_hive_partition_path(
                            file_path, partition_columns=partition_cols
                        )
                        for col in missing_partition_cols:
                            if col not in partition_values:
                                raise ValueError(
                                    f"Partition column '{col}' must be present in "
                                    "hive partition path for merge validation"
                                )
                            target_validation = target_validation.append_column(
                                col,
                                pa_mod.array(
                                    [partition_values[col]] * target_validation.num_rows
                                ),
                            )
                    validate_partition_column_immutability(
                        source_for_file,
                        target_validation,
                        key_cols,
                        partition_cols,
                    )

                staging_file = f"{staging_dir}/{uuid.uuid4().hex[:16]}.parquet"

                if enable_streaming_merge:
                    # Use streaming merge for this file
                    monitor.start_op("streaming_merge")
                    existing_dataset = ds.dataset(
                        file_path, filesystem=self._filesystem
                    )

                    with pq.ParquetWriter(
                        staging_file,
                        existing_dataset.schema,
                        filesystem=self._filesystem,
                        compression=compression or "snappy",
                    ) as writer:
                        from fsspeckit.datasets.pyarrow.dataset import (
                            merge_upsert_pyarrow,
                            merge_update_pyarrow,
                        )

                        if strategy == "upsert":
                            merge_upsert_pyarrow(
                                existing_dataset,
                                source_for_file,
                                key_cols,
                                chunk_size=merge_chunk_size_rows,
                                max_memory_mb=merge_max_memory_mb,
                                memory_monitor=monitor._memory_monitor,
                                writer=writer,
                            )
                        else:  # strategy == "update"
                            merge_update_pyarrow(
                                existing_dataset,
                                source_for_file,
                                key_cols,
                                chunk_size=merge_chunk_size_rows,
                                max_memory_mb=merge_max_memory_mb,
                                memory_monitor=monitor._memory_monitor,
                                writer=writer,
                            )
                    monitor.end_op()
                    updated_row_count = pq.read_metadata(
                        staging_file, filesystem=self._filesystem
                    ).num_rows
                else:
                    # Classic in-memory merge
                    monitor.start_op("in_memory_merge")
                    target_table = pq.read_table(file_path, filesystem=self._filesystem)

                    from fsspeckit.datasets.pyarrow.dataset import (
                        merge_upsert_pyarrow,
                        merge_update_pyarrow,
                    )

                    if strategy == "upsert":
                        updated_table = merge_upsert_pyarrow(
                            target_table,
                            source_for_file,
                            key_cols,
                            max_memory_mb=merge_max_memory_mb,
                            memory_monitor=monitor._memory_monitor,
                        )
                    else:
                        updated_table = merge_update_pyarrow(
                            target_table,
                            source_for_file,
                            key_cols,
                            max_memory_mb=merge_max_memory_mb,
                            memory_monitor=monitor._memory_monitor,
                        )

                    if updated_table is None:
                        raise RuntimeError("In-memory merge did not return a table")
                    pq.write_table(
                        updated_table,
                        staging_file,
                        filesystem=self._filesystem,
                        compression=compression or "NONE",
                        row_group_size=row_group_size,
                    )
                    updated_row_count = updated_table.num_rows
                    monitor.end_op()

                size_bytes = None
                try:
                    assert self._filesystem is not None
                    raw_size = self._filesystem.size(staging_file)
                    size_bytes = int(raw_size) if raw_size is not None else None
                except Exception:
                    size_bytes = None

                file_manager.atomic_replace_files(
                    [staging_file], [file_path], filesystem=self._filesystem
                )
                rewritten_files.append(file_path)
                rewritten_meta.append(
                    MergeFileMetadata(
                        path=file_path,
                        row_count=updated_row_count,
                        operation="rewritten",
                        size_bytes=size_bytes,
                    )
                )
                monitor.files_processed += 1
                monitor.end_op()
        finally:
            file_manager.cleanup_staging_files(filesystem=self._filesystem)
            monitor.end_op()

        inserted_files: list[str] = []
        inserted_meta: list[MergeFileMetadata] = []
        inserted_rows = 0

        if (
            strategy == "upsert"
            and inserted_key_tracker.get_metrics()["unique_keys_estimate"] > 0
        ):
            insert_table = _select_rows_by_keys(source_table, inserted_key_tracker)
            inserted_rows = insert_table.num_rows
            if target_files:
                from fsspeckit.datasets.schema import cast_schema

                target_schema = pa_mod.unify_schemas(
                    [
                        pq.read_schema(file, filesystem=self._filesystem)
                        for file in target_files
                    ],
                    promote_options="permissive",
                )
                insert_table = cast_schema(insert_table, target_schema)
            write_res = self.write_dataset(
                insert_table,
                path,
                mode="append",
                partition_by=partition_cols or None,
                partitioning_flavor="hive" if partition_cols else None,
                compression=compression,
                max_rows_per_file=max_rows_per_file,
                row_group_size=row_group_size,
            )
            inserted_files = [m.path for m in write_res.files]
            inserted_meta = [
                MergeFileMetadata(
                    path=m.path,
                    row_count=m.row_count,
                    operation="inserted",
                    size_bytes=m.size_bytes,
                )
                for m in write_res.files
            ]

        updated_rows = matched_keys.get_metrics()["unique_keys_estimate"]
        files_meta = (
            rewritten_meta
            + inserted_meta
            + [
                MergeFileMetadata(path=f, row_count=0, operation="preserved")
                for f in preserved_files
            ]
        )

        monitor.track_memory()
        metrics = monitor.get_metrics(
            total_rows_before=target_count_before,
            total_rows_after=target_count_before + inserted_rows,
            total_bytes=sum(
                f.size_bytes for f in files_meta if f.size_bytes is not None
            ),
        )
        # Add tracker metrics
        metrics["key_tracker"] = matched_keys.get_metrics()
        logger.info("Merge operation completed", strategy=strategy, metrics=metrics)

        return MergeResult(
            strategy=strategy,
            source_count=source_table.num_rows,
            target_count_before=target_count_before,
            target_count_after=target_count_before + inserted_rows,
            inserted=inserted_rows,
            updated=updated_rows,
            deleted=0,
            files=files_meta,
            rewritten_files=rewritten_files,
            inserted_files=inserted_files,
            preserved_files=preserved_files,
            metrics=metrics,
        )

    def __enter__(self) -> PyarrowDatasetIO:
        """Enter context manager.

        Provided for API symmetry with DuckDB. PyArrow has no connection
        to close, so this is a no-op context manager.
        """
        return self

    def __exit__(  # pi-lens-ignore: exit-signature-check
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: Any,
    ) -> None:
        """Exit context manager (no-op for PyArrow)."""
        return None
