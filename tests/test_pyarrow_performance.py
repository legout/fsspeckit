"""Performance-monitor behavior (not wall-clock benchmarks)."""

from fsspeckit.datasets.pyarrow.dataset import PerformanceMonitor


def test_performance_monitor_records_operations_and_metrics():
    monitor = PerformanceMonitor()
    monitor.start_op("read")
    monitor.end_op()
    monitor.track_memory()

    metrics = monitor.get_metrics(
        total_rows_before=1000, total_rows_after=900, total_bytes=1024 * 1024
    )

    assert metrics["total_process_time_sec"] >= 0
    assert metrics["memory_peak_mb"] >= 0
    assert "throughput_mb_sec" in metrics
    assert "rows_per_sec" in metrics
    assert metrics["operation_breakdown"]["read"] >= 0
