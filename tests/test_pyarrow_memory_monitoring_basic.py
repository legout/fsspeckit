"""Behavioral checks for the PyArrow memory monitor."""

from unittest.mock import patch

from fsspeckit.datasets.pyarrow.memory import (
    MemoryMonitor,
    MemoryPressureLevel,
    bytes_to_mb,
    max_pressure,
    mb_to_bytes,
)


def test_memory_unit_conversions():
    assert bytes_to_mb(0) == 0.0
    assert bytes_to_mb(1024 * 1024) == 1.0
    assert mb_to_bytes(1) == 1024 * 1024
    assert mb_to_bytes(1024) == 1024 * 1024 * 1024


def test_max_pressure_orders_levels():
    assert max_pressure(MemoryPressureLevel.NORMAL, MemoryPressureLevel.WARNING) == MemoryPressureLevel.WARNING
    assert max_pressure(MemoryPressureLevel.CRITICAL, MemoryPressureLevel.WARNING) == MemoryPressureLevel.CRITICAL
    assert max_pressure(MemoryPressureLevel.EMERGENCY, MemoryPressureLevel.NORMAL) == MemoryPressureLevel.EMERGENCY


def test_monitor_works_without_optional_psutil():
    with patch("fsspeckit.datasets.pyarrow.memory.psutil", None):
        monitor = MemoryMonitor(max_pyarrow_mb=1024)
        assert monitor.check_memory_pressure() in MemoryPressureLevel
