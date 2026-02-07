"""Helpers for wiring DbtTaskGroups with other Airflow operators."""

from src.operators.wiring import wire_sequential, wire_parallel

__all__ = ["wire_sequential", "wire_parallel"]
