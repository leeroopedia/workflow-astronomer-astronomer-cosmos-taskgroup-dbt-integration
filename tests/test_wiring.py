"""
Tests for task wiring utility functions.

Validates that wire_sequential and wire_parallel establish the correct
Airflow task dependencies.
"""

from __future__ import annotations

from unittest.mock import MagicMock, call

from src.operators.wiring import wire_sequential, wire_parallel, _get_task_label


class TestWireSequential:
    """Tests for wire_sequential."""

    def test_two_tasks(self) -> None:
        """Two tasks are wired with >>."""
        t1 = MagicMock()
        t1.task_id = "t1"
        t2 = MagicMock()
        t2.task_id = "t2"

        wire_sequential(t1, t2)

        t1.__rshift__.assert_called_once_with(t2)

    def test_three_tasks(self) -> None:
        """Three tasks create two >> links."""
        t1 = MagicMock()
        t1.task_id = "t1"
        t2 = MagicMock()
        t2.task_id = "t2"
        t3 = MagicMock()
        t3.task_id = "t3"

        wire_sequential(t1, t2, t3)

        t1.__rshift__.assert_called_once_with(t2)
        t2.__rshift__.assert_called_once_with(t3)

    def test_single_task_no_error(self) -> None:
        """A single task does not raise an error."""
        t1 = MagicMock()
        wire_sequential(t1)  # Should not raise

    def test_no_tasks_no_error(self) -> None:
        """No tasks does not raise an error."""
        wire_sequential()  # Should not raise


class TestWireParallel:
    """Tests for wire_parallel."""

    def test_parallel_with_downstream(self) -> None:
        """Parallel groups are wired between upstream and downstream."""
        upstream = MagicMock()
        upstream.task_id = "upstream"
        g1 = MagicMock()
        g1.group_id = "g1"
        g2 = MagicMock()
        g2.group_id = "g2"
        downstream = MagicMock()
        downstream.task_id = "downstream"

        wire_parallel(upstream, [g1, g2], downstream)

        upstream.__rshift__.assert_called_once_with([g1, g2])
        g1.__rshift__.assert_called_once_with(downstream)
        g2.__rshift__.assert_called_once_with(downstream)

    def test_parallel_without_downstream(self) -> None:
        """Parallel groups work without a downstream task."""
        upstream = MagicMock()
        upstream.task_id = "upstream"
        g1 = MagicMock()
        g1.group_id = "g1"

        wire_parallel(upstream, [g1])

        upstream.__rshift__.assert_called_once_with([g1])
        g1.__rshift__.assert_not_called()


class TestGetTaskLabel:
    """Tests for _get_task_label."""

    def test_task_group_label(self) -> None:
        mock = MagicMock()
        mock.group_id = "my_group"
        assert _get_task_label(mock) == "my_group"

    def test_operator_label(self) -> None:
        mock = MagicMock(spec=[])
        mock.task_id = "my_task"
        assert _get_task_label(mock) == "my_task"
