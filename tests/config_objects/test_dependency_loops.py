"""Tests for reporting dependency loops in a rules model."""

import io
import unittest
from contextlib import redirect_stderr
from unittest.mock import MagicMock, patch

from focus_validator.config_objects.graph_cycles import (
    find_simple_cycle,
    strongly_connected_components,
)
from focus_validator.config_objects.plan_builder import EdgeCtx, PlanGraph, PlanNode
from focus_validator.exceptions import FocusValidationError, RuleDependencyCycleError
from focus_validator.main import main


def _graph(edges, extra_nodes=()):
    """Build a PlanGraph. Each (parent, child) edge means child depends on parent."""
    graph = PlanGraph()
    for name in {n for edge in edges for n in edge} | set(extra_nodes):
        graph.nodes[name] = PlanNode(rule_id=name, rule=MagicMock())
    for parent, child in edges:
        graph.add_edge(parent, child, EdgeCtx(kind="structural"))
    return graph


class TestGraphCycles(unittest.TestCase):
    def test_components_find_the_loop(self):
        graph = {"A": ["B"], "B": ["C"], "C": ["A"], "D": ["A"]}

        loops = [sorted(c) for c in strongly_connected_components(graph) if len(c) > 1]

        self.assertEqual(loops, [["A", "B", "C"]])

    def test_simple_cycle_is_a_closed_path(self):
        graph = {"A": ["B"], "B": ["C"], "C": ["A"]}

        self.assertEqual(
            find_simple_cycle(graph, ["A", "B", "C"]), ["A", "B", "C", "A"]
        )

    def test_no_cycle(self):
        graph = {"A": ["B"], "B": []}

        self.assertIsNone(find_simple_cycle(graph, ["A", "B"]))


class TestTopoScheduleLoops(unittest.TestCase):
    def test_acyclic_graph_schedules(self):
        order, _ = _graph([("A", "B"), ("B", "C")]).topo_schedule()

        self.assertEqual(order, ["A", "B", "C"])

    def test_loop_raises_with_members_and_path(self):
        # B depends on A, C depends on B, A depends on C. D depends on A.
        graph = _graph([("A", "B"), ("B", "C"), ("C", "A"), ("A", "D")], ["E"])

        with self.assertRaises(RuleDependencyCycleError) as ctx:
            graph.topo_schedule()

        error = ctx.exception
        self.assertEqual(len(error.loops), 1)
        members, path = error.loops[0]
        self.assertEqual(members, ["A", "B", "C"])
        # Each rule depends on the next: A depends on C, C on B, B on A
        self.assertEqual(path, ["A", "C", "B", "A"])
        self.assertEqual(sorted(error.blocked), ["A", "B", "C", "D"])

    def test_message_names_the_loop_and_downstream_rules(self):
        graph = _graph([("A", "B"), ("B", "A"), ("B", "C")])

        with self.assertRaises(RuleDependencyCycleError) as ctx:
            graph.topo_schedule()

        message = str(ctx.exception)
        self.assertIn("has 1 rule dependency loop,", message)
        self.assertIn("not in the data being validated", message)
        self.assertIn("Loop 1: 2 rules.", message)
        self.assertIn("A -> B -> A", message)
        self.assertIn("1 other rule depend on these loops", message)

    def test_separate_loops_are_reported_largest_first(self):
        graph = _graph([("A", "B"), ("B", "A"), ("X", "Y"), ("Y", "Z"), ("Z", "X")])

        with self.assertRaises(RuleDependencyCycleError) as ctx:
            graph.topo_schedule()

        members = [loop[0] for loop in ctx.exception.loops]
        self.assertEqual(members, [["X", "Y", "Z"], ["A", "B"]])
        self.assertIn("has 2 rule dependency loops,", str(ctx.exception))

    def test_error_is_still_a_value_error(self):
        graph = _graph([("A", "B"), ("B", "A")])

        with self.assertRaises(ValueError):
            graph.topo_schedule()
        self.assertTrue(issubclass(RuleDependencyCycleError, FocusValidationError))


class TestMainReportsLoops(unittest.TestCase):
    def _run_main(self, argv, method):
        error = RuleDependencyCycleError([(["A", "B"], ["A", "B", "A"])], ["A", "B"])
        stderr = io.StringIO()
        with patch("focus_validator.main.Validator") as validator_cls:
            getattr(validator_cls.return_value, method).side_effect = error
            with patch("sys.argv", ["prog", "--block-download", *argv]):
                with redirect_stderr(stderr), self.assertRaises(SystemExit) as ctx:
                    main()
        return ctx.exception.code, stderr.getvalue()

    def test_validation_exits_with_the_loop_message(self):
        code, err = self._run_main(["--data-file", "data.csv"], "validate")

        self.assertEqual(code, 1)
        self.assertIn("Error: The FOCUS rules model has 1 rule dependency loop", err)
        self.assertIn("A -> B -> A", err)
        self.assertNotIn("Traceback", err)

    def test_explain_mode_exits_with_the_loop_message(self):
        code, err = self._run_main(["--explain-mode"], "explain")

        self.assertEqual(code, 1)
        self.assertIn("A -> B -> A", err)


if __name__ == "__main__":
    unittest.main()
