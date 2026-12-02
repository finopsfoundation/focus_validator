"""CLI tests for --conditions (FOCUS 1.5+) and --applicability-criteria (earlier)."""

import io
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from focus_validator.main import main

LEGACY_NAMES = {"TAGGING_SUPPORTED": {"Description": "Tags"}}
CONDITION_NAMES = {"IncludesTags": {"Description": "Tags", "ModelRuleId": "CON-1"}}


def _run(argv, conditions=None):
    """Run main() with a mocked Validator. Returns (exit code, stdout, stderr, mock)."""
    stdout, stderr = io.StringIO(), io.StringIO()
    with patch("focus_validator.main.Validator") as validator_cls:
        validator = validator_cls.return_value
        validator.get_conditions.return_value = conditions or {}
        validator.get_supported_versions.return_value = ([], [])
        code = 0
        with patch("sys.argv", ["prog", "--block-download", *argv]):
            with redirect_stdout(stdout), redirect_stderr(stderr):
                try:
                    main()
                except SystemExit as e:
                    code = e.code
    return code, stdout.getvalue(), stderr.getvalue(), validator_cls


class TestConditionsOptionMatchesVersion(unittest.TestCase):
    def test_conditions_rejected_before_1_5(self):
        code, _, err, validator_cls = _run(
            ["--validate-version", "1.4.0.1", "--conditions", "ALL"]
        )

        self.assertEqual(code, 2)
        self.assertIn("--conditions does not apply to FOCUS 1.4.0.1", err)
        self.assertIn("use --applicability-criteria", err)
        validator_cls.assert_not_called()

    def test_show_conditions_rejected_before_1_5(self):
        code, _, err, _ = _run(["--validate-version", "1.2", "--show-conditions"])

        self.assertEqual(code, 2)
        self.assertIn("use --show-applicability-criteria", err)

    def test_applicability_criteria_rejected_from_1_5(self):
        for version in ("1.5", "1.5-cr", "1.6"):
            code, _, err, validator_cls = _run(
                ["--validate-version", version, "--applicability-criteria", "ALL"]
            )

            self.assertEqual(code, 2)
            self.assertIn(
                f"--applicability-criteria does not apply to FOCUS {version}", err
            )
            self.assertIn("use --conditions", err)
            validator_cls.assert_not_called()

    def test_show_applicability_criteria_rejected_from_1_5(self):
        code, _, err, _ = _run(
            ["--validate-version", "1.5", "--show-applicability-criteria"]
        )

        self.assertEqual(code, 2)
        self.assertIn("use --show-conditions", err)

    def test_unreadable_version_with_conditions_is_an_error(self):
        code, _, err, _ = _run(["--validate-version", "latest", "--conditions", "ALL"])

        self.assertEqual(code, 2)
        self.assertIn("Cannot read FOCUS version 'latest'", err)


class TestConditionsValuePassedToValidator(unittest.TestCase):
    def test_conditions_from_1_5(self):
        _, _, _, validator_cls = _run(
            ["--validate-version", "1.5", "--conditions", "ALL", "--supported-versions"]
        )

        self.assertEqual(validator_cls.call_args.kwargs["conditions"], "ALL")

    def test_applicability_criteria_before_1_5(self):
        _, _, _, validator_cls = _run(
            [
                "--validate-version",
                "1.4",
                "--applicability-criteria",
                "TAGGING_SUPPORTED",
                "--supported-versions",
            ]
        )

        self.assertEqual(
            validator_cls.call_args.kwargs["conditions"], "TAGGING_SUPPORTED"
        )

    def test_no_conditions(self):
        _, _, _, validator_cls = _run(
            ["--validate-version", "1.5", "--supported-versions"]
        )

        self.assertIsNone(validator_cls.call_args.kwargs["conditions"])


class TestConditionNamesMatchVersion(unittest.TestCase):
    def test_legacy_name_rejected_from_1_5(self):
        code, _, err, _ = _run(
            [
                "--validate-version",
                "1.5",
                "--conditions",
                "IncludesTags,TAGGING_SUPPORTED",
            ],
            conditions=CONDITION_NAMES,
        )

        self.assertEqual(code, 2)
        self.assertIn("Unknown conditions for FOCUS 1.5: TAGGING_SUPPORTED", err)
        self.assertIn("--show-conditions", err)

    def test_new_name_rejected_before_1_5(self):
        code, _, err, _ = _run(
            ["--validate-version", "1.4", "--applicability-criteria", "IncludesTags"],
            conditions=LEGACY_NAMES,
        )

        self.assertEqual(code, 2)
        self.assertIn("Unknown applicability criteria for FOCUS 1.4: IncludesTags", err)
        self.assertIn("--show-applicability-criteria", err)


class TestShowConditions(unittest.TestCase):
    def test_show_conditions_from_1_5(self):
        code, out, _, _ = _run(
            ["--validate-version", "1.5", "--show-conditions"],
            conditions=CONDITION_NAMES,
        )

        self.assertEqual(code, 0)
        self.assertIn("Available conditions for FOCUS version 1.5:", out)
        self.assertIn("ConditionId\tDescription", out)
        self.assertIn("IncludesTags\tTags", out)

    def test_show_applicability_criteria_before_1_5(self):
        code, out, _, _ = _run(
            ["--validate-version", "1.4", "--show-applicability-criteria"],
            conditions=LEGACY_NAMES,
        )

        self.assertEqual(code, 0)
        self.assertIn("Available applicability criteria for FOCUS version 1.4:", out)
        self.assertIn("ApplicabilityCriteriaId\tDescription", out)
        self.assertIn("TAGGING_SUPPORTED\tTags", out)


if __name__ == "__main__":
    unittest.main()
