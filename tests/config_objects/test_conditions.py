"""Tests for model Conditions (ApplicabilityCriteria before FOCUS 1.5)."""

import json
import os
import tempfile
import unittest

from focus_validator.config_objects.conditions import (
    CONDITIONS_TERMS,
    LEGACY_CONDITIONS_TERMS,
    conditions_terms,
    normalize_model_conditions,
    parse_conditions_arg,
    resolve_conditions,
    version_uses_conditions,
)
from focus_validator.config_objects.json_loader import JsonLoader
from focus_validator.config_objects.rule import ModelRule


def _rule(conditions_key=None, conditions=None):
    rule = {
        "Function": "Validation",
        "Reference": "BillingCurrency",
        "EntityType": "Column",
        "ModelVersionIntroduced": "1.2",
        "Status": "Active",
        "Type": "Static",
        "ValidationCriteria": {
            "MustSatisfy": "BillingCurrency MUST NOT be null.",
            "Keyword": "MUST",
            "Requirement": {},
            "Condition": {},
            "Dependencies": [],
        },
    }
    if conditions_key:
        rule[conditions_key] = conditions or []
    return rule


def _model(conditions_key):
    registry = {"IncludesTags": {"Description": "Tags"}}
    return {
        conditions_key: registry,
        "ModelRules": {
            "R-001": _rule(conditions_key, ["IncludesTags"]),
            "R-002": _rule(conditions_key, []),
        },
    }


class TestNormalizeModelConditions(unittest.TestCase):
    def test_legacy_keys_are_renamed(self):
        model = normalize_model_conditions(_model("ApplicabilityCriteria"))

        self.assertNotIn("ApplicabilityCriteria", model)
        self.assertEqual(list(model["Conditions"]), ["IncludesTags"])
        for rule in model["ModelRules"].values():
            self.assertNotIn("ApplicabilityCriteria", rule)
        self.assertEqual(model["ModelRules"]["R-001"]["Conditions"], ["IncludesTags"])

    def test_conditions_model_is_unchanged(self):
        model = _model("Conditions")
        expected = json.loads(json.dumps(model))

        self.assertEqual(normalize_model_conditions(model), expected)

    def test_existing_conditions_key_is_not_overwritten(self):
        model = {"Conditions": {"A": {}}, "ApplicabilityCriteria": {"B": {}}}

        normalize_model_conditions(model)

        self.assertEqual(model["Conditions"], {"A": {}})

    def test_rule_condition_filter_is_untouched(self):
        model = normalize_model_conditions(_model("ApplicabilityCriteria"))

        criteria = model["ModelRules"]["R-001"]["ValidationCriteria"]
        self.assertEqual(criteria["Condition"], {})

    def test_normalized_legacy_rule_loads_as_model_rule(self):
        model = normalize_model_conditions(_model("ApplicabilityCriteria"))

        rule = ModelRule.model_validate(model["ModelRules"]["R-001"])

        self.assertEqual(rule.conditions, ["IncludesTags"])


class TestLoadJsonRulesNormalizes(unittest.TestCase):
    def test_legacy_file_loads_with_conditions(self):
        with tempfile.NamedTemporaryFile(
            "w", suffix=".json", delete=False, encoding="utf-8"
        ) as f:
            json.dump(_model("ApplicabilityCriteria"), f)
        try:
            model = JsonLoader.load_json_rules(f.name)
        finally:
            os.unlink(f.name)

        self.assertIn("Conditions", model)
        self.assertNotIn("ApplicabilityCriteria", model)
        self.assertEqual(model["ModelRules"]["R-001"]["Conditions"], ["IncludesTags"])


class TestParseConditionsArg(unittest.TestCase):
    def test_splits_and_strips(self):
        self.assertEqual(parse_conditions_arg(" A, B ,,C "), ["A", "B", "C"])

    def test_empty_values(self):
        self.assertEqual(parse_conditions_arg(None), [])
        self.assertEqual(parse_conditions_arg(""), [])


class TestResolveConditions(unittest.TestCase):
    AVAILABLE = ["IncludesTags", "IncludesRegions"]

    def test_all_selects_every_condition(self):
        for value in ("ALL", "all", " All "):
            self.assertEqual(
                resolve_conditions([value], self.AVAILABLE), (self.AVAILABLE, [])
            )

    def test_named_conditions_keep_request_order(self):
        resolved, unknown = resolve_conditions(
            ["IncludesRegions", "IncludesTags"], self.AVAILABLE
        )

        self.assertEqual(resolved, ["IncludesRegions", "IncludesTags"])
        self.assertEqual(unknown, [])

    def test_unknown_names_are_reported(self):
        resolved, unknown = resolve_conditions(
            ["IncludesTags", "TAGGING_SUPPORTED"], self.AVAILABLE
        )

        self.assertEqual(resolved, ["IncludesTags"])
        self.assertEqual(unknown, ["TAGGING_SUPPORTED"])

    def test_nothing_requested(self):
        self.assertEqual(resolve_conditions(None, self.AVAILABLE), ([], []))
        self.assertEqual(resolve_conditions([], self.AVAILABLE), ([], []))


class TestVersionUsesConditions(unittest.TestCase):
    def test_versions_before_1_5(self):
        for version in ("1.0", "1.2", "1.3.0.1", "1.4", "1.4.0.1", "1"):
            self.assertFalse(version_uses_conditions(version), version)
            self.assertIs(conditions_terms(version), LEGACY_CONDITIONS_TERMS)

    def test_1_5_and_later(self):
        for version in ("1.5", "1.5-cr", "1.5.0.1", "1.10", "2", "2.0"):
            self.assertTrue(version_uses_conditions(version), version)
            self.assertIs(conditions_terms(version), CONDITIONS_TERMS)

    def test_unreadable_version(self):
        for version in ("", None, "latest", "v1.5"):
            with self.assertRaises(ValueError):
                version_uses_conditions(version)


if __name__ == "__main__":
    unittest.main()
