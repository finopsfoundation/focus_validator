"""
A FOCUS 1.5 shaped model: top-level and rule-level Conditions, a Conditions
registry that points at CON- rules, and DMO- DataModel rules.

CON- rules define conditions and DMO- rules check which datasets a data
model includes. Neither is reachable from a dataset, so a dataset run must
never include them, and a rule's Conditions must still gate it.
"""

import json
import os
import tempfile
import unittest

import pandas as pd
from helper import SpecRulesFromData, load_rule_data_from_file

from focus_validator.config_objects.json_loader import JsonLoader

TAGS_RULE = "CAU-Tags-C-001-C"
BILLED_COST_RULE = "CAU-BilledCost-C-001-M"


def _rule(reference, entity_type, conditions, requirement, function="Validation"):
    return {
        "Function": function,
        "Reference": reference,
        "EntityType": entity_type,
        "Notes": "",
        "ModelVersionIntroduced": "1.5",
        "Status": "Active",
        "Conditions": conditions,
        "Type": "Static" if requirement else "Dynamic",
        "ValidationCriteria": {
            "MustSatisfy": f"{reference} requirement.",
            "Keyword": "MUST",
            "Requirement": requirement,
            "Condition": {},
            "Dependencies": [],
        },
    }


def _composite(reference, entity_type, items):
    return _rule(
        reference,
        entity_type,
        [],
        {
            "CheckFunction": "AND",
            "Items": [
                {"CheckFunction": "CheckModelRule", "ModelRuleId": rid} for rid in items
            ],
        },
        function="Composite",
    )


def _model():
    model = load_rule_data_from_file("base_rule_data.json")
    model.pop("ApplicabilityCriteria", None)
    model["Details"] = {"ModelVersion": "1.5", "FOCUSVersion": "1.5"}
    model["Conditions"] = {
        "IncludesTags": {
            "Description": "Whether the operating model includes tags.",
            "ModelRuleId": "CON-IncludesTags-N-000-C",
        }
    }
    model["ModelDatasets"] = {
        "CostAndUsage": {"ModelRules": [TAGS_RULE, BILLED_COST_RULE]}
    }
    model["ModelRules"] = {
        TAGS_RULE: _rule(
            "Tags",
            "Dataset",
            ["IncludesTags"],
            {"CheckFunction": "ColumnPresent", "ColumnName": "Tags"},
            function="Presence",
        ),
        BILLED_COST_RULE: _rule(
            "BilledCost",
            "Dataset",
            [],
            {"CheckFunction": "ColumnPresent", "ColumnName": "BilledCost"},
            function="Presence",
        ),
        "CON-IncludesTags-N-000-C": _composite(
            "IncludesTags",
            "Condition",
            ["CON-IncludesTags-N-001-C", "CON-IncludesTags-N-002-C"],
        ),
        "CON-IncludesTags-N-001-C": _rule("IncludesTags", "Condition", [], {}),
        "CON-IncludesTags-N-002-C": _rule("IncludesTags", "Condition", [], {}),
        "DMO-DataModel-M-000-M": _composite(
            "DataModel", "DataModel", ["DMO-DataModel-M-001-M"]
        ),
        "DMO-DataModel-M-001-M": _rule(
            "DataModel", "DataModel", [], {}, function="Presence"
        ),
    }
    return model


def _validate(conditions_list):
    spec_rules = SpecRulesFromData(
        rule_data=_model(),
        focus_dataset="CostAndUsage",
        conditions_list=conditions_list,
    )
    spec_rules.load()
    return spec_rules.validate(focus_data=pd.DataFrame({"BilledCost": [1.0]}))


class TestConditionsModel(unittest.TestCase):
    def test_condition_and_data_model_rules_are_not_run(self):
        for conditions_list in ([], ["ALL"], ["IncludesTags"]):
            results = _validate(conditions_list)

            rule_ids = set(results.by_rule_id)
            self.assertIn(TAGS_RULE, rule_ids)
            self.assertIn(BILLED_COST_RULE, rule_ids)
            self.assertFalse(
                [rid for rid in rule_ids if rid.startswith(("CON-", "DMO-"))],
                f"Unexpected rules for {conditions_list}: {sorted(rule_ids)}",
            )

    def test_named_condition_applies_its_rules(self):
        results = _validate(["IncludesTags"])

        self.assertFalse(results.by_rule_id[TAGS_RULE].get("ok"))
        self.assertTrue(results.by_rule_id[BILLED_COST_RULE].get("ok"))

    def test_all_conditions_apply_their_rules(self):
        results = _validate(["ALL"])

        self.assertFalse(results.by_rule_id[TAGS_RULE].get("ok"))

    def test_rules_skipped_without_their_condition(self):
        results = _validate([])

        tags = results.by_rule_id[TAGS_RULE]
        self.assertTrue(tags.get("ok"), f"Rule should be skipped but got: {tags}")
        self.assertEqual(tags["details"].get("reason"), "rule not applicable")
        self.assertTrue(results.by_rule_id[BILLED_COST_RULE].get("ok"))


class TestConditionsModelFile(unittest.TestCase):
    """The same model loaded from a file through JsonLoader."""

    def test_plan_excludes_condition_and_data_model_rules(self):
        with tempfile.NamedTemporaryFile(
            "w", suffix=".json", delete=False, encoding="utf-8"
        ) as f:
            json.dump(_model(), f)
        try:
            plan, _, model_data = (
                JsonLoader.load_json_rules_with_dependencies_and_types(
                    json_rule_file=f.name,
                    focus_dataset="CostAndUsage",
                    conditions_list=["IncludesTags"],
                )
            )
        finally:
            os.unlink(f.name)

        planned = {node.rule_id for node in plan.nodes}
        self.assertEqual(planned, {TAGS_RULE, BILLED_COST_RULE})
        self.assertIn("IncludesTags", model_data["Conditions"])


if __name__ == "__main__":
    unittest.main()
