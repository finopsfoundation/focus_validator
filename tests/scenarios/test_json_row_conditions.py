import json
import unittest

import pandas as pd
import pytest
from helper import SpecRulesFromData, load_rule_data_from_file

PURCHASE_CONDITION = {
    "CheckFunction": "CheckValue",
    "ColumnName": "ChargeCategory",
    "Value": "Purchase",
}


def _rule(
    must_satisfy, requirement, condition=None, dependencies=None, function="Validation"
):
    return {
        "Function": function,
        "Reference": "ContractAppliedObject",
        "EntityType": "Column",
        "Notes": "",
        "ModelVersionIntroduced": "1.3",
        "Status": "Active",
        "ApplicabilityCriteria": [],
        "Type": "Static",
        "ValidationCriteria": {
            "MustSatisfy": must_satisfy,
            "Keyword": "MUST",
            "Requirement": requirement,
            "Condition": condition or {},
            "Dependencies": dependencies or [],
        },
    }


def _spec_rules(dataset_rule_ids, model_rules):
    rule_data = load_rule_data_from_file("base_rule_data.json")
    rule_data["ModelDatasets"] = {"CostAndUsage": {"ModelRules": dataset_rule_ids}}
    rule_data["ModelRules"] = model_rules
    spec_rules = SpecRulesFromData(
        rule_data=rule_data,
        focus_dataset="CostAndUsage",
        filter_rules=None,
        applicability_criteria_list=["ALL"],
    )
    spec_rules.load()
    return spec_rules


def _validate(spec_rules, rule_id, charge_category, elements):
    df = pd.DataFrame(
        {
            "ChargeCategory": [charge_category],
            "ResourceId": ["i-123"],
            "ContractApplied": [json.dumps({"Elements": elements})],
        }
    )
    results = spec_rules.validate(focus_data=df)
    return results.by_rule_id[rule_id]


class TestJSONRequirementRowConditions(unittest.TestCase):
    """JSON path requirements only check rows that match the rule Condition."""

    RULE_ID = "ContractAppliedObject-O-039-C"

    def setUp(self):
        self.spec_rules = _spec_rules(
            [self.RULE_ID],
            {
                self.RULE_ID: _rule(
                    '"ContractCommitmentId" MUST be equal to ResourceId when '
                    'ChargeCategory is "Purchase".',
                    {
                        "CheckFunction": "JSONCheckPathSameValue",
                        "ColumnAName": "ContractApplied",
                        "PathA": "$.Elements[*].ContractCommitmentId",
                        "ColumnBName": "ResourceId",
                        "PathB": None,
                    },
                    PURCHASE_CONDITION,
                )
            },
        )

    def _validate(self, charge_category):
        return _validate(
            self.spec_rules,
            self.RULE_ID,
            charge_category,
            [{"ContractCommitmentId": "CC-1"}],
        )

    def test_row_outside_condition_is_not_checked(self):
        rule_result = self._validate("Usage")
        self.assertTrue(
            rule_result.get("ok"), f"Rule should PASS but got: {rule_result}"
        )

    def test_row_matching_condition_is_checked(self):
        rule_result = self._validate("Purchase")
        self.assertFalse(
            rule_result.get("ok"), f"Rule should FAIL but got: {rule_result}"
        )
        self.assertEqual(rule_result["details"]["violations"], 1)


class TestJSONRequirementJSONPathCondition(unittest.TestCase):
    """A JSONCheckPathValue requirement whose Condition is a JSON path (O-065-C)."""

    RULE_ID = "ContractAppliedObject-O-065-C"

    def setUp(self):
        self.spec_rules = _spec_rules(
            [self.RULE_ID],
            {
                self.RULE_ID: _rule(
                    '"ContractCommitmentAppliedUnit" MUST be null when '
                    '"ContractCommitmentAppliedQuantity" is null.',
                    {
                        "CheckFunction": "JSONCheckPathValue",
                        "ColumnName": "ContractApplied",
                        "Path": "$.Elements[*].ContractCommitmentAppliedUnit",
                        "Value": None,
                    },
                    {
                        "CheckFunction": "JSONCheckPathValue",
                        "ColumnName": "ContractApplied",
                        "Path": "$.Elements[*].ContractCommitmentAppliedQuantity",
                        "Value": None,
                    },
                )
            },
        )

    def _validate(self, elements):
        return _validate(self.spec_rules, self.RULE_ID, "Usage", elements)

    def test_element_with_quantity_is_not_checked(self):
        rule_result = self._validate(
            [
                {
                    "ContractCommitmentAppliedQuantity": 1.0,
                    "ContractCommitmentAppliedUnit": "Hours",
                }
            ]
        )
        self.assertTrue(
            rule_result.get("ok"), f"Rule should PASS but got: {rule_result}"
        )

    def test_element_with_null_quantity_and_unit_fails(self):
        rule_result = self._validate(
            [
                {
                    "ContractCommitmentAppliedQuantity": None,
                    "ContractCommitmentAppliedUnit": "Hours",
                }
            ]
        )
        self.assertFalse(
            rule_result.get("ok"), f"Rule should FAIL but got: {rule_result}"
        )
        self.assertEqual(rule_result["details"]["violations"], 1)

    @pytest.mark.xfail(
        strict=True,
        reason="Issue #160: JSON path Conditions are evaluated per row, not per "
        "element, so a row where only some elements match is out of scope",
    )
    def test_mixed_elements_fail_on_the_violating_element(self):
        rule_result = self._validate(
            [
                {
                    "ContractCommitmentAppliedQuantity": None,
                    "ContractCommitmentAppliedUnit": "Hours",
                },
                {
                    "ContractCommitmentAppliedQuantity": 1.0,
                    "ContractCommitmentAppliedUnit": "Hours",
                },
            ]
        )
        self.assertFalse(
            rule_result.get("ok"), f"Rule should FAIL but got: {rule_result}"
        )


class TestJSONRequirementInheritedCondition(unittest.TestCase):
    """
    A JSON child rule inherits its composite's Condition. The child uses
    JSONCheckPathNumericFormat, whose SQL template is {{{{table_name}}}}.
    """

    PARENT_ID = "ContractAppliedObject-O-900-C"
    CHILD_ID = "ContractAppliedObject-O-901-C"

    def setUp(self):
        self.spec_rules = _spec_rules(
            [self.PARENT_ID],
            {
                self.CHILD_ID: _rule(
                    '"ContractCommitmentAppliedQuantity" MUST be numeric.',
                    {
                        "CheckFunction": "JSONCheckPathNumericFormat",
                        "ColumnName": "ContractApplied",
                        "Path": "$.Elements[*].ContractCommitmentAppliedQuantity",
                    },
                ),
                self.PARENT_ID: _rule(
                    'When ChargeCategory is "Purchase", ContractApplied adheres '
                    "to the following requirements:",
                    {
                        "CheckFunction": "AND",
                        "Items": [
                            {
                                "CheckFunction": "CheckModelRule",
                                "ModelRuleId": self.CHILD_ID,
                            }
                        ],
                    },
                    PURCHASE_CONDITION,
                    [self.CHILD_ID],
                    function="Composite",
                ),
            },
        )

    def _validate(self, charge_category):
        return _validate(
            self.spec_rules,
            self.CHILD_ID,
            charge_category,
            [{"ContractCommitmentAppliedQuantity": "not-a-number"}],
        )

    def test_row_outside_inherited_condition_is_not_checked(self):
        rule_result = self._validate("Usage")
        self.assertTrue(
            rule_result.get("ok"), f"Rule should PASS but got: {rule_result}"
        )

    def test_row_matching_inherited_condition_is_checked(self):
        rule_result = self._validate("Purchase")
        self.assertFalse(
            rule_result.get("ok"), f"Rule should FAIL but got: {rule_result}"
        )
        self.assertEqual(rule_result["details"]["violations"], 1)


if __name__ == "__main__":
    unittest.main()
