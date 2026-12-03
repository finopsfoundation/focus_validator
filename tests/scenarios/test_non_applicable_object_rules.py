import unittest
import pandas as pd
from helper import SpecRulesFromData
from helper import load_rule_data_from_file


def _rule(function, reference, entity_type, must_satisfy, requirement, criteria=None):
    return {
        "Function": function,
        "Reference": reference,
        "EntityType": entity_type,
        "Notes": "",
        "ModelVersionIntroduced": "1.3",
        "Status": "Active",
        "ApplicabilityCriteria": criteria or [],
        "Type": "Static",
        "ValidationCriteria": {
            "MustSatisfy": must_satisfy,
            "Keyword": "MUST",
            "Requirement": requirement,
            "Condition": {},
            "Dependencies": [],
        },
    }


class TestNonApplicableObjectRules(unittest.TestCase):
    """Object rules of a column whose presence rule is not applicable."""

    OBJECT_RULE = "CAU-AllocatedMethodDetailsObject-O-025-M"
    OBJECT_COMPOSITE = "CAU-AllocatedMethodDetailsObject-O-000-M"

    def setUp(self):
        self.rule_data = load_rule_data_from_file("base_rule_data.json")
        self.rule_data["ModelRules"] = {
            "CAU-CostAndUsage-D-069-C": _rule(
                "Presence",
                "AllocatedMethodDetails",
                "Dataset",
                "CostAndUsage MUST include AllocatedMethodDetails when the data generator supports split cost allocation.",
                {
                    "CheckFunction": "ColumnPresent",
                    "ColumnName": "AllocatedMethodDetails",
                },
                criteria=["CAPACITY_RESERVATION_SUPPORTED"],
            ),
            "CAU-AllocatedMethodDetails-C-007-C": _rule(
                "Validation",
                "AllocatedMethodDetails",
                "Column",
                "AllocatedMethodDetails MUST conform to AllocatedMethodDetailsObject requirements.",
                {
                    "CheckFunction": "CheckModelRule",
                    "ModelRuleId": self.OBJECT_COMPOSITE,
                },
            ),
            self.OBJECT_COMPOSITE: _rule(
                "Composite",
                "AllocatedMethodDetailsObject",
                "Object",
                "AllocatedMethodDetailsObject MUST adhere to the following requirements:",
                {
                    "CheckFunction": "AND",
                    "Items": [
                        {
                            "CheckFunction": "CheckModelRule",
                            "ModelRuleId": self.OBJECT_RULE,
                        }
                    ],
                },
            ),
            self.OBJECT_RULE: _rule(
                "Format",
                "AllocatedMethodDetailsObject",
                "Object",
                "AllocatedMethodDetailsObject MUST be a valid JSON object.",
                {
                    "CheckFunction": "FormatJSON",
                    "ColumnName": "AllocatedMethodDetails",
                },
            ),
        }
        self.rule_data["ModelDatasets"] = {
            "CostAndUsage": {"ModelRules": list(self.rule_data["ModelRules"])}
        }

        # The criteria of the presence rule is not declared
        self.spec_rules = SpecRulesFromData(
            rule_data=self.rule_data,
            focus_dataset="CostAndUsage",
            filter_rules=None,
            applicability_criteria_list=[],
        )
        self.spec_rules.load()

    def _results(self, df):
        return self.spec_rules.validate(focus_data=df).by_rule_id

    def test_absent_column_object_rules_are_skipped(self):
        results = self._results(pd.DataFrame({"ChargeCategory": ["Usage"]}))
        for rule_id in (self.OBJECT_RULE, self.OBJECT_COMPOSITE):
            rule_result = results[rule_id]
            self.assertTrue(
                rule_result.get("ok"),
                f"{rule_id} should be SKIPPED but got: {rule_result}",
            )
            self.assertTrue(rule_result["details"].get("skipped"))

    def test_present_column_object_rules_are_validated(self):
        results = self._results(pd.DataFrame({"AllocatedMethodDetails": ["not json"]}))
        rule_result = results[self.OBJECT_RULE]
        self.assertFalse(
            rule_result.get("ok"), f"Rule should FAIL but got: {rule_result}"
        )
        self.assertFalse(rule_result["details"].get("skipped"))

    def test_present_column_valid_object_passes(self):
        results = self._results(
            pd.DataFrame({"AllocatedMethodDetails": ['{"Elements": []}']})
        )
        rule_result = results[self.OBJECT_RULE]
        self.assertTrue(rule_result.get("ok"), f"Rule should PASS: {rule_result}")
        self.assertFalse(rule_result["details"].get("skipped"))


if __name__ == "__main__":
    unittest.main()
