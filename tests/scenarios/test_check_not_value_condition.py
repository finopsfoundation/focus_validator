import unittest

import pandas as pd
from helper import SpecRulesFromData, load_rule_data_from_file


class TestCheckNotValueCondition(unittest.TestCase):
    """A CheckNotValue condition keeps rows where the column is null in scope."""

    RULE_ID = "SkuId-C-005-C"

    def setUp(self):
        self.rule_data = load_rule_data_from_file("base_rule_data.json")
        self.rule_data["ModelDatasets"] = {
            "CostAndUsage": {"ModelRules": [self.RULE_ID]}
        }
        self.rule_data["ModelRules"] = {
            self.RULE_ID: {
                "Function": "Nullability",
                "Reference": "SkuId",
                "EntityType": "Column",
                "Notes": "",
                "ModelVersionIntroduced": "1.2",
                "Status": "Active",
                "ApplicabilityCriteria": [],
                "Type": "Static",
                "ValidationCriteria": {
                    "MustSatisfy": 'SkuId MUST NOT be null when ChargeCategory is "Usage" or "Purchase" and ChargeClass is not "Correction".',
                    "Keyword": "MUST NOT",
                    "Requirement": {
                        "CheckFunction": "CheckNotValue",
                        "ColumnName": "SkuId",
                        "Value": None,
                    },
                    "Condition": {
                        "CheckFunction": "AND",
                        "Items": [
                            {
                                "CheckFunction": "OR",
                                "Items": [
                                    {
                                        "CheckFunction": "CheckValue",
                                        "ColumnName": "ChargeCategory",
                                        "Value": "Usage",
                                    },
                                    {
                                        "CheckFunction": "CheckValue",
                                        "ColumnName": "ChargeCategory",
                                        "Value": "Purchase",
                                    },
                                ],
                            },
                            {
                                "CheckFunction": "CheckNotValue",
                                "ColumnName": "ChargeClass",
                                "Value": "Correction",
                            },
                        ],
                    },
                    "Dependencies": [],
                },
            }
        }

        self.spec_rules = SpecRulesFromData(
            rule_data=self.rule_data,
            focus_dataset="CostAndUsage",
            filter_rules=None,
        )
        self.spec_rules.load()

    def _result(self, charge_category, charge_class, sku_id):
        df = pd.DataFrame(
            {
                "ChargeCategory": pd.Series(charge_category, dtype="string"),
                "ChargeClass": pd.Series(charge_class, dtype="string"),
                "SkuId": pd.Series(sku_id, dtype="string"),
            }
        )
        return self.spec_rules.validate(focus_data=df).by_rule_id[self.RULE_ID]

    def test_row_with_null_charge_class_is_checked(self):
        result = self._result(["Usage", "Usage"], [None, None], ["SKU-1", None])
        self.assertFalse(result["ok"], f"Rule should FAIL but got: {result}")
        self.assertEqual(result["details"]["violations"], 1)

    def test_valid_rows_with_null_charge_class_pass(self):
        result = self._result(["Usage", "Purchase"], [None, None], ["SKU-1", "SKU-2"])
        self.assertTrue(result["ok"], f"Rule should PASS but got: {result}")

    def test_row_with_other_charge_class_is_checked(self):
        # Not an allowed ChargeClass value, but it is still not "Correction",
        # so the condition must keep the row in scope
        result = self._result(["Usage"], ["Other"], [None])
        self.assertFalse(result["ok"], f"Rule should FAIL but got: {result}")
        self.assertEqual(result["details"]["violations"], 1)

    def test_correction_row_is_not_checked(self):
        result = self._result(["Usage"], ["Correction"], [None])
        self.assertTrue(result["ok"], f"Rule should PASS but got: {result}")

    def test_row_outside_the_other_condition_is_not_checked(self):
        result = self._result(["Tax"], [None], [None])
        self.assertTrue(result["ok"], f"Rule should PASS but got: {result}")


if __name__ == "__main__":
    unittest.main()
