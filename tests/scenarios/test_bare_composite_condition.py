"""Bare {"AND": ...} rule conditions in the bundled FOCUS 1.2 model (#142)."""

import json
import os
import unittest

import pandas as pd
from helper import SpecRulesFromData

import focus_validator.rules

RULE_ID = "CapacityReservationStatus-C-004-C"
MODEL_PATH = os.path.join(
    os.path.dirname(focus_validator.rules.__file__), "model-1.2.0.1.json"
)


class TestBareAndConditionBundledModel(unittest.TestCase):
    """CapacityReservationStatus-C-004-C uses a bare {"AND": [...]} Condition.

    It requires CapacityReservationStatus to be non-null only when
    CapacityReservationId is not null and ChargeCategory is "Usage".
    """

    @classmethod
    def setUpClass(cls):
        with open(MODEL_PATH, encoding="utf-8") as f:
            cls.rule_data = json.load(f)
        condition = cls.rule_data["ModelRules"][RULE_ID]["ValidationCriteria"][
            "Condition"
        ]
        assert "AND" in condition and "CheckFunction" not in condition, condition

    def _validate(self, rows):
        spec_rules = SpecRulesFromData(
            rule_data=self.rule_data,
            focus_dataset="CostAndUsage",
            filter_rules=RULE_ID,
            applicability_criteria_list=["ALL"],
        )
        spec_rules.load()
        df = pd.DataFrame(
            rows,
            columns=[
                "ChargeCategory",
                "CapacityReservationId",
                "CapacityReservationStatus",
            ],
        )
        results = spec_rules.validate(focus_data=df)
        self.assertIn(RULE_ID, results.by_rule_id)
        return results.by_rule_id[RULE_ID]

    def test_passes_when_capacity_reservation_id_is_null(self):
        result = self._validate([["Usage", None, None], ["Usage", None, None]])
        self.assertTrue(result.get("ok"), result)
        self.assertEqual(result["details"]["violations"], 0)

    def test_fails_only_on_rows_where_capacity_reservation_id_is_set(self):
        result = self._validate([["Usage", "cr-1", None], ["Usage", None, None]])
        self.assertFalse(result.get("ok"), result)
        self.assertEqual(result["details"]["violations"], 1)

    def test_passes_when_status_is_set_for_reserved_usage(self):
        result = self._validate([["Usage", "cr-1", "Used"], ["Usage", None, None]])
        self.assertTrue(result.get("ok"), result)
        self.assertEqual(result["details"]["violations"], 0)


if __name__ == "__main__":
    unittest.main()
