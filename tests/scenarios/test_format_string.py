import json
import unittest

import pandas as pd
from helper import SpecRulesFromData, load_rule_data_from_file


def _rule(requirement, must_satisfy):
    return {
        "Function": "Format",
        "Reference": "StringHandling",
        "EntityType": "Column",
        "Notes": "",
        "ModelVersionIntroduced": "1.4",
        "Status": "Active",
        "ApplicabilityCriteria": [],
        "Type": "Static",
        "ValidationCriteria": {
            "MustSatisfy": must_satisfy,
            "Keyword": "MUST",
            "Requirement": requirement,
            "Condition": {},
            "Dependencies": [],
        },
    }


class TestFormatStringUnicode(unittest.TestCase):
    """StringHandling-A-001-M requires valid Unicode, not ASCII."""

    def setUp(self):
        self.rule_data = load_rule_data_from_file("base_rule_data.json")
        self.rule_data["ModelDatasets"] = {
            "CostAndUsage": {
                "ModelRules": [
                    "BillingAccountName-C-002-M",
                    "ContractAppliedObject-O-021-M",
                ]
            }
        }
        self.rule_data["ModelRules"] = {
            "BillingAccountName-C-002-M": _rule(
                {"CheckFunction": "FormatString", "ColumnName": "BillingAccountName"},
                "BillingAccountName MUST conform to StringHandling requirements.",
            ),
            "ContractAppliedObject-O-021-M": _rule(
                {
                    "CheckFunction": "JSONFormatString",
                    "ColumnName": "ContractApplied",
                    "Path": "$.Elements[*].ContractId",
                },
                '"ContractId" MUST conform to StringHandling requirements.',
            ),
        }

        self.spec_rules = SpecRulesFromData(
            rule_data=self.rule_data,
            focus_dataset="CostAndUsage",
            filter_rules=None,
            applicability_criteria_list=["ALL"],
        )
        self.spec_rules.load()

    def test_non_ascii_strings_pass(self):
        df = pd.DataFrame(
            {
                "BillingAccountName": [
                    "Société Générale",
                    "東京-web-01",
                    "plain-ascii",
                ],
                "ContractApplied": [
                    json.dumps(
                        {"Elements": [{"ContractId": "Société-2026"}]},
                        ensure_ascii=False,
                    ),
                    json.dumps(
                        {"Elements": [{"ContractId": "契約-0001"}]}, ensure_ascii=False
                    ),
                    json.dumps({"Elements": [{"ContractId": "CONTRACT-1"}]}),
                ],
            }
        )
        results = self.spec_rules.validate(focus_data=df)

        for rule_id in ("BillingAccountName-C-002-M", "ContractAppliedObject-O-021-M"):
            with self.subTest(rule_id=rule_id):
                rule_result = results.by_rule_id[rule_id]
                self.assertTrue(
                    rule_result.get("ok"), f"Rule should PASS but got: {rule_result}"
                )

    def test_invalid_utf8_bytes_fail_format_string(self):
        # Parquet binary columns reach DuckDB as BLOB and can hold invalid UTF-8
        df = pd.DataFrame(
            {
                "BillingAccountName": [b"Soci\xc3\xa9t\xc3\xa9", b"Soci\xe9t\xe9"],
                "ContractApplied": [None, None],
            }
        )
        results = self.spec_rules.validate(focus_data=df)
        rule_result = results.by_rule_id["BillingAccountName-C-002-M"]
        self.assertFalse(
            rule_result.get("ok"), f"Rule should FAIL but got: {rule_result}"
        )
        self.assertEqual(rule_result.get("details", {}).get("violations"), 1)

    def test_text_with_literal_escape_passes_format_string(self):
        # A backslash-x sequence in text is ordinary text, not a raw byte
        df = pd.DataFrame(
            {"BillingAccountName": ["a\\xFFb"], "ContractApplied": [None]}
        )
        results = self.spec_rules.validate(focus_data=df)
        rule_result = results.by_rule_id["BillingAccountName-C-002-M"]
        self.assertTrue(
            rule_result.get("ok"), f"Rule should PASS but got: {rule_result}"
        )

    def test_non_string_json_values_fail_json_format_string(self):
        for value in (123, True, {"Id": "X"}, ["X"]):
            with self.subTest(value=value):
                df = pd.DataFrame(
                    {
                        "BillingAccountName": ["acct"],
                        "ContractApplied": [
                            json.dumps(
                                {
                                    "Elements": [
                                        {"ContractId": "OK"},
                                        {"ContractId": value},
                                    ]
                                }
                            )
                        ],
                    }
                )
                results = self.spec_rules.validate(focus_data=df)
                rule_result = results.by_rule_id["ContractAppliedObject-O-021-M"]
                self.assertFalse(
                    rule_result.get("ok"), f"Rule should FAIL but got: {rule_result}"
                )

    def test_null_json_values_pass_json_format_string(self):
        df = pd.DataFrame(
            {
                "BillingAccountName": ["acct"],
                "ContractApplied": [
                    json.dumps(
                        {"Elements": [{"ContractId": "OK"}, {"ContractId": None}]}
                    )
                ],
            }
        )
        results = self.spec_rules.validate(focus_data=df)
        rule_result = results.by_rule_id["ContractAppliedObject-O-021-M"]
        self.assertTrue(
            rule_result.get("ok"), f"Rule should PASS but got: {rule_result}"
        )


if __name__ == "__main__":
    unittest.main()
