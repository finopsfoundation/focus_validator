import os
import tempfile
from unittest import TestCase

import pandas as pd
import requests

from focus_validator.rules.spec_rules import SpecRules


class TestValidateDefaultConfigs(TestCase):
    def test_available_versions_have_valid_config(self):
        # Test the available versions in the rules directory
        spec_rules = SpecRules(
            rule_set_path="focus_validator/rules",
            rules_file_prefix="model-",
            rules_version="1.2",
            rules_file_suffix=".json",
            focus_dataset="CostAndUsage",
            filter_rules=None,
            rules_force_remote_download=False,
            allow_draft_releases=False,
            allow_prerelease_releases=False,
            column_namespace=None,
            rules_block_remote_download=True,
        )
        spec_rules.load_rules()

        # Create a minimal DataFrame with required columns for testing
        test_data = pd.DataFrame(
            {
                "BillingAccountId": ["test-account"],
                "ChargeType": ["Usage"],
                "BilledCost": [10.50],
            }
        )
        result = spec_rules.validate(focus_data=test_data)
        # Check that no rules errored during setup/loading
        for rule_id, rule_result in result.by_rule_id.items():
            details = rule_result.get("details", {})
            # Allow failures but not errors during execution
            self.assertNotEqual(
                details.get("status"),
                "errored",
                f"Rule {rule_id} had an error: {details.get('message')}",
            )

        # Test that we can access rule metadata
        self.assertGreater(len(result.rules), 0, "Should have loaded some rules")
        for rule_id, rule in result.rules.items():
            self.assertIsNotNone(
                rule.validation_criteria.must_satisfy,
                f"Rule {rule_id} should have MustSatisfy field",
            )


class TestPublishedVersions(TestCase):
    """Validate sample data against the latest model of every published FOCUS version.

    Lists versions with one GitHub API call, then downloads each model from its
    release URL. Skips when GitHub cannot be reached. A model with a dependency
    loop fails with RuleDependencyCycleError.
    """

    SAMPLE = "tests/samples/focus_sample_10000.csv"
    SAMPLE_ROWS = 1000

    @staticmethod
    def _spec_rules(rule_set_path, version, block_download, conditions_list=None):
        return SpecRules(
            rule_set_path=rule_set_path,
            rules_file_prefix="model-",
            rules_version=version,
            rules_file_suffix=".json",
            focus_dataset="CostAndUsage",
            filter_rules=None,
            rules_force_remote_download=False,
            rules_block_remote_download=block_download,
            allow_draft_releases=False,
            allow_prerelease_releases=False,
            column_namespace=None,
            conditions_list=conditions_list,
        )

    def test_published_versions_validate(self):
        lister = self._spec_rules("focus_validator/rules", "1.2", False)
        try:
            versions = lister.supported_remote_versions()
        except (requests.RequestException, RuntimeError, PermissionError) as e:
            self.skipTest(f"Cannot list published FOCUS versions: {e}")
        if not versions:
            self.skipTest("No published FOCUS versions found")

        data = pd.read_csv(self.SAMPLE, nrows=self.SAMPLE_ROWS)
        for version in versions:
            with self.subTest(version=version), tempfile.TemporaryDirectory() as tmp:
                asset = lister.remote_versions[version]
                if not lister.download_remote_version(
                    asset["asset_browser_download_url"],
                    os.path.join(tmp, asset["filename"]),
                ):
                    self.skipTest(f"Cannot download the FOCUS {version} model")

                spec_rules = self._spec_rules(tmp, version, True, ["ALL"])
                spec_rules.load_rules()
                result = spec_rules.validate(focus_data=data)

                self.assertGreater(len(result.by_rule_id), 0)
                # The sample is FOCUS 1.0 data, so rules on newer columns fail
                # with missing columns. Any other rule error is a validator bug.
                unexpected = {
                    rule_id: details.get("error")
                    for rule_id, rule_result in result.by_rule_id.items()
                    for details in [rule_result.get("details") or {}]
                    if details.get("error") and not details.get("missing_columns")
                }
                self.assertEqual(unexpected, {}, f"Rule errors in FOCUS {version}")
