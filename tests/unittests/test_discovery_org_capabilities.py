"""Verify discovery expectations against independent org capabilities."""
import importlib.util
from pathlib import Path
import sys
from types import ModuleType
import unittest
from unittest import mock


class TestDiscoveryOrgCapabilities(unittest.TestCase):
    def setUp(self):
        # The integration harness is not installed with the tap's unit dependencies.
        tap_tester = ModuleType("tap_tester")
        tap_tester.connections = mock.Mock()
        tap_tester.menagerie = mock.Mock()
        tap_tester.runner = mock.Mock()
        tap_tester.LOGGER = mock.Mock()
        base_case = ModuleType("tap_tester.base_case")
        base_case.BaseCase = unittest.TestCase
        modules = mock.patch.dict(sys.modules, {
            "tap_tester": tap_tester,
            "tap_tester.base_case": base_case,
        })
        modules.start()
        self.addCleanup(modules.stop)
        tests_dir = Path(__file__).resolve().parents[1]
        for name in ("salesforce_test_utils", "base", "test_salesforce_discovery_rest"):
            spec = importlib.util.spec_from_file_location(name, tests_dir / (name + ".py"))
            module = importlib.util.module_from_spec(spec)
            sys.modules[name] = module
            spec.loader.exec_module(module)
        self.utils = sys.modules["salesforce_test_utils"]
        self.discovery = sys.modules["test_salesforce_discovery_rest"]
        self.features = {
            "AssociatedLocationHistory", "ExtlClntAppSamplePlcyCnfg", "ExtlClntAppSampleSettings",
        }

    def run_discovery(self, api, available, discovered):
        test = self.discovery.DiscoveryTest()
        test.salesforce_api = api
        expected = self.features | {"Account"}
        test.expected_streams = mock.Mock(return_value=expected)
        test.expected_primary_keys = mock.Mock(return_value={name: set() for name in expected})
        test.expected_replication_keys = mock.Mock(return_value={name: set() for name in expected})
        test.expected_replication_method = mock.Mock(return_value={name: "FULL_TABLE" for name in expected})
        test.run_and_verify_check_mode = mock.Mock(return_value=[
            {"tap_stream_id": name, "stream_name": name, "stream_id": name}
            for name in discovered
        ])
        self.discovery.menagerie.get_annotated_schema.return_value = {
            "metadata": [{"breadcrumb": [], "metadata": {}}],
            "annotated-schema": {"properties": {}},
        }
        with mock.patch.object(self.utils, "Salesforce") as salesforce:
            salesforce.return_value.describe.return_value = {
                "sobjects": [{"name": name} for name in available],
            }
            test.discovery_test()
            salesforce.return_value.describe.assert_called_once_with()
            salesforce.return_value.login_timer.cancel.assert_called_once_with()

    def test_available_feature_streams_cannot_silently_disappear(self):
        for api in ("REST", "BULK"):
            for feature in self.features:
                with self.subTest(api=api, feature=feature):
                    self.utils._TEST_ORG_SOBJECT_NAMES.clear()
                    with self.assertRaisesRegex(AssertionError, feature):
                        self.run_discovery(api, {"Account", feature}, {"Account"})

    def test_expectations_follow_describe_for_available_and_unavailable_features(self):
        for api in ("REST", "BULK"):
            for available in ({"Account"}, self.features | {"Account"}):
                with self.subTest(api=api, available=sorted(available)):
                    self.utils._TEST_ORG_SOBJECT_NAMES.clear()
                    self.run_discovery(api, available, available)
