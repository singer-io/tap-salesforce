import unittest
from unittest import mock
from tap_salesforce import Salesforce, build_state, metrics
from tap_salesforce.sync import sync_records
import json

class TestNullBookmarkTesting(unittest.TestCase):
    @mock.patch('tap_salesforce.salesforce.Salesforce.query', return_value=[{}])
    def test_switch_to_full_table_activates_before_records(self, _mock_query):
        catalog_entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {"type": "object", "properties": {}},
            "metadata": [{"breadcrumb": [], "metadata": {
                "replication-method": "FULL_TABLE",
                "valid-replication-keys": ["SystemModstamp"],
            }}],
        }
        raw_state = {
            "versions": {"Account": 123},
            "bookmarks": {"Account": {"SystemModstamp": "2026-01-01T00:00:00Z"}},
        }
        state = build_state(raw_state, {"streams": [catalog_entry]})
        self.assertNotIn("Account", state.get("versions", {}))

        sf = Salesforce(default_start_date='2019-02-04T12:15:00Z', api_type="BULK")
        sf.pk_chunking = False
        with mock.patch('singer.write_message') as write_message:
            sync_records(sf, catalog_entry, state, metrics.record_counter('Account'))

        messages = [call.args[0].asdict() for call in write_message.call_args_list]
        self.assertEqual([message["type"] for message in messages],
                         ["ACTIVATE_VERSION", "RECORD", "ACTIVATE_VERSION"])
        self.assertEqual(len({message["version"] for message in messages}), 1)
        self.assertNotEqual(messages[0]["version"], 123)
        self.assertEqual(raw_state["versions"]["Account"], 123)

    @mock.patch('tap_salesforce.salesforce.Salesforce.query', return_value=[{}])
    def test_existing_full_table_version_activates_only_after_records(self, _mock_query):
        catalog_entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {"type": "object", "properties": {}},
            "metadata": [{"breadcrumb": [], "metadata": {"replication-method": "FULL_TABLE"}}],
        }
        raw_state = {"versions": {"Account": 123}}
        state = build_state(raw_state, {"streams": [catalog_entry]})
        self.assertEqual(state["versions"]["Account"], 123)

        sf = Salesforce(default_start_date='2019-02-04T12:15:00Z', api_type="BULK")
        sf.pk_chunking = False
        with mock.patch('singer.write_message') as write_message:
            sync_records(sf, catalog_entry, state, metrics.record_counter('Account'))

        messages = [call.args[0] for call in write_message.call_args_list]
        self.assertEqual([message.asdict()["type"] for message in messages],
                         ["RECORD", "ACTIVATE_VERSION"])
        self.assertEqual(raw_state, {"versions": {"Account": 123}})
        self.assertTrue(state["completed_full_table_syncs"]["Account"])

    @mock.patch('tap_salesforce.salesforce.Salesforce.query', return_value=[{}])
    def test_full_table_syncs_reuse_completion_marker_across_runs(self, _mock_query):
        catalog_entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {"type": "object", "properties": {}},
            "metadata": [{"breadcrumb": [], "metadata": {"replication-method": "FULL_TABLE"}}],
        }
        state = {}
        sf = Salesforce(default_start_date='2019-02-04T12:15:00Z', api_type="BULK")
        sf.pk_chunking = False

        with mock.patch('singer.write_message') as write_message:
            sync_records(sf, catalog_entry, state, metrics.record_counter('Account'))
            first_run_messages = [call.args[0].asdict()["type"]
                                  for call in write_message.call_args_list]
            write_message.reset_mock()
            sync_records(sf, catalog_entry, state, metrics.record_counter('Account'))
            second_run_messages = [call.args[0].asdict()["type"]
                                   for call in write_message.call_args_list]

        self.assertEqual(first_run_messages, ["ACTIVATE_VERSION", "RECORD", "ACTIVATE_VERSION"])
        self.assertEqual(second_run_messages, ["RECORD", "ACTIVATE_VERSION"])
        self.assertTrue(state["completed_full_table_syncs"]["Account"])

    def test_subsequent_full_table_failure_does_not_activate_partial_snapshot(self):
        catalog_entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {"type": "object", "properties": {}},
            "metadata": [{"breadcrumb": [], "metadata": {"replication-method": "FULL_TABLE"}}],
        }
        state = {"completed_full_table_syncs": {"Account": True}}

        def partial_query(_catalog, _state):
            yield {}
            raise RuntimeError("query failed after first record")

        sf = Salesforce(default_start_date='2019-02-04T12:15:00Z', api_type="BULK")
        sf.pk_chunking = False
        sf.query = mock.Mock(side_effect=partial_query)
        with mock.patch('singer.write_message') as write_message:
            with self.assertRaisesRegex(RuntimeError, "query failed"):
                sync_records(sf, catalog_entry, state, metrics.record_counter('Account'))

        self.assertEqual([call.args[0].asdict()["type"] for call in write_message.call_args_list],
                         ["RECORD"])
        self.assertTrue(state["completed_full_table_syncs"]["Account"])

    def test_legacy_full_table_state_defers_activation_after_interrupted_upgrade(self):
        catalog_entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {"type": "object", "properties": {}},
            "metadata": [{"breadcrumb": [], "metadata": {"replication-method": "FULL_TABLE"}}],
        }
        state = build_state(
            {"bookmarks": {"Account": {}}, "versions": {}},
            {"streams": [catalog_entry]},
        )
        self.assertTrue(state["completed_full_table_syncs"]["Account"])

        def partial_query(_catalog, _state):
            yield {}
            raise RuntimeError("query failed after upgrade")

        sf = Salesforce(default_start_date='2019-02-04T12:15:00Z', api_type="BULK")
        sf.pk_chunking = False
        sf.query = mock.Mock(side_effect=partial_query)
        with mock.patch('singer.write_message') as write_message:
            with self.assertRaisesRegex(RuntimeError, "query failed after upgrade"):
                sync_records(sf, catalog_entry, state, metrics.record_counter('Account'))

        self.assertEqual([call.args[0].asdict()["type"] for call in write_message.call_args_list],
                         ["RECORD"])

    def test_switch_to_full_table_clears_completed_sync_marker(self):
        catalog_entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {"type": "object", "properties": {}},
            "metadata": [{"breadcrumb": [], "metadata": {
                "replication-method": "FULL_TABLE",
                "valid-replication-keys": ["SystemModstamp"],
            }}],
        }
        raw_state = {
            "completed_full_table_syncs": {"Account": True},
            "bookmarks": {"Account": {"SystemModstamp": "2026-01-01T00:00:00Z"}},
        }

        state = build_state(raw_state, {"streams": [catalog_entry]})

        self.assertNotIn("Account", state["completed_full_table_syncs"])

    @mock.patch('tap_salesforce.salesforce.Salesforce.query', side_effect=lambda test1, test2: [])
    def test_not_null_bookmark_for_incremental_stream(self, mocked_query):
        """
        To ensure that after resolving write bookmark logic not get "Null" as replication key in state file,
        When we have selected incremental stream as Full table stream

        """
        sf = Salesforce(default_start_date='2019-02-04T12:15:00Z', api_type="BULK")

        sf.pk_chunking = True
        catalog_entry = {"stream": "OpportunityLineItem", "schema": {}, "metadata":[], "tap_stream_id": "OpportunityLineItem"}
        state = {}
        counter = metrics.record_counter('OpportunityLineItem')
        sync_records(sf, catalog_entry, state, counter)
        self.assertEqual(state, {'bookmarks': {'OpportunityLineItem': {}},
                                 'versions': {},
                                 'completed_full_table_syncs': {'OpportunityLineItem': True}},
                         "Not get expected state value")
