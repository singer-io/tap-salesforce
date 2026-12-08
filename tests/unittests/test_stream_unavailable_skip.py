"""Regression tests for TapSalesforceStreamUnavailableException handling.

Previously, Bulk.query() swallowed this exception and simply `return`ed when
nothing had been yielded yet, which looked identical to a genuinely empty,
successful query to sync_records(): incremental streams (without PK
chunking) would have their bookmark advanced to start_time -- permanently
skipping any unread history -- and full-table streams would emit
ACTIVATE_VERSION with zero records, potentially replacing existing
destination data with an empty snapshot.

The exception must now propagate out of sync_records() (bypassing its
trailing bookmark/ACTIVATE_VERSION completion code), and sync_stream() must
skip it only before any records have been processed. A partial query must
fail rather than being reported as a successful stream completion.
"""
import unittest
from copy import deepcopy
from unittest import mock

from tap_salesforce import Salesforce, build_state, do_sync, metrics
from tap_salesforce.sync import sync_records, sync_stream
from tap_salesforce.salesforce.exceptions import TapSalesforceStreamUnavailableException
from tap_salesforce.salesforce.bulk import Bulk


def _make_sf(pk_chunking=False):
    sf = Salesforce(default_start_date='2019-02-04T12:15:00Z', api_type="BULK")
    sf.pk_chunking = pk_chunking
    return sf


class TestSyncRecordsPropagatesStreamUnavailable(unittest.TestCase):
    """Covers sync_records(): the exception must propagate, not be treated
    as a successful empty result."""

    @mock.patch('tap_salesforce.salesforce.Salesforce.query',
                side_effect=TapSalesforceStreamUnavailableException("DatacloudCompany: boom"))
    def test_incremental_stream_bookmark_is_not_advanced(self, _mock_query):
        """Regression test: previously this silently set the bookmark to
        start_time even though zero rows were actually read, permanently
        skipping any unread history."""
        sf = _make_sf()
        catalog_entry = {
            "stream": "DatacloudCompany",
            "tap_stream_id": "DatacloudCompany",
            "schema": {},
            "metadata": [{"breadcrumb": [], "metadata": {"replication-key": "LastModifiedDate"}}],
        }
        state = {}
        counter = metrics.record_counter('DatacloudCompany')

        with self.assertRaises(TapSalesforceStreamUnavailableException):
            sync_records(sf, catalog_entry, state, counter)

        self.assertNotIn('DatacloudCompany', state.get('bookmarks', {}))

    @mock.patch('tap_salesforce.salesforce.Salesforce.query',
                side_effect=TapSalesforceStreamUnavailableException("ExternalEncryptionRootKey: boom"))
    def test_full_table_stream_does_not_emit_activate_version(self, _mock_query):
        """Regression test: previously this emitted ACTIVATE_VERSION with
        zero records for a full-table (no replication-key) stream, which
        could replace existing destination data with an empty snapshot."""
        sf = _make_sf()
        catalog_entry = {
            "stream": "ExternalEncryptionRootKey",
            "tap_stream_id": "ExternalEncryptionRootKey",
            "schema": {},
            "metadata": [],
        }
        state = {}
        counter = metrics.record_counter('ExternalEncryptionRootKey')

        with mock.patch('singer.write_message') as mock_write_message:
            with self.assertRaises(TapSalesforceStreamUnavailableException):
                sync_records(sf, catalog_entry, state, counter)

        mock_write_message.assert_not_called()
        self.assertEqual(counter.value, 0)


class TestSyncStreamSkipsUnavailableStream(unittest.TestCase):
    """Covers sync_stream(): the exception must be caught and handled
    gracefully so do_sync()'s per-stream loop can continue."""

    @mock.patch('tap_salesforce.salesforce.Salesforce.query',
                side_effect=TapSalesforceStreamUnavailableException("DatacloudCompany: boom"))
    def test_sync_stream_does_not_raise(self, _mock_query):
        """sync_stream() must not propagate the exception -- otherwise
        do_sync()'s per-stream loop (which has no try/except of its own)
        would abort syncing every other selected stream too."""
        sf = _make_sf()
        catalog_entry = {
            "stream": "DatacloudCompany",
            "tap_stream_id": "DatacloudCompany",
            "schema": {},
            "metadata": [{"breadcrumb": [], "metadata": {"replication-key": "LastModifiedDate"}}],
        }
        state = {}

        counter = sync_stream(sf, catalog_entry, state)

        self.assertEqual(counter.value, 0)

    @mock.patch('tap_salesforce.salesforce.Salesforce.query',
                side_effect=TapSalesforceStreamUnavailableException("DatacloudCompany: boom"))
    def test_sync_stream_leaves_bookmark_untouched(self, _mock_query):
        """State for the skipped stream must be left exactly as it was
        before the sync attempt -- not advanced to start_time."""
        sf = _make_sf()
        catalog_entry = {
            "stream": "DatacloudCompany",
            "tap_stream_id": "DatacloudCompany",
            "schema": {},
            "metadata": [{"breadcrumb": [], "metadata": {"replication-key": "LastModifiedDate"}}],
        }
        state = {"bookmarks": {"DatacloudCompany": {"LastModifiedDate": "2020-01-01T00:00:00Z"}}}

        sync_stream(sf, catalog_entry, state)

        self.assertEqual(
            state["bookmarks"]["DatacloudCompany"]["LastModifiedDate"],
            "2020-01-01T00:00:00Z",
        )

    @mock.patch('tap_salesforce.salesforce.Salesforce.query',
                side_effect=TapSalesforceStreamUnavailableException("ExternalEncryptionRootKey: boom"))
    def test_sync_stream_full_table_stream_does_not_emit_activate_version(self, _mock_query):
        sf = _make_sf()
        catalog_entry = {
            "stream": "ExternalEncryptionRootKey",
            "tap_stream_id": "ExternalEncryptionRootKey",
            "schema": {},
            "metadata": [],
        }
        state = {}

        with mock.patch('singer.write_message') as mock_write_message:
            counter = sync_stream(sf, catalog_entry, state)

        mock_write_message.assert_not_called()
        self.assertEqual(counter.value, 0)

    def test_partial_stream_failure_is_not_swallowed(self):
        for replication_key, pk_chunking in (
                (None, False), ("LastModifiedDate", False), ("LastModifiedDate", True)):
            with self.subTest(replication_key=replication_key, pk_chunking=pk_chunking):
                sf = _make_sf(pk_chunking=pk_chunking)
                catalog_entry = {
                    "stream": "Account",
                    "tap_stream_id": "Account",
                    "schema": {"type": "object", "properties": {
                        "LastModifiedDate": {"type": "string", "format": "date-time"},
                    }},
                    "metadata": [{"breadcrumb": [], "metadata": (
                        {"replication-key": replication_key} if replication_key else {}
                    )}],
                }
                failure = TapSalesforceStreamUnavailableException("Later batch unavailable")

                def query(_catalog, _state, error=failure):
                    yield {"LastModifiedDate": "2020-01-02T00:00:00Z"}
                    raise error

                sf.query = mock.Mock(side_effect=query)
                state = {}
                with mock.patch('singer.write_message') as write_message, \
                        mock.patch('singer.write_state') as write_state:
                    with self.assertRaises(TapSalesforceStreamUnavailableException) as raised:
                        sync_stream(sf, catalog_entry, state)

                self.assertIs(raised.exception, failure)
                # Only the existing per-record incremental checkpoint may be written.
                self.assertEqual(write_state.call_count, int(bool(replication_key)))
                if replication_key and pk_chunking:
                    self.assertNotIn(replication_key, state["bookmarks"]["Account"])
                    self.assertIn("JobHighestBookmarkSeen", state["bookmarks"]["Account"])
                messages = [call.args[0].asdict()["type"]
                            for call in write_message.call_args_list]
                self.assertEqual(messages, ["ACTIVATE_VERSION", "RECORD"])

    def test_do_sync_skipped_full_table_preserves_version_and_continues(self):
        sf = _make_sf()
        sf.get_blacklisted_objects = mock.Mock(return_value=set())
        entries = [
            {
                "stream": name,
                "tap_stream_id": name,
                "schema": {"type": "object", "properties": {}},
                "metadata": [{"breadcrumb": [], "metadata": {
                    "selected": True, "replication-method": "FULL_TABLE",
                    "table-key-properties": [],
                }}],
            }
            for name in ("ExternalEncryptionRootKey", "Account")
        ]

        def query(entry, _state):
            if entry["stream"] == "ExternalEncryptionRootKey":
                raise TapSalesforceStreamUnavailableException("Cannot query object")
            return iter([{}])

        sf.query = mock.Mock(side_effect=query)
        state = {"versions": {"ExternalEncryptionRootKey": 123}}
        with mock.patch('singer.write_message') as write_message, \
                mock.patch('singer.write_schema'), mock.patch('singer.write_state'):
            do_sync(sf, {"streams": entries}, state)

        messages = [call.args[0].asdict() for call in write_message.call_args_list]
        self.assertTrue(messages)
        self.assertTrue(all(message["stream"] == "Account" for message in messages))
        self.assertEqual([message["type"] for message in messages],
                         ["ACTIVATE_VERSION", "RECORD", "ACTIVATE_VERSION"])
        self.assertEqual(state["versions"]["ExternalEncryptionRootKey"], 123)
        self.assertIsNone(state["current_stream"])

    def test_do_sync_does_not_pre_activate_unseen_full_table_on_failure(self):
        sf = _make_sf()
        sf.get_blacklisted_objects = mock.Mock(return_value=set())
        sf.query = mock.Mock(
            side_effect=TapSalesforceStreamUnavailableException("Cannot query object"))
        entry = {
            "stream": "ExternalEncryptionRootKey",
            "tap_stream_id": "ExternalEncryptionRootKey",
            "schema": {"type": "object", "properties": {}},
            "metadata": [{"breadcrumb": [], "metadata": {
                "selected": True,
                "replication-method": "FULL_TABLE",
                "table-key-properties": [],
            }}],
        }
        state = {}

        with mock.patch('singer.write_message') as write_message, \
                mock.patch('singer.write_schema'), mock.patch('singer.write_state'):
            do_sync(sf, {"streams": [entry]}, state)

        write_message.assert_not_called()
        self.assertNotIn("ExternalEncryptionRootKey", state.get("versions", {}))
        self.assertIsNone(state["current_stream"])

    def test_do_sync_does_not_pre_activate_new_incremental_version_when_unavailable(self):
        sf = _make_sf()
        sf.get_blacklisted_objects = mock.Mock(return_value=set())
        sf.query = mock.Mock(
            side_effect=TapSalesforceStreamUnavailableException("Cannot query object"))
        entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {"type": "object", "properties": {}},
            "metadata": [{"breadcrumb": [], "metadata": {
                "selected": True,
                "replication-method": "INCREMENTAL",
                "replication-key": "SystemModstamp",
                "valid-replication-keys": ["SystemModstamp"],
                "table-key-properties": ["Id"],
            }}],
        }
        state = build_state(
            {
                "bookmarks": {"Account": {}},
                "completed_full_table_syncs": {"Account": True},
                "versions": {},
            },
            {"streams": [entry]},
        )

        with mock.patch('singer.write_message') as write_message, \
                mock.patch('singer.write_schema'), mock.patch('singer.write_state'):
            do_sync(sf, {"streams": [entry]}, state)

        write_message.assert_not_called()
        self.assertIsNone(state.get("versions", {}).get("Account"))
        self.assertIsNone(state["current_stream"])

    @mock.patch('tap_salesforce.salesforce.Salesforce.query', return_value=iter(()))
    def test_new_incremental_version_activates_after_successful_empty_query(self, _mock_query):
        entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {"type": "object", "properties": {}},
            "metadata": [{"breadcrumb": [], "metadata": {
                "replication-key": "SystemModstamp",
            }}],
        }
        state = {}

        with mock.patch('singer.write_message') as write_message, \
                mock.patch('singer.write_state'):
            counter = sync_stream(_make_sf(), entry, state)

        self.assertEqual(counter.value, 0)
        self.assertEqual(
            [call.args[0].asdict()["type"] for call in write_message.call_args_list],
            ["ACTIVATE_VERSION"],
        )
        self.assertIn("Account", state["versions"])

    @mock.patch('tap_salesforce.salesforce.Salesforce.query', return_value=iter(()))
    def test_successful_empty_full_table_activates_version(self, _mock_query):
        entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {},
            "metadata": [],
        }
        with mock.patch('singer.write_message') as write_message, \
                mock.patch('singer.write_state'):
            counter = sync_stream(_make_sf(), entry, {})

        self.assertEqual(counter.value, 0)
        write_message.assert_called_once()
        self.assertEqual(write_message.call_args.args[0].asdict()["type"], "ACTIVATE_VERSION")


class TestChunkedSyncVersionResume(unittest.TestCase):
    def setUp(self):
        self.sf = _make_sf()
        self.entry = {
            "stream": "Account",
            "tap_stream_id": "Account",
            "schema": {"type": "object", "properties": {
                "SystemModstamp": {"type": "string", "format": "date-time"},
            }},
            "metadata": [{"breadcrumb": [], "metadata": {
                "selected": True,
                "replication-method": "INCREMENTAL",
                "replication-key": "SystemModstamp",
                "table-key-properties": [],
            }}],
        }
        self.catalog = {"streams": [self.entry]}

    def test_interruption_after_empty_first_chunk_retains_resumed_version(self):
        checkpoints = []
        record = {"SystemModstamp": "2020-01-02T00:00:00.000000Z"}
        with mock.patch("csv.field_size_limit"), \
                mock.patch.object(Bulk, "check_bulk_quota_usage"), \
                mock.patch.object(Bulk, "_create_job", return_value="original-job"), \
                mock.patch.object(Bulk, "_add_batch", return_value="original-batch"), \
                mock.patch.object(Bulk, "_close_job"), \
                mock.patch.object(Bulk, "_poll_on_batch_status", return_value={
                    "state": "Failed", "stateMessage": "QUERY_TIMEOUT",
                }), \
                mock.patch.object(Bulk, "_bulk_with_window", return_value=[{
                    "job_id": "chunked-job", "completed": ["empty", "data", "last"],
                }]), \
                mock.patch.object(Bulk, "get_batch_results", side_effect=[
                    iter(()), RuntimeError("interrupted after empty chunk"),
                ]), \
                mock.patch("singer.write_schema"), \
                mock.patch("singer.write_state", side_effect=lambda state: checkpoints.append(deepcopy(state))), \
                mock.patch("singer.write_message") as write_message:
            with self.assertRaisesRegex(Exception, "interrupted after empty chunk"):
                do_sync(self.sf, self.catalog, {})
            write_message.assert_not_called()

        checkpoint = checkpoints[-1]
        self.assertEqual(checkpoint["bookmarks"]["Account"]["BatchIDs"], ["data", "last"])
        self.assertNotIn("Account", checkpoint.get("versions", {}))
        state = build_state(checkpoint, self.catalog)

        checkpoints.clear()
        with mock.patch("csv.field_size_limit"), \
                mock.patch.object(Bulk, "job_exists", return_value=True), \
                mock.patch.object(Bulk, "get_batch_results", side_effect=[
                    iter([record]), RuntimeError("interrupted after data chunk"),
                ]), \
                mock.patch("tap_salesforce.sync.time.time", return_value=100), \
                mock.patch("singer.write_schema"), \
                mock.patch("singer.write_state", side_effect=lambda state: checkpoints.append(deepcopy(state))), \
                mock.patch("singer.write_message") as write_message:
            with self.assertRaisesRegex(RuntimeError, "interrupted after data chunk"):
                do_sync(self.sf, self.catalog, state)

        messages = [call.args[0].asdict() for call in write_message.call_args_list]
        self.assertEqual([message["type"] for message in messages], ["ACTIVATE_VERSION", "RECORD"])
        version = messages[0]["version"]
        self.assertEqual(messages[1]["version"], version)
        checkpoint = checkpoints[-1]
        self.assertEqual(checkpoint["versions"]["Account"], version)
        self.assertEqual(checkpoint["bookmarks"]["Account"]["BatchIDs"], ["last"])
        self.assertEqual(checkpoint["bookmarks"]["Account"]["JobHighestBookmarkSeen"],
                         "2020-01-02T00:00:00.000000Z")

        state = build_state(checkpoint, self.catalog)
        with mock.patch("csv.field_size_limit"), \
                mock.patch.object(Bulk, "job_exists", return_value=True), \
                mock.patch.object(Bulk, "get_batch_results", return_value=iter(())), \
                mock.patch("tap_salesforce.sync.time.time", return_value=200), \
                mock.patch("singer.write_schema"), mock.patch("singer.write_state"), \
                mock.patch("singer.write_message") as write_message:
            do_sync(self.sf, self.catalog, state)
            self.sf.query = mock.Mock(return_value=iter([record]))
            do_sync(self.sf, self.catalog, state)

        self.assertEqual(state["versions"]["Account"], version)
        self.assertEqual(state["bookmarks"]["Account"]["SystemModstamp"],
                         record["SystemModstamp"])
        self.assertTrue(all(call.args[0].asdict()["version"] == version
                            for call in write_message.call_args_list))

    def test_empty_resume_activates_and_saves_initial_version(self):
        for job_exists in (True, False):
            with self.subTest(job_exists=job_exists):
                state = {"bookmarks": {"Account": {"JobID": "job", "BatchIDs": ["empty"]}}}
                with mock.patch("csv.field_size_limit"), \
                        mock.patch.object(Bulk, "job_exists", return_value=job_exists), \
                        mock.patch.object(Bulk, "get_batch_results", return_value=iter(())), \
                        mock.patch("singer.write_schema"), mock.patch("singer.write_state"), \
                        mock.patch("singer.write_message") as write_message:
                    do_sync(self.sf, self.catalog, state)

                if job_exists:
                    messages = [call.args[0].asdict() for call in write_message.call_args_list]
                    self.assertEqual([message["type"] for message in messages], ["ACTIVATE_VERSION"])
                    self.assertEqual(state["versions"]["Account"], messages[0]["version"])
                else:
                    write_message.assert_not_called()
                    self.assertNotIn("Account", state.get("versions", {}))


if __name__ == "__main__":
    unittest.main()
