import unittest
from unittest import mock

from singer import Transformer, metrics
import singer.utils as singer_utils

from tap_salesforce import Salesforce, build_state
from tap_salesforce.sync import (
    STATE_WRITE_INTERVAL,
    SalesforceTransformer,
    parse_datetime,
    sync_records,
)

TIMESTAMPS = [
    "2024-03-05T10:11:12.000+0000",
    "2024-03-05T10:11:12.123Z",
    "2024-03-05T10:11:12Z",
    "2024-03-05T10:11:12",
    "2024-03-05T10:11:12.5+05:30",
    "2024-03-05T10:11:12-0800",
    "2024-03-05",
    "0001-01-01T00:00:00.000+0000",
    "2024-03-05 10:11:12",
    "10:11:12.000Z",
]


def _raw_ts(i):
    """Timestamp as Salesforce returns it; one second apart per i (i < 86400)."""
    return "2020-01-01T%02d:%02d:%02d.000+0000" % (i // 3600, i % 3600 // 60, i % 60)


def _normalized_ts(i):
    """The same timestamp after the transformer."""
    return _raw_ts(i).replace(".000+0000", ".000000Z")


class TestDatetimeParsing(unittest.TestCase):
    def test_parse_datetime_matches_singer(self):
        for value in TIMESTAMPS:
            with self.subTest(value=value):
                self.assertEqual(parse_datetime(value), singer_utils.strptime_to_utc(value))

    def test_parse_datetime_rejects_invalid_value(self):
        with self.assertRaises(ValueError):
            parse_datetime("not a date")

    def test_transformer_output_matches_singer(self):
        schema = {"type": "object", "properties": {
            "ts": {"type": ["null", "string"], "format": "date-time"}}}
        for value in TIMESTAMPS + ["", None]:
            with self.subTest(value=value):
                expected = Transformer().transform({"ts": value}, schema)
                self.assertEqual(SalesforceTransformer().transform({"ts": value}, schema), expected)

    def test_transformer_invalid_value_is_a_schema_error_like_singer(self):
        schema = {"type": "object", "properties": {"ts": {"type": ["string"], "format": "date-time"}}}
        for transformer_class in (Transformer, SalesforceTransformer):
            with self.subTest(transformer=transformer_class.__name__):
                with self.assertRaises(Exception) as ctx:
                    transformer_class().transform({"ts": "not a date"}, schema)
                self.assertEqual(type(ctx.exception).__name__, "SchemaMismatch")


class TestStateWriteInterval(unittest.TestCase):
    CATALOG_ENTRY = {
        "stream": "Account",
        "tap_stream_id": "Account",
        "schema": {"type": "object", "properties": {
            "Id": {"type": "string"},
            "SystemModstamp": {"type": "string", "format": "date-time"}}},
        "metadata": [{"breadcrumb": [], "metadata": {
            "replication-method": "INCREMENTAL",
            "replication-key": "SystemModstamp",
        }}],
    }

    @staticmethod
    def _records(count):
        return [{"Id": str(i), "SystemModstamp": _raw_ts(i)}
                for i in range(count)]

    def _sync(self, count, pk_chunking=False):
        state = build_state({}, {"streams": [self.CATALOG_ENTRY]})
        sf = Salesforce(default_start_date="2019-01-01T00:00:00Z", api_type="BULK")
        sf.pk_chunking = pk_chunking
        written = []
        with mock.patch("tap_salesforce.salesforce.Salesforce.query", return_value=self._records(count)), \
                mock.patch("singer.write_message"), \
                mock.patch("singer.write_state", side_effect=lambda s: written.append(
                    {k: v for k, v in s.get("bookmarks", {}).get("Account", {}).items()})):
            sync_records(sf, self.CATALOG_ENTRY, state, metrics.record_counter("Account"))
        return state, written

    def test_state_is_written_every_interval(self):
        state, written = self._sync(2 * STATE_WRITE_INTERVAL + 10)

        self.assertEqual(len(written), 2)
        # The state written after N records holds the bookmark of the Nth record
        self.assertEqual(written[0]["SystemModstamp"], _normalized_ts(STATE_WRITE_INTERVAL - 1))
        self.assertEqual(written[1]["SystemModstamp"], _normalized_ts(2 * STATE_WRITE_INTERVAL - 1))
        # The in-memory state holds the last record, for the write at the end of the stream
        self.assertEqual(state["bookmarks"]["Account"]["SystemModstamp"],
                         _normalized_ts(2 * STATE_WRITE_INTERVAL + 9))

    def test_no_state_is_written_below_the_interval(self):
        _, written = self._sync(STATE_WRITE_INTERVAL - 1)
        self.assertEqual(written, [])

    def test_pending_state_is_written_when_the_stream_fails(self):
        def failing_query(*_args):
            yield from self._records(3)
            raise RuntimeError("boom")

        state = build_state({}, {"streams": [self.CATALOG_ENTRY]})
        sf = Salesforce(default_start_date="2019-01-01T00:00:00Z", api_type="BULK")
        sf.pk_chunking = False
        with mock.patch("tap_salesforce.salesforce.Salesforce.query", side_effect=failing_query), \
                mock.patch("singer.write_message"), \
                mock.patch("singer.write_state") as write_state:
            with self.assertRaises(RuntimeError):
                sync_records(sf, self.CATALOG_ENTRY, state, metrics.record_counter("Account"))

        write_state.assert_called_once_with(state)
        self.assertEqual(state["bookmarks"]["Account"]["SystemModstamp"], _normalized_ts(2))

    def test_pk_chunking_keeps_highest_bookmark_seen(self):
        state, written = self._sync(STATE_WRITE_INTERVAL + 5, pk_chunking=True)

        self.assertEqual(len(written), 1)
        self.assertEqual(written[0]["JobHighestBookmarkSeen"],
                         _normalized_ts(STATE_WRITE_INTERVAL - 1))
        self.assertEqual(state["bookmarks"]["Account"]["SystemModstamp"],
                         _normalized_ts(STATE_WRITE_INTERVAL + 4))


if __name__ == "__main__":
    unittest.main()
