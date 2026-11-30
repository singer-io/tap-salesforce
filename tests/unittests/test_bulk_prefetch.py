import contextlib
import io
import json
import threading
import time
import unittest
from unittest import mock

from tap_salesforce import Salesforce, bulk_jobs_to_prefetch, do_sync
from tap_salesforce.salesforce.exceptions import TapSalesforceException

BUILD_SECONDS = 0.3
READ_SECONDS = 0.3


def make_entry(name, selected=True):
    return {
        'stream': name,
        'tap_stream_id': name,
        'schema': {'type': 'object', 'properties': {'Id': {'type': 'string'}}},
        'metadata': [{'breadcrumb': (), 'metadata': {'selected': selected,
                                                     'table-key-properties': ['Id']}}],
    }


class FakeBulkServer:
    """Stands in for the Bulk API: a batch is built BUILD_SECONDS after its job is created."""

    def __init__(self):
        self.lock = threading.Lock()
        self.created = []
        self.created_at = {}
        self.closed = []

    def create_job(self, catalog_entry, pk_chunking=False):
        with self.lock:
            self.created.append(catalog_entry['stream'])
            job_id = 'job-' + catalog_entry['stream']
            self.created_at[job_id] = time.monotonic()
        return job_id

    def add_batch(self, catalog_entry, job_id, start_date, **_):
        return 'batch-' + job_id

    def close_job(self, job_id):
        self.closed.append(job_id)

    def get_batch(self, job_id, batch_id):
        built = time.monotonic() - self.created_at[job_id] >= BUILD_SECONDS
        return {'state': 'Completed' if built else 'InProgress'}

    def get_batch_results(self, job_id, batch_id, catalog_entry):
        time.sleep(READ_SECONDS)
        for i in range(3):
            yield {'Id': '{}-{}'.format(catalog_entry['stream'], i)}


def run_sync(streams, server, create_job=None, **sf_kwargs):
    sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK', **sf_kwargs)
    patches = [
        mock.patch('tap_salesforce.salesforce.Bulk.check_bulk_quota_usage'),
        mock.patch('tap_salesforce.salesforce.Bulk._create_job', side_effect=create_job or server.create_job),
        mock.patch('tap_salesforce.salesforce.Bulk._add_batch', side_effect=server.add_batch),
        mock.patch('tap_salesforce.salesforce.Bulk._close_job', side_effect=server.close_job),
        mock.patch('tap_salesforce.salesforce.Bulk._get_batch', side_effect=server.get_batch),
        mock.patch('tap_salesforce.salesforce.Bulk.get_batch_results', side_effect=server.get_batch_results),
        mock.patch('tap_salesforce.salesforce.bulk.BATCH_STATUS_POLLING_SLEEP', 0.05),
    ]
    out = io.StringIO()
    start = time.monotonic()
    with contextlib.ExitStack() as stack:
        for patch in patches:
            stack.enter_context(patch)
        stack.enter_context(contextlib.redirect_stdout(out))
        try:
            do_sync(sf, {'streams': streams}, {})
        finally:
            sf.close()
    elapsed = time.monotonic() - start
    messages = [json.loads(line) for line in out.getvalue().splitlines() if line.startswith('{')]
    records = [(m['stream'], m['record']['Id']) for m in messages if m['type'] == 'RECORD']
    return records, elapsed


class TestBulkPrefetch(unittest.TestCase):

    def setUp(self):
        self.streams = [make_entry('S{}'.format(i)) for i in range(4)]

    def test_prefetch_overlaps_waiting_and_keeps_output(self):
        serial_records, serial_time = run_sync(self.streams, FakeBulkServer())
        server = FakeBulkServer()
        records, prefetch_time = run_sync(self.streams, server, bulk_prefetch_streams=3)

        self.assertEqual(records, serial_records)
        self.assertEqual(len(records), 12)
        self.assertEqual(server.created, ['S0', 'S1', 'S2', 'S3'])
        self.assertEqual(len(server.closed), 4)
        # serial: 4 * (build + read); prefetch: the builds overlap the reads
        self.assertLess(prefetch_time, serial_time - 2 * BUILD_SECONDS)

    def test_default_is_off(self):
        server = FakeBulkServer()
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        sf.prefetch_bulk_jobs(self.streams, {})
        self.assertIsNone(sf.bulk_prefetcher)
        self.assertEqual(server.created, [])

    def test_only_a_window_of_jobs_is_submitted(self):
        server = FakeBulkServer()
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=2)
        with mock.patch('tap_salesforce.salesforce.Bulk.check_bulk_quota_usage'), \
                mock.patch('tap_salesforce.salesforce.Bulk._create_job', side_effect=server.create_job), \
                mock.patch('tap_salesforce.salesforce.Bulk._add_batch', side_effect=server.add_batch), \
                mock.patch('tap_salesforce.salesforce.Bulk._close_job', side_effect=server.close_job), \
                mock.patch('tap_salesforce.salesforce.Bulk._get_batch', side_effect=server.get_batch):
            try:
                sf.prefetch_bulk_jobs(self.streams, {})
                sf.prefetch_bulk_jobs(self.streams, {})  # asking again does not resubmit
                time.sleep(0.2)
                self.assertCountEqual(server.created, ['S0', 'S1', 'S2'])
            finally:
                sf.close()

    def test_skips_unselected_blacklisted_and_resuming_streams(self):
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        entries = [make_entry('A', selected=False), make_entry('Vote'), make_entry('B'),
                   make_entry('C'), make_entry('D')]
        self.assertIn('Vote', sf.get_blacklisted_objects())
        state = {'bookmarks': {'C': {'JobID': 'j', 'BatchIDs': ['b']}}}
        self.assertEqual([e['stream'] for e in bulk_jobs_to_prefetch(sf, entries, state)], ['B', 'D'])

    def test_failed_prefetch_is_not_fatal(self):
        server = FakeBulkServer()
        calls = []

        def flaky_create_job(catalog_entry, pk_chunking=False):
            calls.append(catalog_entry['stream'])
            if len(calls) == 1:
                raise RuntimeError('boom')
            return server.create_job(catalog_entry)

        records, _ = run_sync(self.streams[:2], server, create_job=flaky_create_job,
                              bulk_prefetch_streams=1)
        self.assertEqual(len(records), 6)
        # S0 was submitted again by its own turn after the failed early attempt
        self.assertEqual(calls.count('S0'), 2)

    def test_job_without_batch_is_closed(self):
        server = FakeBulkServer()

        def failing_add_batch(*_, **__):
            raise RuntimeError('no batch')

        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        with mock.patch('tap_salesforce.salesforce.Bulk.check_bulk_quota_usage'), \
                mock.patch('tap_salesforce.salesforce.Bulk._create_job', side_effect=server.create_job), \
                mock.patch('tap_salesforce.salesforce.Bulk._add_batch', side_effect=failing_add_batch), \
                mock.patch('tap_salesforce.salesforce.Bulk._close_job', side_effect=server.close_job):
            try:
                sf.prefetch_bulk_jobs(self.streams[:1], {})
                self.assertIsNone(sf.take_prefetched_bulk_job('S0'))
                self.assertEqual(server.closed, ['job-S0'])
            finally:
                sf.close()

    def test_rest_api_ignores_prefetch(self):
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='REST',
                        bulk_prefetch_streams=3)
        sf.prefetch_bulk_jobs(self.streams, {})
        self.assertIsNone(sf.bulk_prefetcher)

    def test_setting_validation(self):
        for value, expected in [(None, 0), ('', 0), (0, 0), ('3', 3), (10, 10)]:
            self.assertEqual(Salesforce._parse_bulk_prefetch_streams(value), expected)
        for value in (-1, 11, 'many', 1.5e100):
            with self.assertRaises(TapSalesforceException):
                Salesforce._parse_bulk_prefetch_streams(value)
