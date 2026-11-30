import contextlib
import io
import json
import threading
import time
import unittest
from unittest import mock

from tap_salesforce import Salesforce, bulk_jobs_to_prefetch, do_sync
from tap_salesforce.salesforce.exceptions import (
    TapSalesforceException, TapSalesforceQuotaExceededException)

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
    """Stands in for the Bulk API: a batch is built BUILD_SECONDS after its job is created.
    `events` records the order of job creation and of the reads of each stream."""

    def __init__(self):
        self.lock = threading.Lock()
        self.created = []
        self.created_at = {}
        self.closed = []
        self.events = []

    def create_job(self, catalog_entry, pk_chunking=False):
        with self.lock:
            self.created.append(catalog_entry['stream'])
            self.events.append(('create', catalog_entry['stream']))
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
        self.events.append(('read_start', catalog_entry['stream']))
        time.sleep(READ_SECONDS)
        for i in range(3):
            yield {'Id': '{}-{}'.format(catalog_entry['stream'], i)}
        self.events.append(('read_end', catalog_entry['stream']))


def bulk_patches(server, create_job=None):
    return [
        mock.patch('tap_salesforce.salesforce.Bulk.check_bulk_quota_usage'),
        mock.patch('tap_salesforce.salesforce.Bulk._create_job', side_effect=create_job or server.create_job),
        mock.patch('tap_salesforce.salesforce.Bulk._add_batch', side_effect=server.add_batch),
        mock.patch('tap_salesforce.salesforce.Bulk._close_job', side_effect=server.close_job),
        mock.patch('tap_salesforce.salesforce.Bulk._get_batch', side_effect=server.get_batch),
        mock.patch('tap_salesforce.salesforce.Bulk.get_batch_results', side_effect=server.get_batch_results),
        mock.patch('tap_salesforce.salesforce.bulk.BATCH_STATUS_POLLING_SLEEP', 0.05),
    ]


def run_sync(streams, server, create_job=None, **sf_kwargs):
    sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK', **sf_kwargs)
    out = io.StringIO()
    with contextlib.ExitStack() as stack:
        for patch in bulk_patches(server, create_job):
            stack.enter_context(patch)
        stack.enter_context(contextlib.redirect_stdout(out))
        try:
            do_sync(sf, {'streams': streams}, {})
        finally:
            sf.close()
    messages = [json.loads(line) for line in out.getvalue().splitlines() if line.startswith('{')]
    for message in messages:
        # timestamps differ between runs
        message.pop('version', None)
        message.pop('time_extracted', None)
    return messages


def records_of(messages):
    return [(m['stream'], m['record']['Id']) for m in messages if m['type'] == 'RECORD']


class TestBulkPrefetch(unittest.TestCase):

    def setUp(self):
        self.streams = [make_entry('S{}'.format(i)) for i in range(4)]

    def test_prefetch_overlaps_waiting_and_keeps_output(self):
        serial_server = FakeBulkServer()
        serial = run_sync(self.streams, serial_server, bulk_prefetch_streams=0)
        server = FakeBulkServer()
        prefetched = run_sync(self.streams, server, bulk_prefetch_streams=3)

        # same messages, in the same order, with the same number of jobs
        self.assertEqual(prefetched, serial)
        self.assertEqual(len(records_of(prefetched)), 12)
        self.assertEqual(sorted(server.created), ['S0', 'S1', 'S2', 'S3'])
        self.assertEqual(len(server.closed), 4)
        # streams are still read one at a time, in catalog order
        reads = [event for event in server.events if event[0] != 'create']
        self.assertEqual(reads, [(kind, 'S{}'.format(i)) for i in range(4)
                                 for kind in ('read_start', 'read_end')])
        # the jobs of the following streams were submitted while S0 was being read
        end_of_first_read = server.events.index(('read_end', 'S0'))
        for stream in ('S1', 'S2', 'S3'):
            self.assertLess(server.events.index(('create', stream)), end_of_first_read)
        # without prefetch, a job is only submitted once the previous stream is read
        self.assertGreater(serial_server.events.index(('create', 'S1')),
                           serial_server.events.index(('read_end', 'S0')))

    def test_default_is_three_and_zero_turns_it_off(self):
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        self.assertEqual(sf.bulk_prefetch_streams, 3)

        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=0)
        sf.prefetch_bulk_jobs(self.streams, {})
        self.assertIsNone(sf.bulk_prefetcher)

    def test_only_a_window_of_jobs_is_submitted(self):
        server = FakeBulkServer()
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=2)
        with contextlib.ExitStack() as stack:
            for patch in bulk_patches(server):
                stack.enter_context(patch)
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
            if catalog_entry['stream'] == 'S0' and calls.count('S0') == 1:
                raise RuntimeError('boom')
            return server.create_job(catalog_entry)

        messages = run_sync(self.streams[:2], server, create_job=flaky_create_job,
                            bulk_prefetch_streams=1)
        self.assertEqual(len(records_of(messages)), 6)
        # S0 was submitted again by its own turn after the failed early attempt
        self.assertEqual(calls.count('S0'), 2)

    def test_failed_batch_raises_like_without_prefetch(self):
        failed = {'state': 'Failed', 'stateMessage': 'InvalidBatch : bad query'}
        for prefetch in (0, 2):
            with self.subTest(bulk_prefetch_streams=prefetch):
                server = FakeBulkServer()
                with mock.patch.object(server, 'get_batch', return_value=failed):
                    with self.assertRaisesRegex(Exception, 'InvalidBatch'):
                        run_sync(self.streams[:2], server, bulk_prefetch_streams=prefetch)

    def test_quota_exceeded_still_stops_the_sync(self):
        server = FakeBulkServer()
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=2)
        with contextlib.ExitStack() as stack:
            for patch in bulk_patches(server):
                stack.enter_context(patch)
            stack.enter_context(mock.patch(
                'tap_salesforce.salesforce.Bulk.check_bulk_quota_usage',
                side_effect=TapSalesforceQuotaExceededException('quota')))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            try:
                # sync_stream re-raises every error as a plain Exception
                with self.assertRaisesRegex(Exception, 'quota'):
                    do_sync(sf, {'streams': self.streams}, {})
            finally:
                sf.close()
        self.assertEqual(server.created, [])

    def test_close_is_idempotent_and_drops_unused_jobs(self):
        server = FakeBulkServer()
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        with contextlib.ExitStack() as stack:
            for patch in bulk_patches(server):
                stack.enter_context(patch)
            sf.prefetch_bulk_jobs(self.streams, {})
            sf.close()
            sf.close()
        self.assertFalse(sf.bulk_prefetcher._thread.is_alive())

    def test_rest_api_ignores_prefetch(self):
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='REST',
                        bulk_prefetch_streams=3)
        sf.prefetch_bulk_jobs(self.streams, {})
        self.assertIsNone(sf.bulk_prefetcher)

    def test_setting_validation(self):
        for value, expected in [(None, 3), ('', 3), (0, 0), ('3', 3), (10, 10)]:
            self.assertEqual(Salesforce._parse_bulk_prefetch_streams(value), expected)
        for value in (-1, 11, 'many', 1.5e100, float('inf')):
            with self.assertRaises(TapSalesforceException):
                Salesforce._parse_bulk_prefetch_streams(value)  # pylint: disable=protected-access
