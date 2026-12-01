import contextlib
import io
import json
import os
import subprocess
import sys
import textwrap
import threading
import time
import unittest
from unittest import mock

import singer.utils as singer_utils
import backoff
from singer import metadata
import backoff._sync
import requests
import requests.adapters

from tap_salesforce import Salesforce, bulk_jobs_to_prefetch, do_sync
from tap_salesforce.salesforce.bulk import Bulk
from tap_salesforce.salesforce import bulk_prefetch
from tap_salesforce.salesforce.exceptions import (
    TapSalesforceException, TapSalesforceQuotaExceededException, TapSalesforcePrefetchStopped)

BUILD_SECONDS = 0.3
READ_SECONDS = 0.3


def make_entry(name, selected=True, replication_key=None):
    properties = {'Id': {'type': 'string'}}
    top_level = {'selected': selected, 'table-key-properties': ['Id']}
    if replication_key:
        properties[replication_key] = {'type': ['null', 'string'], 'format': 'date-time'}
        top_level['replication-key'] = replication_key
    return {
        'stream': name,
        'tap_stream_id': name,
        'schema': {'type': 'object', 'properties': properties},
        'metadata': [{'breadcrumb': (), 'metadata': top_level}],
    }


class FakeBulkServer:
    """Stands in for the Bulk API: a batch is built BUILD_SECONDS after its job is created.
    `events` records the order of job creation and of the reads of each stream. With
    `empty=True` every result is empty."""

    def __init__(self, empty=False):
        self.lock = threading.Lock()
        self.empty = empty
        self.created = []
        self.created_at = {}
        self.created_wall_time = {}
        self.closed = []
        self.events = []

    def create_job(self, catalog_entry, pk_chunking=False):
        with self.lock:
            self.created.append(catalog_entry['stream'])
            self.events.append(('create', catalog_entry['stream']))
            job_id = 'job-' + catalog_entry['stream']
            self.created_at[job_id] = time.monotonic()
            self.created_wall_time[catalog_entry['stream']] = singer_utils.now()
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
        replication_key = metadata.to_map(catalog_entry['metadata'])[()].get('replication-key')
        for i in range(0 if self.empty else 3):
            record = {'Id': '{}-{}'.format(catalog_entry['stream'], i)}
            if replication_key:
                record[replication_key] = '2021-03-0{}T10:11:12.000000Z'.format(i + 1)
            yield record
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


def final_bookmarks(messages):
    return [m['value']['bookmarks'] for m in messages
            if m['type'] == 'STATE' and 'bookmarks' in m['value']][-1]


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
        # pylint: disable=protected-access
        for value, expected in [(None, 3), ('', 3), (0, 0), ('3', 3), (' 3 ', 3), ('+4', 4),
                                (10, 10), (4.0, 4)]:
            self.assertEqual(Salesforce._parse_bulk_prefetch_streams(value), expected)
        for value in (-1, 11, 'many', 1.5e100, float('inf'), float('nan'),
                      -0.5, 10.9, 3.5, '3.5', '3.0', '1_0', '\u0663', True, [3]):
            with self.assertRaises(TapSalesforceException, msg=repr(value)):
                Salesforce._parse_bulk_prefetch_streams(value)

    def test_empty_prefetched_result_does_not_move_bookmark_past_the_submission(self):
        """A prefetched export is a snapshot of the moment its job was submitted. A record that
        changes while an earlier stream is being read is not in it, so the bookmark of an empty
        result must not be the (later) time the stream is consumed."""
        streams = [make_entry('S0', replication_key='SystemModstamp'),
                   make_entry('S1', replication_key='SystemModstamp')]
        server = FakeBulkServer(empty=True)
        messages = run_sync(streams, server, bulk_prefetch_streams=1)
        bookmarks = final_bookmarks(messages)

        for stream in ('S0', 'S1'):
            bookmark = singer_utils.strptime_with_tz(bookmarks[stream]['SystemModstamp'])
            self.assertLessEqual(bookmark, server.created_wall_time[stream], msg=stream)
        # S1 was consumed READ_SECONDS or more after it was submitted
        self.assertGreaterEqual(
            server.events.index(('read_start', 'S1')), server.events.index(('create', 'S1')) + 1)

    def test_bookmark_without_prefetch_is_unchanged(self):
        server = FakeBulkServer(empty=True)
        before = singer_utils.now()
        messages = run_sync([make_entry('S0', replication_key='SystemModstamp')], server,
                            bulk_prefetch_streams=0)
        bookmarks = final_bookmarks(messages)
        bookmark = singer_utils.strptime_with_tz(bookmarks['S0']['SystemModstamp'])
        self.assertGreaterEqual(bookmark, before)
        self.assertLessEqual(bookmark, server.created_wall_time['S0'])

    def test_prefetch_gives_up_after_the_wait_limit(self):
        server = FakeBulkServer()
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        with contextlib.ExitStack() as stack:
            for patch in bulk_patches(server):
                stack.enter_context(patch)
            stack.enter_context(mock.patch(
                'tap_salesforce.salesforce.Bulk._get_batch', return_value={'state': 'InProgress'}))
            stack.enter_context(mock.patch.object(bulk_prefetch, 'MAX_PREFETCH_WAIT_SECONDS', 0.2))
            try:
                sf.prefetch_bulk_jobs(self.streams[:1], {})
                self.assertIsNone(sf.take_prefetched_bulk_job('S0'))
                self.assertIsNone(sf.prefetched_submission_time('S0'))
            finally:
                sf.close()

    def test_close_does_not_keep_the_process_alive_for_requests_in_flight(self):
        """A request that is still in flight when the tap stops must not hold the process: close()
        waits a bounded time for it and the interpreter does not wait for the prefetch workers."""
        in_flight_seconds = 20
        script = textwrap.dedent('''
            import time
            from tap_salesforce.salesforce.bulk_prefetch import BulkPrefetcher

            class SlowBulk:
                def check_bulk_quota_usage(self):
                    time.sleep({seconds})

            prefetcher = BulkPrefetcher(SlowBulk())
            prefetcher.prefetch({{'stream': 'S0'}}, '2020-01-01T00:00:00Z')
            time.sleep(0.5)  # let the worker start its request
            started = time.monotonic()
            prefetcher.close()
            print('close_seconds=%.2f' % (time.monotonic() - started), flush=True)
        ''').format(seconds=in_flight_seconds)
        root = os.path.join(os.path.dirname(__file__), '..', '..')
        started = time.monotonic()
        result = subprocess.run([sys.executable, '-W', 'ignore', '-c', script], cwd=root,
                                capture_output=True, text=True, timeout=in_flight_seconds * 3,
                                check=True)
        elapsed = time.monotonic() - started

        close_seconds = float(result.stdout.split('close_seconds=')[1].split()[0])
        self.assertLess(close_seconds, bulk_prefetch.SHUTDOWN_TIMEOUT + 2)
        self.assertLess(elapsed, in_flight_seconds - 5, msg='process waited for the in-flight request')

    def test_close_waits_for_requests_that_end_soon_and_starts_no_new_ones(self):
        calls = []

        class Bulk:
            def check_bulk_quota_usage(self):
                calls.append('quota')
                time.sleep(0.5)

            def submit_query_job(self, *_):
                calls.append('submit')
                return 'job', 'batch'

            def _get_batch(self, *_):
                calls.append('poll')
                return {'state': 'Completed'}

        prefetcher = bulk_prefetch.BulkPrefetcher(Bulk())
        prefetcher.prefetch(make_entry('S0'), '2020-01-01T00:00:00Z')
        time.sleep(0.2)  # the quota request is in flight
        prefetcher.close()

        self.assertEqual(calls, ['quota'])
        self.assertFalse(any(worker.is_alive() for worker in prefetcher._workers))

    def test_requests_of_a_closing_prefetcher_are_not_retried(self):
        # pylint: disable=protected-access
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        sf.session = mock.MagicMock()
        gate = bulk_prefetch.RequestGate()

        def fail_while_closing(*_, **__):
            gate.close()  # the prefetcher closes while this request is in flight
            raise requests.exceptions.ConnectionError('down')

        sf.session.get.side_effect = fail_while_closing

        def request_on_worker_thread():
            bulk_prefetch._worker_state.gate = gate
            with self.assertRaises(requests.exceptions.ConnectionError):
                sf._make_request('GET', 'https://example.invalid/limits')

        worker = threading.Thread(target=request_on_worker_thread)
        worker.start()
        worker.join(10)

        self.assertFalse(worker.is_alive())
        self.assertEqual(sf.session.get.call_count, 1)

    def test_a_retry_that_was_waiting_in_backoff_sends_no_request_after_shutdown(self):
        # pylint: disable=protected-access
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        sf.session = mock.MagicMock()
        sf.session.get.side_effect = requests.exceptions.ConnectionError('down')
        gate = bulk_prefetch.RequestGate()

        def backoff_pause(_seconds):
            gate.close()  # the prefetcher closes while the retry is waiting

        def request_on_worker_thread():
            bulk_prefetch._worker_state.gate = gate
            with self.assertRaises(TapSalesforcePrefetchStopped):
                sf._make_request('GET', 'https://example.invalid/limits')

        with mock.patch.object(backoff._sync.time, 'sleep', side_effect=backoff_pause):
            worker = threading.Thread(target=request_on_worker_thread)
            worker.start()
            worker.join(10)

        self.assertFalse(worker.is_alive())
        self.assertEqual(sf.session.get.call_count, 1)

    def test_no_request_is_started_after_close(self):
        """A job creation that finishes after close() returns must not be followed by the batch
        and close-job requests."""
        # pylint: disable=protected-access
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        sf.instance_url = 'https://example.invalid'
        sf.access_token = 'token'
        in_flight, release = threading.Event(), threading.Event()
        response = mock.MagicMock(status_code=200, headers={})
        response.json.return_value = {'id': 'job1'}

        def post(*_, **__):
            in_flight.set()
            release.wait(10)
            return response

        sf.session = mock.MagicMock()
        sf.session.post.side_effect = post
        with mock.patch('tap_salesforce.salesforce.Bulk.check_bulk_quota_usage'), \
                mock.patch.object(sf, '_build_query_string', return_value='SELECT Id FROM S0'), \
                mock.patch.object(bulk_prefetch, 'SHUTDOWN_TIMEOUT', 0.2):
            sf.prefetch_bulk_jobs([make_entry('S0')], {})
            self.assertTrue(in_flight.wait(5))
            sf.close()  # returns while the job creation is still in flight
            release.set()
            for worker in list(sf.bulk_prefetcher._workers):
                worker.join(5)

        self.assertEqual(sf.session.post.call_count, 1)  # only the job creation


    def test_a_request_paused_before_it_is_sent_is_not_sent_after_close(self):
        """A worker can be paused between the shutdown check in _make_request and the moment the
        request is handed to the connection (here: while the request is prepared). If close()
        returns meanwhile, the request must not be sent when the worker resumes."""
        # pylint: disable=protected-access
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        gate = bulk_prefetch.RequestGate()
        paused, resume = threading.Event(), threading.Event()
        outcome = []

        def pause_before_send(*args, **kwargs):
            paused.set()
            resume.wait(10)
            return {}

        def request_on_worker_thread():
            bulk_prefetch._worker_state.gate = gate
            try:
                sf._make_request('GET', 'https://example.invalid/limits')
                outcome.append('sent')
            except TapSalesforcePrefetchStopped:
                outcome.append('refused')

        with mock.patch.object(requests.adapters.HTTPAdapter, 'send') as connection_send, \
                mock.patch.object(requests.Session, 'merge_environment_settings',
                                  side_effect=pause_before_send):
            worker = threading.Thread(target=request_on_worker_thread)
            worker.start()
            self.assertTrue(paused.wait(5))  # past the check in _make_request, before the send
            gate.close()  # what close() does; it then returns
            resume.set()
            worker.join(10)

        self.assertEqual(outcome, ['refused'])
        connection_send.assert_not_called()

    def test_the_gate_only_affects_prefetch_threads(self):
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        response = requests.Response()
        response.status_code = 200
        with mock.patch.object(requests.adapters.HTTPAdapter, 'send',
                               return_value=response) as send:
            sf._make_request('GET', 'https://example.invalid/limits')  # pylint: disable=protected-access
        send.assert_called_once()

    def test_warning_names_the_stage_where_a_job_was_left(self):
        # pylint: disable=protected-access
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        client = Bulk(sf)
        stopped = TapSalesforcePrefetchStopped('stopping')
        entry = make_entry('S0')

        with mock.patch.object(client, '_create_job', return_value='job1'), \
                mock.patch.object(client, '_add_batch', side_effect=stopped):
            with self.assertLogs(level='WARNING') as logs, \
                    self.assertRaises(TapSalesforcePrefetchStopped):
                client.submit_query_job(entry, '2020-01-01T00:00:00Z')
        self.assertIn('no batch was added', logs.output[0])

        with mock.patch.object(client, '_create_job', return_value='job1'), \
                mock.patch.object(client, '_add_batch', return_value='batch1'), \
                mock.patch.object(client, '_close_job', side_effect=stopped):
            with self.assertLogs(level='WARNING') as logs, \
                    self.assertRaises(TapSalesforcePrefetchStopped):
                client.submit_query_job(entry, '2020-01-01T00:00:00Z')
        self.assertIn('batch batch1 was added', logs.output[0])
        self.assertIn('was not closed', logs.output[0])
        self.assertNotIn('no batch', logs.output[0])

    def test_incremental_bookmark_with_records_is_the_last_record_with_or_without_prefetch(self):
        streams = [make_entry('S0', replication_key='SystemModstamp'),
                   make_entry('S1', replication_key='SystemModstamp')]
        results = {}
        for prefetch in (0, 1):
            messages = run_sync(streams, FakeBulkServer(), bulk_prefetch_streams=prefetch)
            results[prefetch] = final_bookmarks(messages)
        for stream in ('S0', 'S1'):
            self.assertEqual(results[1][stream]['SystemModstamp'], '2021-03-03T10:11:12.000000Z')
        self.assertEqual(results[0], results[1])

    def test_take_stops_waiting_for_a_prefetch_that_never_reports_back(self):
        class StuckBulk:
            def check_bulk_quota_usage(self):
                time.sleep(3)

        prefetcher = bulk_prefetch.BulkPrefetcher(StuckBulk())
        with mock.patch.object(bulk_prefetch, 'MAX_PREFETCH_WAIT_SECONDS', 0), \
                mock.patch.object(bulk_prefetch, 'TAKE_GRACE_SECONDS', 0.3):
            prefetcher.prefetch(make_entry('S0'), '2020-01-01T00:00:00Z')
            started = time.monotonic()
            self.assertIsNone(prefetcher.take('S0'))
            self.assertLess(time.monotonic() - started, 2)
        self.assertIsNone(prefetcher.submitted_at('S0'))
        prefetcher.close()

    def test_finished_workers_are_not_kept(self):
        server = FakeBulkServer()
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=3)
        with contextlib.ExitStack() as stack:
            for patch in bulk_patches(server):
                stack.enter_context(patch)
            sf.prefetch_bulk_jobs(self.streams, {})
            for stream in ('S0', 'S1', 'S2', 'S3'):
                self.assertIsNotNone(sf.take_prefetched_bulk_job(stream))
            time.sleep(0.2)
            self.assertEqual(len(sf.bulk_prefetcher._workers), 0)  # pylint: disable=protected-access
            sf.close()

    def test_no_request_is_sent_after_close_returns_under_load(self):
        """Many prefetches polling while close() is called at an arbitrary moment: once close()
        has returned, the number of requests that reached the connection no longer changes."""
        # pylint: disable=protected-access
        sent = []
        response = requests.Response()
        response.status_code = 200
        response._content = b'{"id": "job1", "state": "InProgress"}'  # pylint: disable=protected-access

        def connection_send(*_, **__):
            sent.append(time.monotonic())
            time.sleep(0.01)
            return response

        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=10)
        sf.instance_url = 'https://example.invalid'
        sf.access_token = 'token'
        entries = [make_entry('S{}'.format(i)) for i in range(11)]
        with mock.patch.object(requests.adapters.HTTPAdapter, 'send', side_effect=connection_send), \
                mock.patch.object(sf, '_build_query_string', return_value='SELECT Id FROM S'), \
                mock.patch('tap_salesforce.salesforce.Bulk.check_bulk_quota_usage'), \
                mock.patch('tap_salesforce.salesforce.bulk.BATCH_STATUS_POLLING_SLEEP', 0.01), \
                mock.patch('tap_salesforce.salesforce.Bulk._add_batch', return_value='batch'), \
                mock.patch('tap_salesforce.salesforce.Bulk._close_job'):
            sf.prefetch_bulk_jobs(entries, {})
            time.sleep(0.3)
            sf.close()
            sent_when_closed = len(sent)
            time.sleep(0.5)
        self.assertGreater(sent_when_closed, 0)
        self.assertEqual(len(sent), sent_when_closed)
