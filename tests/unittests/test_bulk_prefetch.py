import contextlib
import io
import json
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
    TapSalesforceException, TapSalesforceQuotaExceededException, TapSalesforcePrefetchStopped,
    TapSalesforceSubmissionUnknown)

BUILD_SECONDS = 0.3
READ_SECONDS = 0.3


def wait_until(condition, timeout=10):
    deadline = time.monotonic() + timeout
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert condition(), 'condition not met within {} s'.format(timeout)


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


def bulk_patches(server, create_job=None, quota_check=None):
    return [
        mock.patch('tap_salesforce.salesforce.Bulk.check_bulk_quota_usage', side_effect=quota_check),
        mock.patch('tap_salesforce.salesforce.Bulk._create_job', side_effect=create_job or server.create_job),
        mock.patch('tap_salesforce.salesforce.Bulk._add_batch', side_effect=server.add_batch),
        mock.patch('tap_salesforce.salesforce.Bulk._close_job', side_effect=server.close_job),
        mock.patch('tap_salesforce.salesforce.Bulk._get_batch', side_effect=server.get_batch),
        mock.patch('tap_salesforce.salesforce.Bulk.get_batch_results', side_effect=server.get_batch_results),
        mock.patch('tap_salesforce.salesforce.bulk.BATCH_STATUS_POLLING_SLEEP', 0.05),
    ]


def run_sync(streams, server, create_job=None, state=None, quota_check=None, **sf_kwargs):
    sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK', **sf_kwargs)
    out = io.StringIO()
    with contextlib.ExitStack() as stack:
        for patch in bulk_patches(server, create_job, quota_check):
            stack.enter_context(patch)
        stack.enter_context(contextlib.redirect_stdout(out))
        try:
            do_sync(sf, {'streams': streams}, state or {})
        finally:
            sf.close()
    messages = [json.loads(line) for line in out.getvalue().splitlines() if line.startswith('{')]
    for message in messages:
        # timestamps differ between runs
        message.pop('version', None)
        message.pop('time_extracted', None)
    return messages


class SnapshotServer(FakeBulkServer):
    """A Bulk server whose result is a snapshot taken when the batch is added (the job is submitted),
    like the export of a real job: a record that appears later is not in it. """

    def __init__(self, data):
        super().__init__()
        self.data = data  # stream -> [{'Id': ..., 'SystemModstamp': ...}]
        self.snapshots = {}
        self.on_read = {}  # stream -> callable run when that stream starts to be read

    def add_batch(self, catalog_entry, job_id, start_date, **_):
        floor = singer_utils.strptime_with_tz(start_date)
        self.snapshots[job_id] = [
            dict(row) for row in self.data[catalog_entry['stream']]
            if singer_utils.strptime_with_tz(row['SystemModstamp']) >= floor]
        return 'batch-' + job_id

    def get_batch_results(self, job_id, batch_id, catalog_entry):
        stream = catalog_entry['stream']
        self.events.append(('read_start', stream))
        if stream in self.on_read:
            self.on_read[stream]()
        time.sleep(READ_SECONDS)
        yield from self.snapshots[job_id]
        self.events.append(('read_end', stream))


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
                wait_until(lambda: len(server.created) >= 3)
                time.sleep(0.2)  # long enough for an unwanted fourth job to show up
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

    def test_close_is_idempotent_and_stops_the_loop_thread(self):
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
        # S1 was submitted while S0 was still being read, so it was consumed well after its snapshot
        self.assertLess(
            server.events.index(('create', 'S1')), server.events.index(('read_end', 'S0')))

    def test_record_changed_while_an_earlier_stream_is_read_is_found_by_the_next_sync(self):
        """End to end: S1's export is empty (snapshot at submission), a record of S1 changes while
        S0 is being read, and S1 is read afterwards. The next sync, started from the bookmark of
        the first one, must emit that record."""
        streams = [make_entry('S0', replication_key='SystemModstamp'),
                   make_entry('S1', replication_key='SystemModstamp')]
        late_record = {}

        def run_two_syncs(**sync_kwargs):
            server = SnapshotServer({'S0': [], 'S1': []})
            late_record.clear()

            def change_s1_while_s0_is_read():
                late_record.update(Id='late', SystemModstamp=singer_utils.strftime(singer_utils.now()))
                server.data['S1'].append(dict(late_record))

            server.on_read['S0'] = change_s1_while_s0_is_read
            first = run_sync(streams, server, bulk_prefetch_streams=1)
            self.assertEqual(records_of(first), [])  # nothing was in the snapshots
            second_server = SnapshotServer(server.data)
            second = run_sync(streams, second_server, bulk_prefetch_streams=0,
                              state={'bookmarks': final_bookmarks(first)})
            return records_of(second)

        self.assertEqual(run_two_syncs(), [('S1', 'late')])

        # control: with the bookmark moved to the time S1 is read (what the cap prevents), the
        # record is lost for good - this is the defect the cap fixes
        with mock.patch.object(Salesforce, 'prefetched_submission_time', return_value=None):
            self.assertEqual(run_two_syncs(), [])

    def test_prefetch_that_fails_while_waiting_reuses_its_job(self):
        """A failure after the job was submitted must not leave that job abandoned and create a
        second one: the stream polls the job that exists."""
        server = FakeBulkServer()
        calls = []

        def get_batch_failing_once(job_id, batch_id):
            calls.append(job_id)
            if len(calls) == 1:
                raise RuntimeError('poll failed')
            return server.get_batch(job_id, batch_id)

        patches = bulk_patches(server)
        patches[4] = mock.patch('tap_salesforce.salesforce.Bulk._get_batch',
                                side_effect=get_batch_failing_once)
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        out = io.StringIO()
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            stack.enter_context(contextlib.redirect_stdout(out))
            # singer re-configures the root logger while records are counted, so assertLogs cannot
            # be used around a whole sync
            with mock.patch.object(bulk_prefetch.LOGGER, 'warning') as warning:
                try:
                    do_sync(sf, {'streams': self.streams[:1]}, {})
                finally:
                    sf.close()

        self.assertEqual(server.created, ['S0'])  # one job, no resubmission
        self.assertEqual(out.getvalue().count('"type": "RECORD"'), 3)
        self.assertTrue(any('polling it directly' in call.args[0] for call in warning.call_args_list))

    def test_export_is_reused_when_closing_its_job_failed(self):
        """The batch was added, closing the job failed (also the cleanup attempt): the export is
        being built, so the stream must poll it and not submit a second one."""
        server = FakeBulkServer()
        patches = bulk_patches(server)
        patches[3] = mock.patch('tap_salesforce.salesforce.Bulk._close_job',
                                side_effect=RuntimeError('close failed'))
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        out = io.StringIO()
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            stack.enter_context(contextlib.redirect_stdout(out))
            try:
                do_sync(sf, {'streams': self.streams[:1]}, {})
            finally:
                sf.close()

        self.assertEqual(server.created, ['S0'])  # one job, no second export
        self.assertEqual(out.getvalue().count('"type": "RECORD"'), 3)

    def test_no_second_export_while_the_submission_outcome_is_unknown(self):
        """take() gives up waiting while submit_query_job is still running (its batch may or may
        not exist yet): it must not let the stream submit a second export."""
        server = FakeBulkServer()
        release = threading.Event()
        batch_requested = threading.Event()

        def add_batch_blocked(catalog_entry, job_id, start_date, **_):
            batch_requested.set()
            release.wait(10)
            return server.add_batch(catalog_entry, job_id, start_date)

        patches = bulk_patches(server)
        patches[2] = mock.patch('tap_salesforce.salesforce.Bulk._add_batch',
                                side_effect=add_batch_blocked)
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            stack.enter_context(mock.patch.object(bulk_prefetch, 'MAX_PREFETCH_WAIT_SECONDS', 0))
            stack.enter_context(mock.patch.object(bulk_prefetch, 'TAKE_GRACE_SECONDS', 0.3))
            try:
                sf.prefetch_bulk_jobs(self.streams[:1], {})
                self.assertTrue(batch_requested.wait(5))
                with self.assertRaisesRegex(TapSalesforceException, 'not submitting a second'):
                    sf.take_prefetched_bulk_job('S0')
            finally:
                release.set()
                sf.close()
        self.assertEqual(server.created, ['S0'])  # the foreground did not create another job

    def test_snapshot_is_atomic_with_the_transitions_of_the_worker(self):
        """The race of the review: the taking thread read the ids, the worker then added the batch
        and finished, and the taking thread read "not running" - so it saw "finished without a
        batch" and submitted the export again. Forced here: the reader is paused each time it
        releases the lock, and the worker adds the batch and finishes during that pause. A
        snapshot made of two separate reads would see (no ids, not running); an atomic one sees
        the state of the moment it was taken."""
        # pylint: disable=protected-access
        submissions = bulk_prefetch._Submissions()
        submissions.start('S0')
        released_by_reader = threading.Event()

        class PauseAfterRelease:
            def __init__(self):
                self._lock = threading.Lock()

            def __enter__(self):
                self._lock.acquire()
                return self

            def __exit__(self, *_):
                self._lock.release()
                if threading.current_thread().name == 'reader':
                    released_by_reader.set()
                    time.sleep(0.4)  # the worker runs here

        submissions._lock = PauseAfterRelease()
        views = []
        reader = threading.Thread(target=lambda: views.append(submissions.snapshot('S0')),
                                  name='reader')
        reader.start()
        self.assertTrue(released_by_reader.wait(5))
        submissions.batch_added('S0', 'job', 'batch')  # the worker, while the reader is paused
        submissions.finish('S0')
        reader.join(5)

        self.assertEqual(views, [(None, True)])  # the state of the moment of the snapshot
        self.assertEqual(submissions.snapshot('S0'), (('job', 'batch'), False))

    def test_state_machine_of_a_submission(self):
        # pylint: disable=protected-access
        submissions = bulk_prefetch._Submissions()
        self.assertEqual(submissions.snapshot('S0'), (None, False))  # never started
        submissions.start('S0')
        self.assertEqual(submissions.snapshot('S0'), (None, True))  # running, outcome unknown
        submissions.batch_added('S0', 'job', 'batch')
        self.assertEqual(submissions.snapshot('S0'), (('job', 'batch'), True))  # ids are forgotten
        self.assertEqual(submissions.snapshot('S0'), (None, True))
        submissions.finish('S0')
        self.assertEqual(submissions.snapshot('S0'), (None, False))  # finished without a batch

    def test_take_takes_one_consistent_view_when_the_worker_finishes_during_it(self):
        """The interleaving of the review, forced: the worker completes its submission (batch
        added, finished) right after take() has looked at the ids. take() must not return None."""
        # pylint: disable=protected-access
        server = FakeBulkServer()
        release = threading.Event()
        batch_requested = threading.Event()

        def add_batch_blocked(catalog_entry, job_id, start_date, **_):
            batch_requested.set()
            release.wait(10)
            return server.add_batch(catalog_entry, job_id, start_date)

        patches = bulk_patches(server)
        patches[2] = mock.patch('tap_salesforce.salesforce.Bulk._add_batch',
                                side_effect=add_batch_blocked)
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            stack.enter_context(mock.patch.object(bulk_prefetch, 'MAX_PREFETCH_WAIT_SECONDS', 0))
            stack.enter_context(mock.patch.object(bulk_prefetch, 'TAKE_GRACE_SECONDS', 0.3))
            try:
                sf.prefetch_bulk_jobs(self.streams[:1], {})
                self.assertTrue(batch_requested.wait(5))
                submissions = sf.bulk_prefetcher._submissions
                real_snapshot = submissions.snapshot

                def snapshot_then_worker_finishes(stream):
                    # whatever take() reads, the worker finishes right after the read
                    view = real_snapshot(stream)
                    release.set()
                    for _ in range(100):  # wait until the worker has finished (bounded)
                        if real_snapshot.__self__._running.isdisjoint({stream}):
                            break
                        time.sleep(0.01)
                    return view

                with mock.patch.object(submissions, 'snapshot', snapshot_then_worker_finishes):
                    try:
                        outcome = sf.take_prefetched_bulk_job('S0')
                    except TapSalesforceException:
                        outcome = 'raised'
            finally:
                release.set()
                sf.close()
        self.assertIsNotNone(outcome)  # never None: that would submit the export again
        self.assertEqual(server.created, ['S0'])

    def test_quota_error_of_the_prefetch_is_not_swallowed(self):
        """The prefetch is the only quota check of a prefetched stream. When it finds the quota
        exceeded, the stream must stop, not submit a job without another check."""
        server = FakeBulkServer()
        quota_calls = []

        def quota_check(*_):
            quota_calls.append(threading.current_thread().name)
            raise TapSalesforceQuotaExceededException('quota used up')

        patches = bulk_patches(server, quota_check=quota_check)
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        out = io.StringIO()
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            stack.enter_context(contextlib.redirect_stdout(out))
            try:
                # sync_stream re-raises every error as a plain Exception
                with self.assertRaisesRegex(Exception, 'quota used up'):
                    do_sync(sf, {'streams': self.streams[:1]}, {})
            finally:
                sf.close()
        self.assertEqual(quota_calls, ['bulk-prefetch-http'])  # checked once, by the prefetch
        self.assertEqual(server.created, [])  # and no job was submitted afterwards
        self.assertEqual(out.getvalue().count('"type": "RECORD"'), 0)

    def test_job_is_closed_when_submitting_it_fails(self):
        # pylint: disable=protected-access
        client = Bulk(Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK'))
        entry = make_entry('S0')

        rejected = requests.exceptions.HTTPError(response=mock.Mock(status_code=400))
        with mock.patch.object(client, '_create_job', return_value='job1'), \
                mock.patch.object(client, '_add_batch', side_effect=rejected), \
                mock.patch.object(client, '_close_job') as close_job:
            with self.assertRaises(requests.exceptions.HTTPError):  # refused: nothing was created
                client.submit_query_job(entry, '2020-01-01T00:00:00Z')
        close_job.assert_called_once_with('job1')

        # a failing cleanup is only logged: the original error is the one raised
        with mock.patch.object(client, '_create_job', return_value='job2'), \
                mock.patch.object(client, '_add_batch',
                                  side_effect=requests.exceptions.HTTPError(
                                      response=mock.Mock(status_code=403))), \
                mock.patch.object(client, '_close_job', side_effect=ValueError('close failed')):
            with self.assertLogs(level='WARNING') as logs, \
                    self.assertRaises(requests.exceptions.HTTPError):
                client.submit_query_job(entry, '2020-01-01T00:00:00Z')
        self.assertTrue(any('could not close Bulk job job2' in line for line in logs.output))

    def test_unknown_outcome_of_adding_the_batch_is_not_resubmitted(self):
        """The answer to adding the batch was lost (connection error, timeout, 5xx, unreadable):
        the batch may exist, so the prefetch must not let the stream submit a second export. The
        job is still closed (best effort)."""
        # pylint: disable=protected-access
        for error in (requests.exceptions.ConnectionError('reset'), requests.exceptions.Timeout(),
                      requests.exceptions.HTTPError(response=mock.Mock(status_code=503)),
                      KeyError('batchInfo')):
            with self.subTest(error=type(error).__name__):
                server = FakeBulkServer()
                patches = bulk_patches(server)
                patches[2] = mock.patch('tap_salesforce.salesforce.Bulk._add_batch', side_effect=error)
                sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                                bulk_prefetch_streams=1)
                with contextlib.ExitStack() as stack:
                    for patch in patches:
                        stack.enter_context(patch)
                    try:
                        sf.prefetch_bulk_jobs(self.streams[:1], {})
                        with self.assertRaises(TapSalesforceSubmissionUnknown):
                            sf.take_prefetched_bulk_job('S0')
                    finally:
                        sf.close()
                self.assertEqual(server.created, ['S0'])  # no second job
                self.assertEqual(server.closed, ['job-S0'])

    def test_failed_prefetch_followed_by_resubmission_counts_the_job_once(self):
        server = FakeBulkServer()
        calls = []

        def create_job_failing_once(catalog_entry, pk_chunking=False):
            calls.append(catalog_entry['stream'])
            if len(calls) == 1:
                raise RuntimeError('boom')  # the prefetch fails before any job exists
            return server.create_job(catalog_entry)

        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=1)
        out = io.StringIO()
        with contextlib.ExitStack() as stack:
            for patch in bulk_patches(server, create_job_failing_once):
                stack.enter_context(patch)
            stack.enter_context(contextlib.redirect_stdout(out))
            try:
                do_sync(sf, {'streams': self.streams[:1]}, {})
            finally:
                sf.close()
        self.assertEqual(server.created, ['S0'])
        self.assertEqual(sf.jobs_submitted, 1)  # not 2: the failed prefetch gave its count back

    def test_unknown_submission_keeps_its_count_and_reports_the_answer(self):
        # pylint: disable=protected-access
        client = Bulk(Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK'))
        answer = requests.exceptions.HTTPError(
            response=mock.Mock(status_code=503, text='<error>Server busy</error>'))
        with mock.patch.object(client, '_create_job', return_value='job1'), \
                mock.patch.object(client, '_add_batch', side_effect=answer), \
                mock.patch.object(client, '_close_job'):
            with self.assertRaisesRegex(TapSalesforceSubmissionUnknown, 'Server busy'):
                client.submit_query_job(make_entry('S0'), '2020-01-01T00:00:00Z')

    def test_each_stream_checks_the_quota_once_with_or_without_prefetch(self):
        """A prefetched stream was already checked by the prefetch, so reading it must not make
        a second /limits request."""
        for prefetch in (0, 2):
            with self.subTest(bulk_prefetch_streams=prefetch):
                checks = []
                run_sync(self.streams, FakeBulkServer(), bulk_prefetch_streams=prefetch,
                         quota_check=lambda *args: checks.append(args))
                self.assertEqual(len(checks), len(self.streams))

    def test_prefetch_does_not_submit_past_the_per_run_quota(self):
        """quota_percent_per_run counts the jobs this run has started, also those not read yet,
        so the look-ahead stops submitting at the limit like the serial path does."""
        server = FakeBulkServer()
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK',
                        bulk_prefetch_streams=10, quota_percent_per_run=2)
        limits = mock.Mock()
        limits.json.return_value = {'DailyBulkApiBatches': {'Max': 100, 'Remaining': 100}}
        streams = [make_entry('S{}'.format(i)) for i in range(8)]
        patches = [p for p in bulk_patches(server)
                   if 'check_bulk_quota_usage' not in str(p.attribute)]  # use the real check
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            stack.enter_context(mock.patch.object(sf, '_make_request', return_value=limits))
            stack.enter_context(mock.patch.object(sf, '_get_standard_headers', return_value={}))
            sf.instance_url = 'https://example.invalid'
            try:
                sf.prefetch_bulk_jobs(streams, {})
                wait_until(lambda: len(server.created) >= 3)
                time.sleep(0.3)  # long enough for an unwanted fourth job to show up
                # max jobs per run = int(2% of 100) = 2; the check refuses when more than 2 were started
                self.assertEqual(len(server.created), 3)
                with self.assertRaisesRegex(TapSalesforceQuotaExceededException, 'allotted quota'):
                    sf.take_prefetched_bulk_job('S3')  # the first stream whose submission was refused
            finally:
                sf.close()

    def test_job_with_a_batch_is_closed_again_when_closing_it_failed(self):
        # pylint: disable=protected-access
        client = Bulk(Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK'))
        with mock.patch.object(client, '_create_job', return_value='job1'), \
                mock.patch.object(client, '_add_batch', return_value='batch1'), \
                mock.patch.object(client, '_close_job',
                                  side_effect=[RuntimeError('first close failed'), None]) as close_job:
            with self.assertRaisesRegex(RuntimeError, 'first close failed'):
                client.submit_query_job(make_entry('S0'), '2020-01-01T00:00:00Z')
        self.assertEqual(close_job.call_count, 2)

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
                # the job exists, so it is handed over to be polled instead of being resubmitted
                self.assertEqual(sf.take_prefetched_bulk_job('S0'), ('job-S0', 'batch-job-S0', None))
                self.assertIsNotNone(sf.prefetched_submission_time('S0'))  # same snapshot
                self.assertEqual(server.created, ['S0'])
            finally:
                sf.close()

    def test_requests_of_a_closing_prefetcher_are_not_retried(self):
        # pylint: disable=protected-access
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        sf.session = mock.MagicMock()
        gate = bulk_prefetch.RequestGate()

        def fail_while_closing(*_, **__):
            gate.close()  # the prefetcher closes while this request is in flight
            raise requests.exceptions.ConnectionError('down')

        sf.session.get.side_effect = fail_while_closing

        raised = []

        def request_on_worker_thread():
            bulk_prefetch._worker_state.gate = gate
            try:
                sf._make_request('GET', 'https://example.invalid/limits')
            except Exception as exception:  # pylint: disable=broad-except
                raised.append(exception)

        worker = threading.Thread(target=request_on_worker_thread)
        worker.start()
        worker.join(10)

        self.assertFalse(worker.is_alive())
        self.assertEqual([type(exception) for exception in raised],
                         [requests.exceptions.ConnectionError])
        self.assertEqual(sf.session.get.call_count, 1)

    def test_a_retry_that_was_waiting_in_backoff_sends_no_request_after_shutdown(self):
        # pylint: disable=protected-access
        sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')
        sf.session = mock.MagicMock()
        sf.session.get.side_effect = requests.exceptions.ConnectionError('down')
        gate = bulk_prefetch.RequestGate()

        def backoff_pause(_seconds):
            gate.close()  # the prefetcher closes while the retry is waiting

        raised = []

        def request_on_worker_thread():
            bulk_prefetch._worker_state.gate = gate
            try:
                sf._make_request('GET', 'https://example.invalid/limits')
            except Exception as exception:  # pylint: disable=broad-except
                raised.append(exception)

        with mock.patch.object(backoff._sync.time, 'sleep', side_effect=backoff_pause):
            worker = threading.Thread(target=request_on_worker_thread)
            worker.start()
            worker.join(10)

        self.assertFalse(worker.is_alive())
        self.assertEqual([type(exception) for exception in raised], [TapSalesforcePrefetchStopped])
        self.assertEqual(sf.session.get.call_count, 1)

    def test_steps_after_job_creation_are_refused_once_closed(self):
        """A job creation that finishes after close() returns must not be followed by the batch
        and close-job requests (they are new requests, and the gate is closed)."""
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
            sf.bulk_prefetcher._gate.drain(5)

        self.assertEqual(sf.session.post.call_count, 1)  # only the job creation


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
            sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')

            def check_bulk_quota_usage(self, *_):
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

    def test_close_drains_the_requests_in_flight_under_load(self):
        """Many prefetches polling while close() is called at an arbitrary moment. close() waits
        for the requests it had admitted (they end within SHUTDOWN_TIMEOUT here), so afterwards
        the number of requests that reached the connection no longer changes. This is a
        consequence of the drain, not a promise that nothing is sent after close()."""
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
            wait_until(lambda: len(sent) > 0)
            sf.close()
            sent_when_closed = len(sent)
            time.sleep(0.5)
        self.assertGreater(sent_when_closed, 0)
        self.assertEqual(len(sent), sent_when_closed)
