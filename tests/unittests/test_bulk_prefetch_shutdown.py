"""Shutdown contract of the Bulk job prefetcher (see the docstring of
tap_salesforce/salesforce/bulk_prefetch.py).

What close() guarantees, and what these tests pin down:

* once it has returned, no request is admitted any more (retries, the next step of an operation,
  polling are all refused);
* a request admitted before it is "in flight" until it returns - also when its worker is paused
  after admission - and close() waits a bounded time for it and reports it;
* a request that is still blocked cannot keep the process alive.

"No request reaches the network after close()" is deliberately NOT asserted: it cannot be
guaranteed for an admitted request whose thread is paused, so no test must rely on it.
"""
import os
import subprocess
import sys
import textwrap
import threading
import time
import unittest
from unittest import mock

import requests
import requests.adapters

from tap_salesforce import Salesforce
from tap_salesforce.salesforce import bulk_prefetch
from tap_salesforce.salesforce.exceptions import TapSalesforcePrefetchStopped

URL = 'https://example.invalid/limits'


def make_entry(name):
    return {
        'stream': name,
        'tap_stream_id': name,
        'schema': {'type': 'object', 'properties': {'Id': {'type': 'string'}}},
        'metadata': [{'breadcrumb': (), 'metadata': {'selected': True,
                                                     'table-key-properties': ['Id']}}],
    }


def ok_response():
    response = requests.Response()
    response.status_code = 200
    response._content = b'{}'  # pylint: disable=protected-access
    return response


class RequestingBulk:
    """A Bulk client whose quota check is one real prefetch request through the session, so the
    request goes through _make_request, the gate and the adapter."""

    def __init__(self, sf):
        self.sf = sf
        self.steps = []

    def check_bulk_quota_usage(self, *_):
        self.steps.append('quota')
        self.sf._make_request('GET', URL)  # pylint: disable=protected-access

    def submit_query_job(self, *_):
        self.steps.append('submit')
        return 'job', 'batch'

    def _get_batch(self, *_):
        self.steps.append('poll')
        return {'state': 'Completed'}


def new_sf():
    return Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')


class TestRequestGate(unittest.TestCase):

    def test_admitted_requests_are_counted_until_they_leave(self):
        gate = bulk_prefetch.RequestGate()
        gate.enter()
        gate.enter()
        self.assertEqual(gate.in_flight, 2)
        gate.leave()
        self.assertEqual(gate.in_flight, 1)
        with gate.request():
            self.assertEqual(gate.in_flight, 2)
        self.assertEqual(gate.in_flight, 1)

    def test_request_leaves_when_the_send_fails(self):
        gate = bulk_prefetch.RequestGate()
        with self.assertRaises(ValueError):
            with gate.request():
                raise ValueError('send failed')
        self.assertEqual(gate.in_flight, 0)

    def test_nothing_is_admitted_after_close_but_admitted_requests_stay_in_flight(self):
        gate = bulk_prefetch.RequestGate()
        gate.enter()
        gate.close()
        self.assertTrue(gate.closed)
        with self.assertRaises(TapSalesforcePrefetchStopped):
            gate.enter()
        self.assertEqual(gate.in_flight, 1)  # the refused request was not counted

    def test_drain_waits_for_admitted_requests_and_reports_what_is_left(self):
        gate = bulk_prefetch.RequestGate()
        gate.enter()
        gate.close()

        started = time.monotonic()
        self.assertEqual(gate.drain(0.2), 1)  # the admitted request does not finish
        self.assertGreaterEqual(time.monotonic() - started, 0.2)

        threading.Timer(0.1, gate.leave).start()
        started = time.monotonic()
        self.assertEqual(gate.drain(5), 0)  # returns as soon as it has finished
        self.assertLess(time.monotonic() - started, 2)

    def test_concurrent_requests_are_all_refused_once_close_has_returned(self):
        gate = bulk_prefetch.RequestGate()
        closed = threading.Event()
        admitted_after_close = []

        def requester():
            while True:
                close_had_returned = closed.is_set()  # read before asking for admission
                try:
                    gate.enter()
                except TapSalesforcePrefetchStopped:
                    return
                if close_had_returned:
                    admitted_after_close.append(1)
                gate.leave()

        threads = [threading.Thread(target=requester) for _ in range(8)]
        for thread in threads:
            thread.start()
        time.sleep(0.05)
        gate.close()
        closed.set()
        for thread in threads:
            thread.join(5)

        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertEqual(admitted_after_close, [])
        self.assertEqual(gate.in_flight, 0)

class TestPrefetcherShutdown(unittest.TestCase):

    def test_close_counts_a_worker_paused_after_admission_as_in_flight(self):
        """The case a review reproduced: the worker is admitted, then paused before the data is
        sent. close() must treat it as in flight - wait for it (bounded) and report it - and must
        refuse every further request. It cannot recall the paused one."""
        sf = new_sf()
        bulk_client = RequestingBulk(sf)
        paused, resume = threading.Event(), threading.Event()
        sent = []

        def transport(*_, **__):
            paused.set()  # admitted by the gate, not yet on the wire
            resume.wait(10)
            sent.append('sent')
            return ok_response()

        prefetcher = bulk_prefetch.BulkPrefetcher(bulk_client)
        with mock.patch.object(requests.adapters.HTTPAdapter, 'send', side_effect=transport), \
                mock.patch.object(bulk_prefetch, 'SHUTDOWN_TIMEOUT', 0.3):
            prefetcher.prefetch(make_entry('S0'), '2020-01-01T00:00:00Z')
            self.assertTrue(paused.wait(5))
            self.assertEqual(prefetcher._gate.in_flight, 1)  # pylint: disable=protected-access

            with self.assertLogs(level='WARNING') as logs:
                started = time.monotonic()
                prefetcher.close()
                waited = time.monotonic() - started
            self.assertGreaterEqual(waited, 0.3)  # it waited for the admitted request
            self.assertTrue(any('still in flight' in line for line in logs.output))
            self.assertEqual(prefetcher._gate.in_flight, 1)  # pylint: disable=protected-access

            # Nothing else is admitted: not from another thread, not the next step of the work.
            outcome = []

            def late_request():
                bulk_prefetch._worker_state.gate = prefetcher._gate  # pylint: disable=protected-access
                try:
                    sf._make_request('GET', URL)  # pylint: disable=protected-access
                except TapSalesforcePrefetchStopped:
                    outcome.append('refused')

            late = threading.Thread(target=late_request)
            late.start()
            late.join(5)
            self.assertEqual(outcome, ['refused'])

            resume.set()  # the admitted request now completes
            self.assertEqual(prefetcher._gate.drain(5), 0)  # pylint: disable=protected-access

        self.assertEqual(sent, ['sent'])  # the paused request was the only one that was sent
        self.assertEqual(bulk_client.steps, ['quota'])  # and no further step was started

    def test_close_returns_at_once_when_nothing_is_in_flight(self):
        prefetcher = bulk_prefetch.BulkPrefetcher(RequestingBulk(new_sf()))
        started = time.monotonic()
        prefetcher.close()
        self.assertLess(time.monotonic() - started, 2)
        self.assertEqual(prefetcher._gate.in_flight, 0)  # pylint: disable=protected-access

    def test_close_waits_for_a_request_that_ends_soon_and_starts_no_further_step(self):
        sf = new_sf()
        bulk_client = RequestingBulk(sf)

        def transport(*_, **__):
            in_flight.set()
            time.sleep(0.4)
            return ok_response()

        in_flight = threading.Event()
        prefetcher = bulk_prefetch.BulkPrefetcher(bulk_client)
        with mock.patch.object(requests.adapters.HTTPAdapter, 'send', side_effect=transport):
            prefetcher.prefetch(make_entry('S0'), '2020-01-01T00:00:00Z')
            self.assertTrue(in_flight.wait(10))  # the quota request is in flight
            with mock.patch.object(bulk_prefetch, 'LOGGER') as logger:
                prefetcher.close()
            self.assertFalse([call for call in logger.warning.call_args_list
                              if 'still in flight' in call.args[0]])

        self.assertEqual(prefetcher._gate.in_flight, 0)  # pylint: disable=protected-access
        self.assertEqual(bulk_client.steps, ['quota'])  # submit_query_job was never started

    def test_nothing_is_admitted_after_close_even_by_a_prefetch_that_was_waiting(self):
        sf = new_sf()
        bulk_client = RequestingBulk(sf)
        prefetcher = bulk_prefetch.BulkPrefetcher(bulk_client)
        prefetcher.close()
        prefetcher.prefetch(make_entry('S0'), '2020-01-01T00:00:00Z')  # ignored after close
        time.sleep(0.2)
        self.assertEqual(bulk_client.steps, [])

    def test_a_blocked_request_does_not_keep_the_process_alive(self):
        in_flight_seconds = 20
        script = textwrap.dedent('''
            import threading
            import time
            import requests.adapters
            from tap_salesforce import Salesforce
            from tap_salesforce.salesforce.bulk_prefetch import BulkPrefetcher

            in_flight = threading.Event()

            def blocked_send(self, request, **kwargs):
                in_flight.set()
                time.sleep({seconds})

            requests.adapters.HTTPAdapter.send = blocked_send
            sf = Salesforce(default_start_date='2020-01-01T00:00:00Z', api_type='BULK')

            class Bulk:
                def check_bulk_quota_usage(self, *_):
                    sf._make_request('GET', 'https://example.invalid/limits')

            Bulk.sf = sf

            prefetcher = BulkPrefetcher(Bulk())
            prefetcher.prefetch({{'stream': 'S0'}}, '2020-01-01T00:00:00Z')
            assert in_flight.wait(10)  # the worker is inside its request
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
        self.assertLess(elapsed, in_flight_seconds - 5, msg='process waited for the blocked request')

    def test_a_request_paused_before_admission_is_refused(self):
        """A worker paused between the check in _make_request and the adapter has not been
        admitted yet: if close() returns meanwhile it is refused when it resumes."""
        sf = new_sf()
        gate = bulk_prefetch.RequestGate()
        paused, resume = threading.Event(), threading.Event()
        outcome = []

        def pause_before_send(*_, **__):
            paused.set()
            resume.wait(10)
            return {}

        def request_on_worker_thread():
            bulk_prefetch._worker_state.gate = gate  # pylint: disable=protected-access
            try:
                sf._make_request('GET', URL)  # pylint: disable=protected-access
                outcome.append('sent')
            except TapSalesforcePrefetchStopped:
                outcome.append('refused')

        with mock.patch.object(requests.adapters.HTTPAdapter, 'send') as connection_send, \
                mock.patch.object(requests.Session, 'merge_environment_settings',
                                  side_effect=pause_before_send):
            worker = threading.Thread(target=request_on_worker_thread)
            worker.start()
            self.assertTrue(paused.wait(5))
            gate.close()
            resume.set()
            worker.join(10)

        self.assertEqual(outcome, ['refused'])
        connection_send.assert_not_called()


if __name__ == '__main__':
    unittest.main()
