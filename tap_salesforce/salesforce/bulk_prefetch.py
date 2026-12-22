# pylint: disable=protected-access
"""Look-ahead submission of Bulk jobs.

Shutdown contract (what close() guarantees, and what it cannot):

* After close() returns, no prefetch request is *admitted* any more: every request must pass the
  RequestGate, and the gate is closed for good. Retries, the next step of a multi-request
  operation (create job -> add batch -> close job) and polling are all new requests, so they are
  refused too.
* A request that was admitted before close() is *in flight* from the moment it is admitted until
  it returns, including a worker that is paused after admission and before the data is written to
  the socket. A thread cannot be interrupted, so such a request may still reach Salesforce after
  close() returned. close() waits up to SHUTDOWN_TIMEOUT for the admitted requests, then reports
  how many are still in flight. They are the only requests that can still be sent.
* The worker threads are daemon threads, so a request that is still blocked cannot keep the
  process alive.

Do not try to tighten this into "no request is sent after close()": that cannot be guaranteed
without holding a lock for the whole request, and it has been the source of repeated review
findings. tests/unittests/test_bulk_prefetch_shutdown.py tests the contract above.
"""
import asyncio
import contextlib
import threading
import time
import requests.adapters
import singer
import singer.utils as singer_utils

from tap_salesforce.salesforce import bulk
from tap_salesforce.salesforce.exceptions import (
    TapSalesforceException, TapSalesforcePrefetchStopped, TapSalesforceQuotaExceededException,
    TapSalesforceSubmissionUnknown)

LOGGER = singer.get_logger()
# How long close() waits for the event loop and for the requests admitted before it.
SHUTDOWN_TIMEOUT = 5
# Upper bound for one prefetched export. When it is exceeded the prefetch is given up (and
# logged) and the stream submits its own job, so a stuck job cannot hold the loop forever.
MAX_PREFETCH_WAIT_SECONDS = 6 * 60 * 60
# Extra time take() gives the prefetch (its requests have their own timeouts) before it stops
# waiting, so a prefetch that never reports back cannot block the sync forever.
TAKE_GRACE_SECONDS = 15 * 60

# Set on a prefetch worker thread: the RequestGate of its prefetcher.
_worker_state = threading.local()


class RequestGate:
    """Admission control and in-flight accounting for the requests of one prefetcher.

    enter() and close() take the same lock, so every request is either admitted before close()
    or refused. Admitted requests are counted until leave(), which is what close() waits for.
    """

    def __init__(self):
        self._condition = threading.Condition()
        self._closed = False
        self._in_flight = 0

    @property
    def closed(self):
        with self._condition:
            return self._closed

    @property
    def in_flight(self):
        with self._condition:
            return self._in_flight

    def enter(self):
        """Admit a request, or raise if the gate is closed."""
        with self._condition:
            if self._closed:
                raise TapSalesforcePrefetchStopped(
                    "Bulk prefetch is shutting down, request not sent")
            self._in_flight += 1

    def leave(self):
        with self._condition:
            self._in_flight -= 1
            self._condition.notify_all()

    @contextlib.contextmanager
    def request(self):
        self.enter()
        try:
            yield
        finally:
            self.leave()

    def close(self):
        """Refuse every request from now on. Requests already admitted are not affected."""
        with self._condition:
            self._closed = True

    def drain(self, timeout):
        """Wait up to `timeout` seconds for the admitted requests to finish. Returns how many
        are still in flight."""
        with self._condition:
            self._condition.wait_for(lambda: self._in_flight == 0, max(0, timeout))
            return self._in_flight


def shutdown_requested():
    """True on a prefetch worker thread once its prefetcher is closing. The request retry
    logic uses this to stop retrying instead of continuing after the tap has stopped."""
    gate = getattr(_worker_state, 'gate', None)
    return gate is not None and gate.closed


class GatedAdapter(requests.adapters.HTTPAdapter):
    """HTTP adapter that sends the requests of a prefetch worker thread through the request gate:
    the request is admitted (and counted as in flight) immediately before it is handed to the
    connection and counted out when it returns. Requests of other threads are not affected."""

    def send(self, request, **kwargs): # pylint: disable=arguments-differ
        gate = getattr(_worker_state, 'gate', None)
        if gate is None:
            return super().send(request, **kwargs)
        with gate.request():
            return super().send(request, **kwargs)

class _Submissions:
    """What is known about the submission of each stream's job.

    Written by the worker thread that submits and read by the thread that takes the result. One
    lock covers every transition and every read, so a reader always sees a consistent state: for
    a submission whose batch was added it sees the ids or "still running", never "finished and no
    ids" (which would make it submit the export a second time)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._running = set()  # submit_query_job has not returned yet: the outcome is unknown
        self._ids = {}  # stream -> (job_id, batch_id), known once the batch was added

    def start(self, stream):
        with self._lock:
            self._running.add(stream)
            self._ids.pop(stream, None)

    def batch_added(self, stream, job_id, batch_id):
        with self._lock:
            self._ids[stream] = (job_id, batch_id)

    def finish(self, stream):
        with self._lock:
            self._running.discard(stream)

    def snapshot(self, stream):
        """Return (ids or None, still_running), read together, and forget the ids."""
        with self._lock:
            return self._ids.pop(stream, None), stream in self._running

class BulkPrefetcher: # pylint: disable=too-many-instance-attributes
    """Submits Bulk jobs for upcoming streams and waits for them to be built by Salesforce
    while the current stream is being read.

    The waiting runs as asyncio tasks on an event loop in a background thread. The blocking
    HTTP calls of the tap run on short-lived daemon threads, so the many waits (asyncio.sleep
    between polls) cost no thread, and records are still read and written in catalog order
    by the main thread only.

    See the shutdown contract in the module docstring.
    """

    def __init__(self, bulk_client):
        self.bulk = bulk_client
        self._futures = {}
        self._submitted_at = {}
        self._submissions = _Submissions()
        self._gate = RequestGate()
        self._quota_lock = threading.Lock()
        self._reserved = set()  # streams holding a job reservation made by their prefetch
        self._loop = None
        self._stop = None
        self._closed = False
        self._started = threading.Event()
        self._thread = threading.Thread(target=asyncio.run, args=(self._serve(),),
                                        name="bulk-prefetch", daemon=True)
        self._thread.start()
        self._started.wait()

    def _run_blocking(self, func, *args):
        """Run a blocking call on its own daemon thread and return an awaitable for its result.
        Once the awaiting task is cancelled a late result is dropped."""
        if self._gate.closed:
            raise asyncio.CancelledError()
        loop = asyncio.get_running_loop()
        future = loop.create_future()

        def deliver(outcome, error):
            if not future.done():
                if error is not None:
                    future.set_exception(error)
                else:
                    future.set_result(outcome)

        def worker():
            _worker_state.gate = self._gate
            outcome, error = None, None
            try:
                outcome = func(*args)
            except BaseException as ex: # pylint: disable=broad-except
                error = ex
            try:
                loop.call_soon_threadsafe(deliver, outcome, error)
            except RuntimeError:
                pass # the loop is already closed, nobody is waiting for the result

        threading.Thread(target=worker, name="bulk-prefetch-http", daemon=True).start()
        return future

    async def _serve(self):
        self._loop = asyncio.get_running_loop()
        self._stop = asyncio.Event()
        self._started.set()
        await self._stop.wait()
        tasks = [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def prefetch(self, catalog_entry, start_date):
        """Start submitting the Bulk job of a stream, unless that is already under way."""
        stream = catalog_entry['stream']
        if self._closed or stream in self._futures:
            return
        LOGGER.info("%s: Prefetching Bulk job", stream)
        self._futures[stream] = asyncio.run_coroutine_threadsafe(
            self._submit_and_poll(catalog_entry, start_date), self._loop)

    def take(self, stream):
        """Return (job_id, batch_id, batch_status) of a prefetched stream, blocking until the
        batch is built.

        A job must never be submitted twice for one stream, so what happens after a failure
        depends on what is known about the submission (read atomically, see _Submissions):
        * its batch was added (also if closing the job failed, or only the wait failed): the
          export exists, it is returned with batch_status None and the caller polls it;
        * its submission was still running when the wait ended: the outcome is unknown, so
          TapSalesforceException is raised instead of risking a second export;
        * nothing was submitted (the failure came before, or the batch could not be added): return
          None and the caller submits the job itself.

        A quota error is never swallowed: the tap has observed a breach and must stop, as the
        serial path does. Neither is a submission whose outcome is unknown (the batch may exist)."""
        future = self._futures.pop(stream, None)
        if future is None:
            return None
        try:
            result = future.result(timeout=MAX_PREFETCH_WAIT_SECONDS + TAKE_GRACE_SECONDS)
        except (TapSalesforceQuotaExceededException, TapSalesforceSubmissionUnknown):
            future.cancel()
            self._submissions.snapshot(stream)
            self._submitted_at.pop(stream, None)
            raise
        except Exception as ex: # pylint: disable=broad-except
            future.cancel()
            submitted, running = self._submissions.snapshot(stream)
            if submitted is not None:
                LOGGER.warning("%s: waiting for the prefetched Bulk job %s failed (%s), polling "
                               "it directly", stream, submitted[0], ex)
                return submitted + (None,)
            if running:
                raise TapSalesforceException(
                    "{}: the prefetched Bulk job is still being submitted ({}); not submitting a "
                    "second one while the outcome is unknown".format(stream, ex)) from ex
            self._submitted_at.pop(stream, None)
            self._release_reservation(stream) # the stream reserves its own job when it submits
            LOGGER.warning("%s: Bulk job prefetch failed (%s), submitting the job again",
                           stream, ex)
            return None
        self._submissions.snapshot(stream)
        self._reserved.discard(stream) # the job exists, its reservation stays counted
        return result
    def _release_reservation(self, stream):
        try:
            self._reserved.remove(stream) # atomic: only one caller gets to release it
        except KeyError:
            return
        self.bulk.sf.release_job()

    def submitted_at(self, stream):
        """Return the time taken before the Bulk job of a prefetched stream was submitted, or
        None. The job's result is a snapshot of that moment: records that changed after it are
        not in it, so a bookmark must not move past it."""
        return self._submitted_at.pop(stream, None)

    def _check_quota_and_reserve(self, stream):
        """Runs on a worker thread. Check against the jobs this run has started, not only the ones
        read to the end, and count this one in the same step, so concurrent prefetches cannot all
        pass the check before any of them is counted."""
        sf = self.bulk.sf
        with self._quota_lock:
            self.bulk.check_bulk_quota_usage(sf.jobs_submitted)
            sf.reserve_job()
            self._reserved.add(stream)

    def _submit(self, stream, catalog_entry, start_date):
        """Runs on a worker thread. The stream counts as "being submitted" until this returns,
        also when the awaiting task was cancelled meanwhile: only then is the outcome known."""
        def batch_added(job_id, batch_id):
            self._submissions.batch_added(stream, job_id, batch_id)

        try:
            return self.bulk.submit_query_job(catalog_entry, start_date, batch_added)
        finally:
            self._submissions.finish(stream)
    async def _submit_and_poll(self, catalog_entry, start_date):
        stream = catalog_entry['stream']
        self._submitted_at[stream] = singer_utils.now()
        await self._run_blocking(self._check_quota_and_reserve, stream)
        # Registered before the worker starts, so there is no moment in which the submission has
        # begun but take() cannot see it. No await in between: the task cannot be cancelled here.
        self._submissions.start(stream)
        try:
            submission = self._run_blocking(self._submit, stream, catalog_entry, start_date)
        except BaseException:
            self._submissions.finish(stream)
            raise
        job_id, batch_id = await submission

        deadline = time.monotonic() + MAX_PREFETCH_WAIT_SECONDS
        batch_status = await self._run_blocking(self.bulk._get_batch, job_id, batch_id)
        while batch_status['state'] not in bulk.BATCH_FINAL_STATES:
            if time.monotonic() > deadline:
                raise TapSalesforceException(
                    "Bulk job {} was not built within {} seconds".format(
                        job_id, MAX_PREFETCH_WAIT_SECONDS))
            await asyncio.sleep(bulk.BATCH_STATUS_POLLING_SLEEP)
            batch_status = await self._run_blocking(self.bulk._get_batch, job_id, batch_id)
        return job_id, batch_id, batch_status

    def close(self):
        """Stop the prefetcher. Safe to call more than once. See the shutdown contract in the
        module docstring.

        Closes the request gate, cancels the polling of jobs that were never taken, then waits up
        to SHUTDOWN_TIMEOUT for the event loop and for the requests admitted before the gate was
        closed. Salesforce still builds the jobs that were submitted, they are just not read."""
        if self._closed:
            return
        self._closed = True
        if self._futures:
            LOGGER.warning("Stopping with Bulk jobs prefetched but not used for: %s",
                           ", ".join(self._futures))
        self._gate.close()
        try:
            self._loop.call_soon_threadsafe(self._stop.set)
        except RuntimeError:
            pass # the event loop already ended

        deadline = time.monotonic() + SHUTDOWN_TIMEOUT
        self._thread.join(SHUTDOWN_TIMEOUT)
        in_flight = self._gate.drain(deadline - time.monotonic())
        if in_flight:
            LOGGER.warning("%d prefetch request(s) were admitted before shutdown and are still in "
                           "flight after %s seconds; they may still reach Salesforce, no other "
                           "request will", in_flight, SHUTDOWN_TIMEOUT)
