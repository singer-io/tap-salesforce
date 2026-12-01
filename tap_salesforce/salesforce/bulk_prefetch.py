# pylint: disable=protected-access
import asyncio
import threading
import time
import requests.adapters
import singer
import singer.utils as singer_utils

from tap_salesforce.salesforce import bulk
from tap_salesforce.salesforce.exceptions import (
    TapSalesforceException, TapSalesforcePrefetchStopped)

LOGGER = singer.get_logger()
# How long close() waits for the event loop and for requests still in flight.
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
    """Decides, under a lock, whether a prefetch request may still be sent.

    Admission (enter) and shutdown (close) take the same lock, so every request is either
    admitted before close() or refused: none can be admitted after close() has returned.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._closed = False

    @property
    def closed(self):
        with self._lock:
            return self._closed

    def enter(self):
        with self._lock:
            if self._closed:
                raise TapSalesforcePrefetchStopped(
                    "Bulk prefetch is shutting down, request not sent")

    def close(self):
        with self._lock:
            self._closed = True


def shutdown_requested():
    """True on a prefetch worker thread once its prefetcher is closing. The request retry
    logic uses this to stop retrying instead of continuing after the tap has stopped."""
    gate = getattr(_worker_state, 'gate', None)
    return gate is not None and gate.closed


class GatedAdapter(requests.adapters.HTTPAdapter):
    """HTTP adapter that asks the request gate of a prefetch worker thread for admission at the
    last moment, immediately before the request is handed to the connection. Checking earlier
    (as _make_request does) leaves a window in which the thread can be paused, and the request
    would then be sent after close(). Requests of other threads are not affected."""

    def send(self, request, **kwargs): # pylint: disable=arguments-differ
        gate = getattr(_worker_state, 'gate', None)
        if gate is not None:
            gate.enter()
        return super().send(request, **kwargs)


class BulkPrefetcher: # pylint: disable=too-many-instance-attributes
    """Submits Bulk jobs for upcoming streams and waits for them to be built by Salesforce
    while the current stream is being read.

    The waiting runs as asyncio tasks on an event loop in a background thread. The blocking
    HTTP calls of the tap run on short-lived daemon threads, so the many waits (asyncio.sleep
    between polls) cost no thread, and records are still read and written in catalog order
    by the main thread only.

    close() closes the request gate: no further call is started, no request is sent after it
    (see GatedAdapter), the retries of a request in flight stop, and close() waits a bounded time
    for those requests to end. A daemon thread that is still blocked after that is not joined at
    interpreter exit, so it cannot keep the process alive.
    """

    def __init__(self, bulk_client):
        self.bulk = bulk_client
        self._futures = {}
        self._submitted_at = {}
        self._workers = set()
        self._gate = RequestGate()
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
            self._workers.discard(threading.current_thread())

        thread = threading.Thread(target=worker, name="bulk-prefetch-http", daemon=True)
        self._workers.add(thread)
        thread.start()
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
        batch is built. Returns None if the stream was not prefetched or the prefetch failed,
        so the caller submits the job itself and reports any real error."""
        future = self._futures.pop(stream, None)
        if future is None:
            return None
        try:
            return future.result(timeout=MAX_PREFETCH_WAIT_SECONDS + TAKE_GRACE_SECONDS)
        except Exception as ex: # pylint: disable=broad-except
            future.cancel()
            self._submitted_at.pop(stream, None)
            LOGGER.warning("%s: Bulk job prefetch failed (%s), submitting the job again",
                           stream, ex)
            return None

    def submitted_at(self, stream):
        """Return the time taken before the Bulk job of a prefetched stream was submitted, or
        None. The job's result is a snapshot of that moment: records that changed after it are
        not in it, so a bookmark must not move past it."""
        return self._submitted_at.pop(stream, None)

    async def _submit_and_poll(self, catalog_entry, start_date):
        stream = catalog_entry['stream']
        self._submitted_at[stream] = singer_utils.now()
        await self._run_blocking(self.bulk.check_bulk_quota_usage)
        job_id, batch_id = await self._run_blocking(
            self.bulk.submit_query_job, catalog_entry, start_date)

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
        """Stop the prefetcher. Safe to call more than once.

        Sets the shutdown signal (no further request is started and the retries of a request in
        flight stop), cancels the polling of jobs that were never taken, then waits up to
        SHUTDOWN_TIMEOUT for the event loop and the requests still in flight. Salesforce still
        builds the jobs that were submitted, they are just not read."""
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
        for worker in list(self._workers):
            worker.join(max(0, deadline - time.monotonic()))
        in_flight = [worker for worker in self._workers if worker.is_alive()]
        if in_flight:
            LOGGER.warning("%d prefetch request(s) still in flight after %s seconds, "
                           "abandoning them", len(in_flight), SHUTDOWN_TIMEOUT)
