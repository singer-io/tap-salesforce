# pylint: disable=protected-access
import asyncio
import threading
import time
import singer
import singer.utils as singer_utils

from tap_salesforce.salesforce import bulk
from tap_salesforce.salesforce.exceptions import TapSalesforceException

LOGGER = singer.get_logger()
SHUTDOWN_TIMEOUT = 10
# Upper bound for one prefetched export. When it is exceeded the prefetch is given up (and
# logged) and the stream submits its own job, so a stuck job cannot hold the loop forever.
MAX_PREFETCH_WAIT_SECONDS = 6 * 60 * 60


def _run_blocking(func, *args):
    """Run a blocking call on its own daemon thread and return an awaitable for its result.

    A daemon thread, unlike a thread pool worker, is not joined when the interpreter exits, so
    a request that is still in flight when the tap stops cannot keep the process alive. Once the
    awaiting task is cancelled no new call is started and a late result is dropped.
    """
    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def deliver(outcome, error):
        if not future.done():
            if error is not None:
                future.set_exception(error)
            else:
                future.set_result(outcome)

    def worker():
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


class BulkPrefetcher: # pylint: disable=too-many-instance-attributes
    """Submits Bulk jobs for upcoming streams and waits for them to be built by Salesforce
    while the current stream is being read.

    The waiting runs as asyncio tasks on an event loop in a background thread. The blocking
    HTTP calls of the tap run on short-lived daemon threads, so the many waits (asyncio.sleep
    between polls) cost no thread, and records are still read and written in catalog order
    by the main thread only.
    """

    def __init__(self, bulk_client):
        self.bulk = bulk_client
        self._futures = {}
        self._submitted_at = {}
        self._loop = None
        self._stop = None
        self._closed = False
        self._started = threading.Event()
        self._thread = threading.Thread(target=asyncio.run, args=(self._serve(),),
                                        name="bulk-prefetch", daemon=True)
        self._thread.start()
        self._started.wait()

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
            return future.result()
        except Exception as ex: # pylint: disable=broad-except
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
        await _run_blocking(self.bulk.check_bulk_quota_usage)
        job_id, batch_id = await _run_blocking(
            self.bulk.submit_query_job, catalog_entry, start_date)

        deadline = time.monotonic() + MAX_PREFETCH_WAIT_SECONDS
        batch_status = await _run_blocking(self.bulk._get_batch, job_id, batch_id)
        while batch_status['state'] not in bulk.BATCH_FINAL_STATES:
            if time.monotonic() > deadline:
                raise TapSalesforceException(
                    "Bulk job {} was not built within {} seconds".format(
                        job_id, MAX_PREFETCH_WAIT_SECONDS))
            await asyncio.sleep(bulk.BATCH_STATUS_POLLING_SLEEP)
            batch_status = await _run_blocking(self.bulk._get_batch, job_id, batch_id)
        return job_id, batch_id, batch_status

    def close(self):
        """Stop the event loop and cancel the polling of jobs that were never taken. Safe to
        call more than once. Requests already in flight are not waited for (they end on their
        own and their result is dropped), and Salesforce still builds the submitted jobs, they
        are just not read."""
        if self._closed:
            return
        self._closed = True
        if self._futures:
            LOGGER.warning("Stopping with Bulk jobs prefetched but not used for: %s",
                           ", ".join(self._futures))
        self._loop.call_soon_threadsafe(self._stop.set)
        self._thread.join(SHUTDOWN_TIMEOUT)
