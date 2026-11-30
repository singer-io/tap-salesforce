# pylint: disable=protected-access
import asyncio
import threading
import singer

from tap_salesforce.salesforce import bulk

LOGGER = singer.get_logger()
SHUTDOWN_TIMEOUT = 10


def _run_blocking(func, *args):
    """Run a blocking call in the event loop's thread pool so the loop is not blocked."""
    return asyncio.get_running_loop().run_in_executor(None, func, *args)


class BulkPrefetcher:
    """Submits Bulk jobs for upcoming streams and waits for them to be built by Salesforce
    while the current stream is being read.

    The waiting runs as asyncio tasks on an event loop in a background thread. The blocking
    HTTP calls of the tap are run in the loop's thread pool, so the many waits (asyncio.sleep
    between polls) cost no thread, and records are still read and written in catalog order
    by the main thread only.
    """

    def __init__(self, bulk_client):
        self.bulk = bulk_client
        self._futures = {}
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
        if stream not in self._futures:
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
            LOGGER.warning("%s: Bulk job prefetch failed (%s), submitting the job again", stream, ex)
            return None

    async def _submit_and_poll(self, catalog_entry, start_date):
        await _run_blocking(self.bulk.check_bulk_quota_usage)
        job_id, batch_id = await _run_blocking(self.bulk.submit_query_job, catalog_entry, start_date)

        batch_status = await _run_blocking(self.bulk._get_batch, job_id, batch_id)
        while batch_status['state'] not in bulk.BATCH_FINAL_STATES:
            await asyncio.sleep(bulk.BATCH_STATUS_POLLING_SLEEP)
            batch_status = await _run_blocking(self.bulk._get_batch, job_id, batch_id)
        return job_id, batch_id, batch_status

    def close(self):
        """Stop the event loop and cancel the polling of jobs that were never taken. Safe to
        call more than once. Salesforce still builds those jobs, they are just not read."""
        if self._closed:
            return
        self._closed = True
        if self._futures:
            LOGGER.warning("Stopping with Bulk jobs prefetched but not used for: %s",
                           ", ".join(self._futures))
        self._loop.call_soon_threadsafe(self._stop.set)
        self._thread.join(SHUTDOWN_TIMEOUT)
