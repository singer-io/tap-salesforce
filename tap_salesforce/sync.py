import datetime
import time
import ciso8601
import singer
import singer.utils as singer_utils
from singer import Transformer, metadata, metrics
from singer import SingerSyncError
from requests.exceptions import RequestException
from tap_salesforce.salesforce.bulk import Bulk
from tap_salesforce.salesforce.exceptions import TapSalesforceStreamUnavailableException

LOGGER = singer.get_logger()

BLACKLISTED_FIELDS = set(['attributes'])

# The state is written after this many records instead of after every record. After a failure
# the next run re-reads at most this many records, which is safe because the bookmark is a ">="
# on an ordered key.
STATE_WRITE_INTERVAL = 1000

def parse_datetime(value):
    """Parse a timestamp into a UTC datetime like singer's strptime_to_utc, but much faster.
    Falls back to dateutil for formats ciso8601 does not accept."""
    try:
        parsed = ciso8601.parse_datetime(value)
    except ValueError:
        return singer_utils.strptime_to_utc(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.astimezone(datetime.timezone.utc)

class SalesforceTransformer(Transformer):
    """Transformer that parses date-time values with parse_datetime instead of dateutil."""
    def _transform_datetime(self, value):
        if value is None or value == "":
            return None
        try:
            return singer_utils.strftime(parse_datetime(value))
        except Exception as ex:  # pylint: disable=broad-except
            LOGGER.warning("%s, (%s)", ex, value)
            return None

def remove_blacklisted_fields(data):
    return {k: v for k, v in data.items() if k not in BLACKLISTED_FIELDS}

# pylint: disable=unused-argument
def transform_bulk_data_hook(data, typ, schema):
    result = data
    if isinstance(data, dict):
        result = remove_blacklisted_fields(data)

    # Salesforce can return the value '0.0' for integer typed fields. This
    # causes a schema violation. Convert it to '0' if schema['type'] has
    # integer.
    if data == '0.0' and 'integer' in schema.get('type', []):
        result = '0'

    # Salesforce Bulk API returns CSV's with empty strings for text fields.
    # When the text field is nillable and the data value is an empty string,
    # change the data so that it is None.
    if data == "" and "null" in schema['type']:
        result = None

    return result

def get_existing_stream_version(state, tap_stream_id):
    # Looks for version in bookmarks for backwards compatability
    return singer.get_bookmark(state, tap_stream_id, 'version') or singer.get_version(state, tap_stream_id)

def get_stream_version(catalog_entry, state):
    tap_stream_id = catalog_entry['tap_stream_id']
    catalog_metadata = metadata.to_map(catalog_entry['metadata'])
    replication_key = catalog_metadata.get((), {}).get('replication-key')

    stream_version = get_existing_stream_version(state, tap_stream_id)
    if stream_version is None:
        stream_version = int(time.time() * 1000)

    if replication_key:
        return stream_version
    return int(time.time() * 1000)

def set_stream_version(catalog_entry, state, stream_version):
    tap_stream_id = catalog_entry['tap_stream_id']
    # clears version from bookmarks to favor new *_version functions in singer-python
    state = singer.clear_bookmark(state, tap_stream_id, 'version')
    if stream_version is None:
        state = singer.clear_version(state, tap_stream_id)
    else:
        state = singer.set_version(state, tap_stream_id, stream_version)

    return state

def resume_syncing_bulk_query(sf, catalog_entry, job_id, state, counter):
    bulk = Bulk(sf)
    current_bookmark = singer.get_bookmark(state, catalog_entry['tap_stream_id'], 'JobHighestBookmarkSeen') or sf.get_start_date(state, catalog_entry)
    current_bookmark = singer_utils.strptime_with_tz(current_bookmark)
    batch_ids = singer.get_bookmark(state, catalog_entry['tap_stream_id'], 'BatchIDs')

    start_time = singer_utils.now()
    stream = catalog_entry['stream']
    stream_alias = catalog_entry.get('stream_alias')
    catalog_metadata = metadata.to_map(catalog_entry.get('metadata'))
    replication_key = catalog_metadata.get((), {}).get('replication-key')
    stream_version = get_stream_version(catalog_entry, state)
    schema = catalog_entry['schema']

    if not bulk.job_exists(job_id):
        LOGGER.info("Found stored Job ID that no longer exists, resetting bookmark and removing JobID from state.")
        return counter

    activate_version_message = singer.ActivateVersionMessage(
        stream=(stream_alias or stream), version=stream_version)
    activate_version_written = False

    # Iterate over the remaining batches, removing them once they are synced
    for batch_id in batch_ids[:]:
        with SalesforceTransformer(pre_hook=transform_bulk_data_hook) as transformer:
            for rec in bulk.get_batch_results(job_id, batch_id, catalog_entry):
                counter.increment()
                rec = transformer.transform(rec, schema)
                rec = fix_record_loosetype(rec, schema)
                if replication_key and not activate_version_written:
                    # Empty chunks can be checkpointed before an initial version exists.
                    state = set_stream_version(catalog_entry, state, stream_version)
                    singer.write_message(activate_version_message)
                    activate_version_written = True
                singer.write_message(
                    singer.RecordMessage(
                        stream=(
                            stream_alias or stream),
                        record=rec,
                        version=stream_version,
                        time_extracted=start_time),
                    allow_nan=True)

                # Update bookmark if necessary
                replication_key_value = replication_key and parse_datetime(rec[replication_key])
                if replication_key_value and replication_key_value <= start_time and replication_key_value > current_bookmark:
                    current_bookmark = replication_key_value

        state = singer.set_bookmark(state,
                                    catalog_entry['tap_stream_id'],
                                    'JobHighestBookmarkSeen',
                                    singer_utils.strftime(current_bookmark))
        batch_ids.remove(batch_id)
        LOGGER.info("Finished syncing batch %s. Removing batch from state.", batch_id)
        LOGGER.info("Batches to go: %d", len(batch_ids))
        singer.write_state(state)

    if replication_key and not activate_version_written:
        state = set_stream_version(catalog_entry, state, stream_version)
        singer.write_message(activate_version_message)

    return counter

def sync_stream(sf, catalog_entry, state):
    stream = catalog_entry['stream']

    with metrics.record_counter(stream) as counter:
        try:
            sync_records(sf, catalog_entry, state, counter)
            singer.write_state(state)
        except TapSalesforceStreamUnavailableException as ex:
            if counter.value:
                LOGGER.critical("%s: Query failed after %s records; refusing to skip a partial stream. %s",
                                stream, counter.value, ex)
                raise
            # Only an unavailable stream with no processed records is safe to skip.
            LOGGER.warning("%s: Skipping stream for this sync. %s", stream, ex)
            singer.write_state(state)
        except RequestException as ex:
            raise Exception("{} Response: {}, (Stream: {})".format(
                ex, ex.response.text, stream)) from ex
        except Exception as ex:
            if "OPERATION_TOO_LARGE: exceeded 100000 distinct who/what's" in str(ex):
                raise SingerSyncError("OPERATION_TOO_LARGE: exceeded 100000 distinct who/what's. " +
                                      "Consider asking your Salesforce System Administrator to provide you with the " +
                                      "`View All Data` profile permission. (Stream: {})".format(stream)) from ex
            raise Exception("{}, (Stream: {})".format(
                ex, stream)) from ex

        return counter

def sync_records(sf, catalog_entry, state, counter):
    chunked_bookmark = singer_utils.strptime_with_tz(sf.get_start_date(state, catalog_entry))
    stream = catalog_entry['stream']
    tap_stream_id = catalog_entry['tap_stream_id']
    schema = catalog_entry['schema']
    stream_alias = catalog_entry.get('stream_alias')
    catalog_metadata = metadata.to_map(catalog_entry['metadata'])
    replication_key = catalog_metadata.get((), {}).get('replication-key')
    stream_version = get_stream_version(catalog_entry, state)
    activate_version_message = singer.ActivateVersionMessage(stream=(stream_alias or stream),
                                                             version=stream_version)
    replication_key_value = None

    # Defer new-version activation until the query yields a record, so an
    # unavailable stream cannot replace a target's existing snapshot. For
    # full-table streams, the completion marker distinguishes later snapshots
    # (which activate only after the query completes) from the first snapshot.
    # A successful empty query still activates at completion; a query that
    # raises before yielding does not activate a new version.
    existing_stream_version = get_existing_stream_version(state, tap_stream_id)
    completed_full_table_sync = state.get('completed_full_table_syncs', {}).get(tap_stream_id)
    initial_full_table_sync = (
        not replication_key and
        existing_stream_version is None and
        not completed_full_table_sync
    )
    initial_incremental_sync = bool(replication_key and existing_stream_version is None)
    activate_version_written = False

    start_time = singer_utils.now()

    LOGGER.info('Syncing Salesforce data for stream %s', stream)

    records_since_state_write = 0
    try:
        for rec in sf.query(catalog_entry, state):
            counter.increment()
            with SalesforceTransformer(pre_hook=transform_bulk_data_hook) as transformer:
                rec = transformer.transform(rec, schema)
            rec = fix_record_loosetype(rec, schema)
            if (initial_full_table_sync or initial_incremental_sync) and not activate_version_written:
                if initial_incremental_sync:
                    state = set_stream_version(catalog_entry, state, stream_version)
                singer.write_message(activate_version_message)
                activate_version_written = True
            singer.write_message(
                singer.RecordMessage(
                    stream=(
                        stream_alias or stream),
                    record=rec,
                    version=stream_version,
                    time_extracted=start_time),
                allow_nan=True)

            replication_key_value = replication_key and parse_datetime(rec[replication_key])

            if sf.pk_chunking:
                if replication_key_value and replication_key_value <= start_time and replication_key_value > chunked_bookmark:
                    # Replace the highest seen bookmark; the state is written below in case we need to resume later
                    chunked_bookmark = replication_key_value
                    state = singer.set_bookmark(
                        state,
                        catalog_entry['tap_stream_id'],
                        'JobHighestBookmarkSeen',
                        singer_utils.strftime(chunked_bookmark))
            # Before writing a bookmark, make sure Salesforce has not given us a
            # record with one outside our range
            elif replication_key_value and replication_key_value <= start_time:
                state = singer.set_bookmark(
                    state,
                    catalog_entry['tap_stream_id'],
                    replication_key,
                    rec[replication_key])

            records_since_state_write += 1
            if replication_key and records_since_state_write >= STATE_WRITE_INTERVAL:
                singer.write_state(state)
                records_since_state_write = 0
    except Exception:
        # Checkpoint the records already written before the stream fails
        if replication_key and records_since_state_write:
            singer.write_state(state)
        raise

    # Tables with no replication_key will send an
    # activate_version message for the next sync
    if not replication_key:
        singer.write_message(activate_version_message)
        state = set_stream_version(catalog_entry, state, None)
        state.setdefault('completed_full_table_syncs', {})[tap_stream_id] = True
    elif initial_incremental_sync:
        if not activate_version_written:
            state = set_stream_version(catalog_entry, state, stream_version)
            singer.write_message(activate_version_message)

    # A prefetched job holds the records of the moment it was submitted, so a bookmark must not
    # move past that moment: a record changed since then is not in the result.
    prefetch_submitted_at = sf.prefetched_submission_time(stream)

    # If pk_chunking is set, and selected streams has replication key then only write a bookmark at the end
    if sf.pk_chunking and replication_key:
        # Write a bookmark with the highest value we've seen
        state = singer.set_bookmark(
            state,
            catalog_entry['tap_stream_id'],
            replication_key,
            singer_utils.strftime(chunked_bookmark))
    elif replication_key and not replication_key_value:
        # If no records are synced update bookmark with the start_time, capped at the time
        # before the prefetched job was submitted
        state = singer.set_bookmark(
            state,
            catalog_entry['tap_stream_id'],
            replication_key,
            singer_utils.strftime(min(start_time, prefetch_submitted_at or start_time)))


def fix_record_loosetype(rec, schema):
    """Modifies a record when the schema's type element contains only null due to a SF type of 'calculated.'
    Attempts to set the record's value for that element to an int, float, or string."""
    def try_cast(val, coercion):
        try:
            return coercion(val)
        except BaseException:
            return val

    for k, v in rec.items():
        if schema['properties'][k].get("type") == ["null"]:
            val = v
            val = try_cast(v, int)
            val = try_cast(v, float)
            if v in ["true", "false"]:
                val = (v == "true")  # pylint: disable=superfluous-parens

            if v == "":
                val = None

            rec[k] = val

    return rec
