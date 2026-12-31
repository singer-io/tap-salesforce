# Changelog

## 2.13.1
  - Read records faster (SAC-32732). Date-time values and the replication key of each record are now parsed with `ciso8601` instead of `dateutil` (singer-python's default), with a `dateutil` fallback for formats `ciso8601` does not accept, so the output is unchanged. `ciso8601` is already installed as a dependency of singer-python and is now declared explicitly.
  - Write the state every 1,000 records instead of after every record. The final state of each stream is still written when the stream ends, and the pending state is written when a stream fails with an error. If the process is killed, the next run re-reads at most about 1,000 extra records.

## 2.13.0
  - Add the `bulk_prefetch_streams` setting (SAC-32732), default `3` (whole number 0-10, `0` turns it off). An asyncio event loop submits the Bulk jobs of the next streams and polls them while the current stream is read, so the wait for Salesforce to build each export overlaps with reading. Streams are still read and written one at a time in catalog order, with the same records, state and number of Bulk jobs. [#230](https://github.com/singer-io/tap-salesforce/pull/230)
  - Guard the shared REST request counter with a lock, since the prefetch thread now makes requests too.
  - `quota_percent_per_run` now counts the Bulk jobs a run has started (including look-ahead jobs). A prefetched stream is checked once, when its job is submitted, so the look-ahead adds no extra `/limits` request per stream.
  - Submitting a Bulk job now closes the job if adding its batch fails, and an `add_batch` failure that does not show whether Salesforce created the batch (lost connection, timeout, 5xx) raises `TapSalesforceSubmissionUnknown` instead of the original error (also with `bulk_prefetch_streams` set to `0`, so `0` keeps the previous sync results but not the previous error handling of a failed `add_batch`).
  - Fix `OverflowError` from `csv.field_size_limit` on platforms where a C long is 32 bits (Windows); the limit falls back to 2^31 - 1.

## 2.12.0
  - Activate and persist incremental versions when resuming chunked Bulk jobs, including interruptions after an empty first chunk. Keep discovery checks for feature-gated streams whenever an independent org describe exposes them.
  - Preserve existing full-table versions during state preparation, but clear prior incremental versions when switching to full-table so the new version activates before the first record and after completion. Track completed full-table syncs separately, migrating legacy stream bookmark entries as completed snapshots, so later snapshots activate only after successful completion. [#219](https://github.com/singer-io/tap-salesforce/pull/219)
  - Replace suffix-based prediction of Bulk-API-unsupported objects with a runtime fallback: when Salesforce rejects Bulk job creation for an object with "is not supported by the Bulk API", the tap now falls back to the REST API for that stream instead of excluding it from discovery. [#219](https://github.com/singer-io/tap-salesforce/pull/219)
  - Skip streams only for confirmed org-specific licensing restrictions and only before any records have been processed; the sync logs the skipped stream and continues. New incremental versions are activated only after a record is available (or an empty query completes). Transient `EXTERNAL_OBJECT_EXCEPTION` connectivity failures propagate and fail the sync rather than reporting success with stale data.
  - In Bulk discovery, probe `DatacloudCompany` and `ExternalEncryptionRootKey` and omit them only when a permanent licensing restriction is confirmed; transient probe failures leave the objects discoverable. Re-discovery can remove a previously selected stream when that restriction is confirmed.
  - Defer initial full-table version activation until the first record to avoid activating an empty replacement for an unavailable stream. Successfully queried empty full-table streams still activate their version on completion.

## 2.11.0
  - Add OAuth2 client credentials authentication while retaining the authorization-code refresh-token flow for backward compatibility. [#220](https://github.com/singer-io/tap-salesforce/pull/220)

## 2.10.0
  - [#223](https://github.com/singer-io/tap-salesforce/pull/223)
  - Mark LOOSE_TYPES nullable
  - Update fix_record_loosetype (renamed) to check for only null in type list
  - Move anyType to STRING_TYPES

## 2.9.1
  - Re-read the Bulk API session token for each result file so downloads longer than the token refresh interval no longer fail with `InvalidSessionId` [#222](https://github.com/singer-io/tap-salesforce/pull/222)


## 2.9.0
  - Optimize discovery by using composite batch API [#218](https://github.com/singer-io/tap-salesforce/pull/218)

## 2.8.1
  - Bump requests library to 2.33.0 [#217](https://github.com/singer-io/tap-salesforce/pull/217)

## 2.8.0
  - Support OAuth refresh token rotation [#216](https://github.com/singer-io/tap-salesforce/pull/216)

## 2.7.0
  - Bump singer-python to `6.8.0` and update tests to use renamed state key `versions` [#210](https://github.com/singer-io/tap-salesforce/pull/210)

## 2.6.1
  - Bug fix for empty state key error in build_state function [#209](https://github.com/singer-io/tap-salesforce/pull/209)

## 2.6.0
  - Update the build_state function to preserve state information other than bookmarks [#207](https://github.com/singer-io/tap-salesforce/pull/207)

## 2.5.0
  - Update to new singer-python state functions and keep activate_versions separate from bookmarks in state [#202](https://github.com/singer-io/tap-salesforce/pull/202)

## 2.4.0
  - Writes bookmarks of sync start time if no records are synced [#198](https://github.com/singer-io/tap-salesforce/pull/198)

## 2.3.0
  - Fall back to string NAN/infinity for nan/inf float values [#200](https://github.com/singer-io/tap-salesforce/pulls/200)

## 2.2.0
  - Simplify `forced-replication-method` metadata [#194](https://github.com/singer-io/tap-salesforce/pull/194)
  - Add latest versions for dependencies [#195](https://github.com/singer-io/tap-salesforce/pull/195)
  - Remove select_fields_by_default from required config keys [197] (https://github.com/singer-io/tap-salesforce/pull/197)

## 2.1.2
  - Bump dependency versions for twistlock compliance
  - Update tests to fix circleci build
  = [#187](https://github.com/singer-io/tap-salesforce/pull/187)

## 2.1.1
  - Add backoff for 406 Client Error [#184](https://github.com/singer-io/tap-salesforce/pulls)

## 2.1.0
  - Upgrade salesforce API version `52.0` to `61.0`, details [#184](https://github.com/singer-io/tap-salesforce/pulls)

## 2.0.1
  * Fix `_can_pk_chunk_job` condition, details: [#176](https://github.com/singer-io/tap-salesforce/pull/176)

## 2.0.0
  * Fix the LightningUriEvent stream primary key [#163](https://github.com/singer-io/tap-salesforce/pull/163)

## 1.5.6
  * Dependabot update [#158](https://github.com/singer-io/tap-salesforce/pull/158)

## 1.5.5
  * Add Lookback Window advanced config option for incremental syncs [#135](https://github.com/singer-io/tap-salesforce/pull/135)
  * Handle muliline critical error messages [#137](https://github.com/singer-io/tap-salesforce/pull/137)
  * Fix interruptible full table bookmarking strategy for bulk API [#138](https://github.com/singer-io/tap-salesforce/pull/138)
  * Add Date Windowing [#140](https://github.com/singer-io/tap-salesforce/pull/140)

## 1.5.4
  * Increase request timeout to 5 minutes from 30 seconds to support certain objects that take a bit longer to return during discovery in some cases [#126](https://github.com/singer-io/tap-salesforce/pull/126)

## 1.5.3
  * Added a condition to make sure batches are not empty list within a given job ID [#124](https://github.com/singer-io/tap-salesforce/pull/124)

## 1.5.2
  * Forces `LightningUriEvent`, `UriEvent`, `LogoutEvent`, `ReportEvent` streams to full table replication [#123](https://github.com/singer-io/tap-salesforce/pull/123)

## 1.5.1
  * Captures `stateMessage` attribute for PK-Chunked batches that fail to process and persists it through a modified exception [#120](https://github.com/singer-io/tap-salesforce/pull/120)

## 1.5.0
  * Bumps Salesforce api from v41 to v52, this includes new streams and some permission changes on existing streams [#116](https://github.com/singer-io/tap-salesforce/pull/116)

## 1.4.39
  * Add a 30 second timeout to all requests [#114](https://github.com/singer-io/tap-salesforce/pull/114)

## 1.4.38
  * Makes timer thread a daemon thread so that when main thread exits it's ensured that the process exits [#112](https://github.com/singer-io/tap-salesforce/pull/112)

## 1.4.37
  * Remove support for FieldHistoryArchive because we don't query for it properly [#101](https://github.com/singer-io/tap-salesforce/pull/101)

## 1.4.36
  * Modifies error message for OPERATION_TOO_LARGE errors [#98](https://github.com/singer-io/tap-salesforce/pull/98)

## 1.4.35
  * Modifies sync stream error message format [#96](https://github.com/singer-io/tap-salesforce/pull/96)

## 1.4.34
  * added NetworkUserHistory to objects blacklist [#86](https://github.com/singer-io/tap-salesforce/pull/86)

## 1.4.33
  * Add DataType to the set of QUERY_INCOMPATIBLE objects to sync [#84](https://github.com/singer-io/tap-salesforce/pull/84)

## 1.4.32
 * Force LoginEvent to have a replication method of Full Table [#80](https://github.com/singer-io/tap-salesforce/pull/80)

## 1.4.31
 * Extend bulk API PK chunking trigger to cover more error messages [#76](https://github.com/singer-io/tap-salesforce/pull/76)

## 1.4.30
 * Mark `location` type fields as unsupported with the Bulk API [#75](https://github.com/singer-io/tap-salesforce/pull/75)

## 1.4.29
 * Check for bulk API permissions during discovery [#70](https://github.com/singer-io/tap-salesforce/pull/70)

## 1.4.28
 * Mark `SiteDetail` as query-incompatible [#68](https://github.com/singer-io/tap-salesforce/pull/68)

## 1.4.27
 * Integer fields in BULK API responses with a value of `'0.0'` will now be converted to `'0'` [#67](https://github.com/singer-io/tap-salesforce/pull/67)

## 1.4.26
 * Improve error messaging when login fails [#66](https://github.com/singer-io/tap-salesforce/pull/66)

## 1.4.25
 * Mark `Announcement` as query-incompatible [#64](https://github.com/singer-io/tap-salesforce/pull/64)

## 1.4.24
 * Mark json fields as `unsupported` instead of throwing exception.  If, in the future, we find streams with json fields that have records, we can consider supporting the json field type. [commit](https://github.com/singer-io/tap-salesforce/commit/85e3811b9cb5673e23cab8e7b011d2a3d3064d0f)

## 1.4.23
  * Protect against empty strings for quota config fields [commit](https://github.com/singer-io/tap-salesforce/commit/1133726e20af434d82af8761ba3ad006f49f0b42)

## 1.4.22
  * Filter out *ChangeEvent tables from discovery as neither REST nor BULK can sync them [#62](https://github.com/singer-io/tap-salesforce/pull/62)

## 1.4.21
  * Move the transformer outside of the record write-loop to quiet logging [#61](https://github.com/singer-io/tap-salesforce/pull/61)

## 1.4.20
  * (Bulk Rest API) Sync the second half of the date range After a timeout occurs and the date window is halved [#60](https://github.com/singer-io/tap-salesforce/pull/60)

## 1.4.19
  * (Bulk API) Removes failed jobs that don't exists in Salesforce from state when encountered [#57](https://github.com/singer-io/tap-salesforce/pull/57)
  * (All APIs) Makes `BackgroundOperationResult` sync full table, since it cannot be sorted by `CreatedDate` [#58](https://github.com/singer-io/tap-salesforce/pull/58)
  * Update version of `requests` to `2.20.0` in response to CVE 2018-18074 [#59](https://github.com/singer-io/tap-salesforce/pull/59)

## 1.4.18
  * Increases the `field_size_limit` on the CSV reader to enable larger fields coming through without error [#53](https://github.com/singer-io/tap-salesforce/pull/53)

## 1.4.17
  * Adds the suffix "FieldHistory" to those checked for when finding the parent object to fix the `OpportunityFieldHistory` stream [#52](https://github.com/singer-io/tap-salesforce/pull/52)

## 1.4.16
  * Fixes a few bugs with PK chunking including allowing a custom table to be chunked by its parent table [#51](https://github.com/singer-io/tap-salesforce/pull/51)

## 1.4.15
  * Added a correct else condition to fix an error being raised during the PK Chunking query [#50](https://github.com/singer-io/tap-salesforce/pull/50)

## 1.4.14
  * Updated the usage of singer-python's Transformer to reduce its scope [#48](https://github.com/singer-io/tap-salesforce/pull/48)

## 1.4.13
  * Updated the JSON schema generated for Salesforce Date types to use `anyOf` so when a bad date comes through we use the String instead [#47](https://github.com/singer-io/tap-salesforce/pull/47)

## 1.4.12
  * Bug fix for metadata when resuming bulk sync jobs.

## 1.4.11
  * Moved ContentFolderItem to query restricted objects list since the REST API requires specific IDs to query this object.

## 1.4.10
  * Read replication-method, replication-key from metadata instead of Catalog.  Publish key-properties as table-key-properties metadata instead of including on the Catalog.

## 1.4.9
  * Fixes logging output when an HTTP error occurs

## 1.4.8
  * Bumps singer-python dependency to help with formatting dates < 1000

## 1.4.7
  * Fixes a bug with datetime conversion during the generation of the SF query string [#40](https://github.com/singer-io/tap-salesforce/pull/40)

## 1.4.6
  * Fixes more bugs with exception handling where the REST API was not capturing the correct error [#39](https://github.com/singer-io/tap-salesforce/pull/39)

## 1.4.5
  * Fixes a schema issue with 'location' fields that come back as JSON objects [#36](https://github.com/singer-io/tap-salesforce/pull/36)
  * Fixes a bug where a `"version"` in the state would not be preserved due to truthiness [#37](https://github.com/singer-io/tap-salesforce/pull/37)
  * Fixes a bug in exception handling where rendering an exception as a string would cause an additional exception [#38](https://github.com/singer-io/tap-salesforce/pull/38)

## 1.4.4
  * Fixes automatic property selection when select-fields-by-default is true [#35](https://github.com/singer-io/tap-salesforce/pull/35)

## 1.4.3
  * Adds the `AttachedContentNote` and `QuoteTemplateRichTextData` objects to the list of query-incompatible Salesforce objects so they are excluded from discovery / catalogs [#34](https://github.com/singer-io/tap-salesforce/pull/34)

## 1.4.2
  * Adds backoff for the `_make_request` function to prevent failures in certain cases [#33](https://github.com/singer-io/tap-salesforce/pull/33)

## 1.4.1
  * Adds detection for certain SF Objects whose parents can be used as the parent during PK Chunking [#32](https://github.com/singer-io/tap-salesforce/pull/32)

## 1.4.0
  * Fixes a logic bug in the build_state function
  * Improves upon streaming bulk results by first writing the file to a tempfile and then consuming it [#31](https://github.com/singer-io/tap-salesforce/pull/31)

## 1.3.9
  * Updates the retrieval of a bulk result set to be downloaded entirely instead of streaming [#30](https://github.com/singer-io/tap-salesforce/pull/30)

## 1.3.8
  * Removes `multipleOf` JSON Schema parameters for latitude / longitude fields that are part of an Address object

## 1.3.7
  * Adds a check to make sure the start_date has time information associated with it
  * Adds more robust parsing for select_fields_by_default

## 1.3.6
  * Fixes a bug with running the tap when provided a Catalog containing streams without a replication key [#27](https://github.com/singer-io/tap-salesforce/pull/27)

## 1.3.5
  * Bumps the dependency singer-python's version to 5.0.4

## 1.3.4
  * Fixes a bug where bookmark state would not get set after resuming a PK Chunked Bulk Sync [#24](https://github.com/singer-io/tap-salesforce/pull/24)

## 1.3.3
  * Adds additional logging and state management during a PK Chunked Bulk Sync

## 1.3.2
  * Fixes a bad variable name

## 1.3.1
  * Uses the correct datetime to string function for chunked bookmarks

## 1.3.0
  * Adds a feature for resuming a PK-Chunked Bulk API job [#22](https://github.com/singer-io/tap-salesforce/pull/22)
  * Fixes an issue where a Salesforce's field data containing NULL bytes would cause an error reading the CSV response [#21](https://github.com/singer-io/tap-salesforce/pull/21)
  * Fixes an issue where the timed `login()` thread could die and never call a new login [#20](https://github.com/singer-io/tap-salesforce/pull/20)

## 1.2.2
  * Fixes a bug with with yield records when the Bulk job is successful [#19](https://github.com/singer-io/tap-salesforce/pull/19)

## 1.2.1
  * Fixes a bug with a missing pk_chunking attribute

## 1.2.0
  * Adds support for Bulk API jobs which time out to be retried with Salesforce's PK Chunking feature enabled

## 1.1.1
  * Allows compound fields to be supported with the exception of "address" types
  * Adds additional unsupported Bulk API Objects

## 1.1.0
  * Support for time_extracted property on Singer messages

## 1.0.0
  * Initial release
