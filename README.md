# tap-salesforce

[![PyPI version](https://badge.fury.io/py/tap-mysql.svg)](https://badge.fury.io/py/tap-salesforce)
[![CircleCI Build Status](https://circleci.com/gh/singer-io/tap-salesforce.png)](https://circleci.com/gh/singer-io/tap-salesforce.png)


[Singer](https://www.singer.io/) tap that extracts data from a [Salesforce](https://www.salesforce.com/) database and produces JSON-formatted data following the [Singer spec](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md#singer-specification).

```bash
$ mkvirtualenv -p python3 tap-salesforce
$ pip install tap-salesforce
$ tap-salesforce --config config.json --discover
$ tap-salesforce --config config.json --properties properties.json --state state.json
```

# Quickstart

## Install the tap

```
> pip install tap-salesforce
```

## Create a Config file

```
{
  "client_id": "secret_client_id",
  "client_secret": "secret_client_secret",
  "instance_url": "https://test.my.salesforce.com",
  "start_date": "2017-11-02T00:00:00Z",
  "api_type": "BULK",
  "select_fields_by_default": true,
  "lookback_window": 10,
  "bulk_prefetch_streams": 3
}
```

The `client_id` and `client_secret` keys are your ECA(External Client App)'s secrets. Find details [here](https://help.salesforce.com/s/articleView?id=xcloud.create_a_local_external_client_app.htm&type=5) on how to create External Client App.

When creating the ECA, enable the following under **API (Enable OAuth Settings)**:
- **OAuth Scopes:** Add `Manage user data via APIs (api)` — this is the only scope required
- **Enable Client Credentials Flow** — required for server-to-server authentication without user interaction
- **Run As:** Set to a dedicated integration user whose profile has **API Enabled**

The `instance_url` is My Domain URL which you can find at `My Domain → My Domain Settings → My Domain Details → Current My Domain URL`

Existing authorization-code configurations remain supported. Provide `refresh_token` instead of `instance_url`, and set `is_sandbox` to `true` when authenticating to a sandbox:

```json
{
  "client_id": "secret_client_id",
  "client_secret": "secret_client_secret",
  "refresh_token": "secret_refresh_token",
  "is_sandbox": "false",
  "start_date": "2017-11-02T00:00:00Z",
  "api_type": "BULK",
  "select_fields_by_default": true
}
```


The `start_date` is used by the tap as a bound on SOQL queries when searching for records.  This should be an [RFC3339](https://www.ietf.org/rfc/rfc3339.txt) formatted date-time, like "2018-01-08T00:00:00Z". For more details, see the [Singer best practices for dates](https://github.com/singer-io/getting-started/blob/master/BEST_PRACTICES.md#dates).

The `api_type` is used to switch the behavior of the tap between using Salesforce's "REST" and "BULK" APIs. When new fields are discovered in Salesforce objects, the `select_fields_by_default` key describes whether or not the tap will select those fields by default.

With `BULK`, if Salesforce rejects job creation because an object "is not supported by the Bulk API", the tap retries that stream through REST only if no records have been returned. This is a reactive fallback, not suffix-based routing: each affected stream can incur a failed Bulk job-creation request on each sync, and its REST extraction consumes REST API quota.

Bulk discovery probes `DatacloudCompany` and `ExternalEncryptionRootKey` and omits them only when a permanent org-specific licensing restriction prevents access. A selected stream with such a restriction is skipped only if no records have been processed; failures after partial processing fail the sync. Transient external-object connectivity failures (including Salesforce's "Try again" response) fail the sync rather than reporting success with stale data. New incremental versions activate only after a record is available or an empty query completes. Full-table streams skipped before any records do not activate a replacement version, successfully queried empty streams activate on completion, and refreshes after the first completed full-table sync—including legacy states—activate only after successful completion.

Resumed incremental Bulk jobs also activate and save their version before emitting records, or on successful empty completion. This includes jobs checkpointed after an empty initial chunk, before a version was first activated; later runs reuse the saved version.

The `lookback_window` (in seconds) subtracts the desired amount of seconds from the bookmark to sync past data. Recommended value: 10 seconds.

The optional `bulk_prefetch_streams` (whole number `0`-`10`, default `3`, `BULK` only; a numeric string such as `"3"` is accepted) makes the tap submit the Bulk jobs of the next N streams while the current stream is being read, so the wait for Salesforce to build each export overlaps with reading. Set it to `0` to run one Bulk job at a time.

- Streams are still read and written one at a time in catalog order, with the same output, state and number of Bulk jobs.
- Up to N+1 Bulk queries run at the same time (4 by default), so lower the value if the org runs other Bulk workloads.
- `quota_percent_per_run` also counts the jobs the look-ahead has already started, so it stops submitting at the limit like the serial path.

## Run Discovery

To run discovery mode, execute the tap with the config file.

```
> tap-salesforce --config config.json --discover > properties.json
```

## Sync Data

To sync data, select fields in the `properties.json` output and run the tap.

```
> tap-salesforce --config config.json --properties properties.json [--state state.json]
```

Copyright &copy; 2017 Stitch
