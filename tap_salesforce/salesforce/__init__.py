import datetime
import itertools
import json
import re
import threading
import time
from urllib.parse import urlparse
import backoff
import requests
from requests.exceptions import RequestException
import singer
import singer.utils as singer_utils
from singer import metadata, metrics

from tap_salesforce.salesforce.bulk import Bulk, _is_org_environment_batch_failure
from tap_salesforce.salesforce.bulk_prefetch import (
    BulkPrefetcher, GatedAdapter, shutdown_requested)
from tap_salesforce.salesforce.rest import Rest, API_VERSION
from tap_salesforce.salesforce.exceptions import (
    TapSalesforceException,
    TapSalesforceQuotaExceededException,
    TapSalesforcePrefetchStopped,
    Client406Error)

LOGGER = singer.get_logger()

# The minimum expiration setting for SF Refresh Tokens is 15 minutes
REFRESH_TOKEN_EXPIRATION_PERIOD = 900


BULK_API_TYPE = "BULK"
REST_API_TYPE = "REST"
BATCH_DESCRIBE_SIZE = 25
MAX_BULK_PREFETCH_STREAMS = 10
DEFAULT_BULK_PREFETCH_STREAMS = 3

STRING_TYPES = set([
    'id',
    'string',
    'picklist',
    'textarea',
    'phone',
    'url',
    'reference',
    'multipicklist',
    'combobox',
    'encryptedstring',
    'email',
    'complexvalue',  # TODO: Unverified
    'masterrecord',
    'datacategorygroupreference',
    'anyType'
])

NUMBER_TYPES = set([
    'double',
    'currency',
    'percent'
])

DATE_TYPES = set([
    'datetime',
    'date'
])

BINARY_TYPES = set([
    'base64',
    'byte'
])

LOOSE_TYPES = set([
    # A calculated field's type can be any of the supported
    # formula data types (see https://developer.salesforce.com/docs/#i1435527)
    'calculated'
])


# The following objects are not supported by the bulk API.
UNSUPPORTED_BULK_API_SALESFORCE_OBJECTS = set(['FieldSecurityClassification',
                                               'WorkStepStatus',
                                               'ShiftStatus',
                                               'WorkOrderStatus',
                                               'WorkOrderLineItemStatus',
                                               'ServiceAppointmentStatus',
                                               'SolutionStatus',
                                               'ContractStatus',
                                               'RecentlyViewed',
                                               'DeclinedEventRelation',
                                               'AcceptedEventRelation',
                                               'TaskStatus',
                                               'PartnerRole',
                                               'TaskPriority',
                                               'CaseStatus',
                                               'UndecidedEventRelation',
                                               'OrderStatus'])

# These objects can have org-specific access issues, rather than a universal
# Bulk API restriction -- some orgs CAN query them successfully. Because of
# that, they are not in UNSUPPORTED_BULK_API_SALESFORCE_OBJECTS above (which
# would hide them from every org). Instead:
#   - At discovery time, Salesforce.check_org_environment_object_accessible()
#     probes each object individually and excludes it only when a permanent
#     licensing restriction is detected.
#   - At sync time, Bulk.query() (via _is_org_environment_batch_failure() in
#     bulk.py) remains as a defense-in-depth fallback that skips a stream
#     only for permanent licensing restrictions. Transient external-service
#     connectivity errors propagate and fail the sync.
# See Blacklisting.md's "Datacloud Objects" section.
ORG_ENVIRONMENT_DEPENDENT_BULK_OBJECTS = set(['DatacloudCompany', 'ExternalEncryptionRootKey'])

# The following objects have certain WHERE clause restrictions so we exclude them.
QUERY_RESTRICTED_SALESFORCE_OBJECTS = set(['Announcement',
                                           'ContentDocumentLink',
                                           'CollaborationGroupRecord',
                                           'Vote',
                                           'IdeaComment',
                                           'FieldDefinition',
                                           'PlatformAction',
                                           'UserEntityAccess',
                                           'RelationshipInfo',
                                           'ContentFolderMember',
                                           'ContentFolderItem',
                                           'SearchLayout',
                                           'SiteDetail',
                                           'EntityParticle',
                                           'OwnerChangeOptionInfo',
                                           'DataStatistics',
                                           'UserFieldAccess',
                                           'PicklistValueInfo',
                                           'RelationshipDomain',
                                           'FlexQueueItem',
                                           'NetworkUserHistoryRecent',
                                           'FieldHistoryArchive',
                                           'RecordActionHistory',
                                           'FlowVersionView',
                                           'FlowVariableView',
                                           'AppTabMember',
                                           'ColorDefinition',
                                           'DatacloudDandBCompany', # Not filterable without a criteria.
                                           'DatacloudAddress', # Transient queries are not implemented
                                           'FlowTestView', # A filter on a reified column is required [FlowDefinitionViewId,DurableId]
                                           'RelatedListColumnDefinition', # A filter on a reified column is required [RelatedListDefinitionId,DurableId],
                                           'RelatedListDefinition', # A filter on a reified column is required [ParentEntityDefinitionId,DurableId],
                                           'ApexTypeImplementor', # A filter on a reified column is required [InterfaceName,DurableId]
                                           'IconDefinition',])

# The following objects are not supported by the query method being used.
QUERY_INCOMPATIBLE_SALESFORCE_OBJECTS = set(['DataType',
                                             'ListViewChartInstance',
                                             'FeedLike',
                                             'OutgoingEmail',
                                             'OutgoingEmailRelation',
                                             'FeedSignal',
                                             'ActivityHistory',
                                             'EmailStatus',
                                             'UserRecordAccess',
                                             'Name',
                                             'AggregateResult',
                                             'OpenActivity',
                                             'ProcessInstanceHistory',
                                             'OwnedContentDocument',
                                             'FolderedContentDocument',
                                             'FeedTrackedChange',
                                             'CombinedAttachment',
                                             'AttachedContentDocument',
                                             'ContentBody',
                                             'NoteAndAttachment',
                                             'LookedUpFromActivity',
                                             'AttachedContentNote',
                                             'QuoteTemplateRichTextData'])

def log_backoff_attempt(details):
    LOGGER.info("ConnectionError detected, triggering backoff: %d try", details.get("tries"))


def field_to_property_schema(field, mdata): # pylint:disable=too-many-branches
    property_schema = {}

    field_name = field['name']
    sf_type = field['type']

    if sf_type in STRING_TYPES:
        property_schema['type'] = "string"
    elif sf_type in DATE_TYPES:
        date_type = {"type": "string", "format": "date-time"}
        string_type = {"type": ["string", "null"]}
        property_schema["anyOf"] = [date_type, string_type]
    elif sf_type == "boolean":
        property_schema['type'] = "boolean"
    elif sf_type in NUMBER_TYPES:
        property_schema['type'] = "number"
    elif sf_type == "address":
        property_schema['type'] = "object"
        property_schema['properties'] = {
            "street": {"type": ["null", "string"]},
            "state": {"type": ["null", "string"]},
            "postalCode": {"type": ["null", "string"]},
            "city": {"type": ["null", "string"]},
            "country": {"type": ["null", "string"]},
            "longitude": {"type": ["null", "number"]},
            "latitude": {"type": ["null", "number"]},
            "geocodeAccuracy": {"type": ["null", "string"]}
        }
    elif sf_type in ("int", "long"):
        property_schema['type'] = "integer"
    elif sf_type == "time":
        property_schema['type'] = "string"
    elif sf_type in LOOSE_TYPES:
        property_schema['type'] = ["null"]
        return property_schema, mdata  # No type = all types
    elif sf_type in BINARY_TYPES:
        mdata = metadata.write(mdata, ('properties', field_name), "inclusion", "unsupported")
        mdata = metadata.write(mdata, ('properties', field_name),
                               "unsupported-description", "binary data")
        return property_schema, mdata
    elif sf_type == 'location':
        # geo coordinates are numbers or objects divided into two fields for lat/long
        property_schema['type'] = ["number", "object", "null"]
        property_schema['properties'] = {
            "longitude": {"type": ["null", "number"]},
            "latitude": {"type": ["null", "number"]}
        }
    elif sf_type == 'json':
        property_schema['type'] = "string"
    else:
        raise TapSalesforceException("Found unsupported type: {}".format(sf_type))

    # The nillable field cannot be trusted
    if field_name != 'Id' and sf_type != 'location' and sf_type not in DATE_TYPES:
        property_schema['type'] = ["null", property_schema['type']]

    return property_schema, mdata

class Salesforce():
    # pylint: disable=too-many-instance-attributes,too-many-arguments,too-many-positional-arguments
    def __init__(self,
                 refresh_token=None,
                 token=None,
                 sf_client_id=None,
                 sf_client_secret=None,
                 quota_percent_per_run=None,
                 quota_percent_total=None,
                 is_sandbox=None,
                 select_fields_by_default=None,
                 default_start_date=None,
                 api_type=None,
                 lookback_window=None,
                 config_path=None,
                 instance_url=None,
                 bulk_prefetch_streams=None):
        self.api_type = api_type.upper() if api_type else None
        self.refresh_token = refresh_token
        self.token = token
        self.config_path = config_path
        self.sf_client_id = sf_client_id
        self.sf_client_secret = sf_client_secret
        self.session = requests.Session()
        for prefix in ('https://', 'http://'):
            self.session.mount(prefix, GatedAdapter())
        self.access_token = None
        self.instance_url = self._normalize_instance_url(instance_url)
        # locked at init: True when instance_url was provided, False for refresh_token flow
        self._use_client_credentials = bool(instance_url)
        self.is_sandbox = is_sandbox is True or (isinstance(is_sandbox, str) and is_sandbox.lower() == 'true')
        if isinstance(quota_percent_per_run, str) and quota_percent_per_run.strip() == '':
            quota_percent_per_run = None
        if isinstance(quota_percent_total, str) and quota_percent_total.strip() == '':
            quota_percent_total = None
        self.quota_percent_per_run = float(
            quota_percent_per_run) if quota_percent_per_run is not None else 25
        self.quota_percent_total = float(
            quota_percent_total) if quota_percent_total is not None else 80
        self.select_fields_by_default = select_fields_by_default is True or (isinstance(select_fields_by_default, str) and select_fields_by_default.lower() == 'true')
        self.default_start_date = default_start_date
        self.rest_requests_attempted = 0
        self._request_count_lock = threading.Lock()
        self.jobs_completed = 0
        self.jobs_submitted = 0 # jobs this run has started, also those not read yet (look-ahead)
        self._jobs_lock = threading.Lock()
        self.login_timer = None
        self.data_url = "{}/services/data/v{}.0/{}"
        self.pk_chunking = False
        self.lookback_window = lookback_window
        self.bulk_prefetch_streams = self._parse_bulk_prefetch_streams(bulk_prefetch_streams)
        self.bulk_prefetcher = None

        # validate start_date
        singer_utils.strptime_to_utc(default_start_date)

    @staticmethod
    def _parse_bulk_prefetch_streams(value):
        if value is None or value == '':
            return DEFAULT_BULK_PREFETCH_STREAMS
        streams_ahead = None
        if isinstance(value, float) and value.is_integer():
            streams_ahead = int(value)
        elif isinstance(value, int) and not isinstance(value, bool):
            streams_ahead = value
        elif isinstance(value, str) and re.fullmatch(r'\s*[+-]?[0-9]+\s*', value):
            streams_ahead = int(value)
        if streams_ahead is None or not 0 <= streams_ahead <= MAX_BULK_PREFETCH_STREAMS:
            raise TapSalesforceException(
                "bulk_prefetch_streams must be a whole number between 0 and {}, was: {}".format(
                    MAX_BULK_PREFETCH_STREAMS, value))
        return streams_ahead

    def prefetch_bulk_jobs(self, catalog_entries, state):
        """Start the Bulk jobs of the first `bulk_prefetch_streams + 1` of the given streams
        (the stream about to be read and the ones after it), so Salesforce builds them while
        earlier streams are read."""
        if self.api_type != BULK_API_TYPE or not self.bulk_prefetch_streams:
            return
        if self.bulk_prefetcher is None:
            self.bulk_prefetcher = BulkPrefetcher(Bulk(self))
        for catalog_entry in itertools.islice(catalog_entries, self.bulk_prefetch_streams + 1):
            self.bulk_prefetcher.prefetch(catalog_entry, self.get_start_date(state, catalog_entry))

    def reserve_job(self):
        """Count a Bulk job this run is about to start (see check_bulk_quota_usage)."""
        with self._jobs_lock:
            self.jobs_submitted += 1

    def release_job(self):
        """Take back a reserve_job() whose job was never created."""
        with self._jobs_lock:
            self.jobs_submitted = max(0, self.jobs_submitted - 1)

    def take_prefetched_bulk_job(self, stream):
        return self.bulk_prefetcher.take(stream) if self.bulk_prefetcher else None

    def prefetched_submission_time(self, stream):
        """Time taken before the prefetched Bulk job of the stream was submitted, or None."""
        return self.bulk_prefetcher.submitted_at(stream) if self.bulk_prefetcher else None

    def close(self):
        if self.bulk_prefetcher:
            self.bulk_prefetcher.close()
        if self.login_timer:
            self.login_timer.cancel()

    @staticmethod
    def _normalize_instance_url(instance_url):
        if not instance_url:
            return instance_url
        if instance_url.startswith('http://'):
            raise TapSalesforceException(
                f"instance_url must use HTTPS: '{instance_url}'")
        if not instance_url.startswith('https://'):
            LOGGER.warning("instance_url missing 'https://' prefix, adding it: '%s'", instance_url)
            instance_url = 'https://' + instance_url
        # Parse the hostname to prevent SSRF via URL tricks (e.g. https://salesforce.com@evil.example)
        hostname = urlparse(instance_url).hostname or ''
        if hostname != 'salesforce.com' and not hostname.endswith('.salesforce.com') and \
                hostname != 'salesforce.mil' and not hostname.endswith('.salesforce.mil'):
            raise TapSalesforceException(
                f"instance_url must be a Salesforce domain "
                f"(e.g. https://<my-domain>.my.salesforce.com), got: '{instance_url}'")
        return instance_url.rstrip('/')

    def _get_standard_headers(self):
        return {"Authorization": "Bearer {}".format(self.access_token)}

    def _write_config(self):
        """Save updated config (with new token) back to config file."""
        with open(self.config_path, 'r', encoding='utf-8') as f:
            config = json.load(f)
        config['refresh_token'] = self.refresh_token
        with open(self.config_path, 'w', encoding='utf-8') as f:
            json.dump(config, f, indent=2)
        LOGGER.info("Updated config file with new refresh token.")

    # pylint: disable=anomalous-backslash-in-string,line-too-long
    def check_rest_quota_usage(self, headers):
        match = re.search('^api-usage=(\d+)/(\d+)$', headers.get('Sforce-Limit-Info'))

        if match is None:
            return

        remaining, allotted = map(int, match.groups())

        LOGGER.info("Used %s of %s daily REST API quota", remaining, allotted)

        percent_used_from_total = (remaining / allotted) * 100
        max_requests_for_run = int((self.quota_percent_per_run * allotted) / 100)

        if percent_used_from_total > self.quota_percent_total:
            total_message = ("Salesforce has reported {}/{} ({:3.2f}%) total REST quota " +
                             "used across all Salesforce Applications. Terminating " +
                             "replication to not continue past configured percentage " +
                             "of {}% total quota.").format(remaining,
                                                           allotted,
                                                           percent_used_from_total,
                                                           self.quota_percent_total)
            raise TapSalesforceQuotaExceededException(total_message)
        elif self.rest_requests_attempted > max_requests_for_run:
            partial_message = ("This replication job has made {} REST requests ({:3.2f}% of " +
                               "total quota). Terminating replication due to allotted " +
                               "quota of {}% per replication.").format(self.rest_requests_attempted,
                                                                       (self.rest_requests_attempted / allotted) * 100,
                                                                       self.quota_percent_per_run)
            raise TapSalesforceQuotaExceededException(partial_message)

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    @backoff.on_exception(backoff.expo,
                          (requests.exceptions.ConnectionError, requests.exceptions.Timeout, Client406Error),
                          max_tries=6,
                          factor=2,
                          giveup=lambda _exception: shutdown_requested(),
                          on_backoff=log_backoff_attempt)
    def _make_request(self, http_method, url, headers=None, body=None, stream=False, params=None):
        # Checked before every attempt, so a retry that was waiting in backoff when the prefetcher
        # shut down does not send a request after it
        if shutdown_requested():
            raise TapSalesforcePrefetchStopped(
                "Bulk prefetch is shutting down, {} {} was not sent".format(http_method, url))
        request_timeout = 5 * 60 # 5 minute request timeout
        try:
            if http_method == "GET":
                LOGGER.info("Making %s request to %s with params: %s", http_method, url, params)
                resp = self.session.get(url,
                                        headers=headers,
                                        stream=stream,
                                        params=params,
                                        timeout=request_timeout,)
            elif http_method == "POST":
                LOGGER.info("Making %s request to %s", http_method, url)
                resp = self.session.post(url,
                                         headers=headers,
                                         data=body,
                                         timeout=request_timeout,)
            else:
                raise TapSalesforceException("Unsupported HTTP method")
        except requests.exceptions.ConnectionError as connection_err:
            LOGGER.error('Took longer than %s seconds to connect to the server', request_timeout)
            raise connection_err
        except requests.exceptions.Timeout as timeout_err:
            LOGGER.error('Took longer than %s seconds to hear from the server', request_timeout)
            raise timeout_err

        if resp.status_code == 406:
            raise Client406Error

        try:
            resp.raise_for_status()
        except RequestException as ex:
            raise ex

        if resp.headers.get('Sforce-Limit-Info') is not None:
            with self._request_count_lock:
                self.rest_requests_attempted += 1
            self.check_rest_quota_usage(resp.headers)

        return resp

    def _login_with_refresh_token(self):
        login_url = ('https://test.salesforce.com/services/oauth2/token'
                     if self.is_sandbox
                     else 'https://login.salesforce.com/services/oauth2/token')
        login_body = {'grant_type': 'refresh_token',
                      'client_id': self.sf_client_id,
                      'client_secret': self.sf_client_secret,
                      'refresh_token': self.refresh_token}

        LOGGER.info("Attempting login via OAuth2 refresh_token flow")
        auth = self._make_request(
            "POST", login_url, body=login_body,
            headers={"Content-Type": "application/x-www-form-urlencoded"}).json()
        self.access_token = auth['access_token']
        self.instance_url = self._normalize_instance_url(auth['instance_url'])
        LOGGER.info("OAuth2 login successful using refresh_token flow")
        new_refresh_token = auth.get('refresh_token')
        if new_refresh_token and new_refresh_token != self.refresh_token:
            LOGGER.info("Refresh token rotation detected. Updating refresh token.")
            self.refresh_token = new_refresh_token
            self._write_config()
        else:
            LOGGER.info("No refresh token rotation detected.")

    def login(self):
        resp = None
        try:
            if self._use_client_credentials:
                login_url = '{}/services/oauth2/token'.format(self.instance_url)
                login_body = {'grant_type': 'client_credentials',
                              'client_id': self.sf_client_id,
                              'client_secret': self.sf_client_secret}
                LOGGER.info("Attempting login via OAuth2 client_credentials flow")
                resp = self._make_request("POST", login_url, body=login_body, headers={"Content-Type": "application/x-www-form-urlencoded"})
                self.access_token = resp.json()['access_token']
                LOGGER.info("OAuth2 login successful using client_credentials flow")
            else:
                self._login_with_refresh_token()
        except Exception as e:
            if self._use_client_credentials and self.refresh_token and isinstance(e, requests.exceptions.HTTPError):
                LOGGER.warning("Client credentials login failed; retrying with the legacy refresh_token flow.")
                self._use_client_credentials = False
                try:
                    self._login_with_refresh_token()
                    return
                except Exception as fallback_error:
                    raise Exception("Client credentials login failed and legacy refresh_token fallback also failed: {}".format(fallback_error)) from fallback_error
            error_message = str(e)
            if resp is None and hasattr(e, 'response') and e.response is not None: #pylint:disable=no-member
                resp = e.response #pylint:disable=no-member
            # NB: requests.models.Response is always falsy here. It is false if status code >= 400
            if isinstance(resp, requests.models.Response):
                error_message = error_message + ", Response from Salesforce: {}".format(resp.text)
            raise Exception(error_message) from e
        finally:
            LOGGER.info("Starting new login timer")
            self.login_timer = threading.Timer(REFRESH_TOKEN_EXPIRATION_PERIOD, self.login)
            self.login_timer.daemon = True # The timer should be a daemon thread so the process exits.
            self.login_timer.start()

    def describe(self):
        """Describes all objects"""
        headers = self._get_standard_headers()
        endpoint = "sobjects"
        url = self.data_url.format(self.instance_url, API_VERSION, endpoint)

        with metrics.http_request_timer("describe") as timer:
            timer.tags['endpoint'] = endpoint
            resp = self._make_request('GET', url, headers=headers)

        return resp.json()

    def batch_describe(self, sobject_names):
        """Describes multiple objects using the Composite Batch API.

        Returns a dict mapping sobject name -> description.
        Raises exception if one or more batch request fails description.
        """
        url = self.data_url.format(self.instance_url, API_VERSION, "composite/batch")
        results = {}

        for i in range(0, len(sobject_names), BATCH_DESCRIBE_SIZE):
            chunk = sobject_names[i:i + BATCH_DESCRIBE_SIZE]
            body = {
                "haltOnError": True,
                "batchRequests": [
                    {
                        "method": "GET",
                        "url": "/services/data/v{}.0/sobjects/{}/describe".format(API_VERSION, name)
                    }
                    for name in chunk
                ]
            }
            headers = self._get_standard_headers()
            headers["Content-Type"] = "application/json"

            with metrics.http_request_timer("describe") as timer:
                timer.tags['endpoint'] = "composite_batch"
                resp = self._make_request('POST', url, headers=headers, body=json.dumps(body))

            resp_json = resp.json()

            if resp_json["hasErrors"]:
                errors = [result["result"] for result in resp_json["results"] if result["statusCode"] != 200]
                raise TapSalesforceException(f"Error(s) contained in composite batch response: {errors}")

            # hasErrors was false but result count is still wrong
            if len(resp_json["results"]) != len(chunk):
                raise TapSalesforceException(f"Composite batch returned {len(resp_json['results'])} results but expected {len(chunk)}")

            for name, result in zip(chunk, resp_json["results"]):
                results[name] = result["result"]

        return results

    def _get_selected_properties(self, catalog_entry):
        mdata = metadata.to_map(catalog_entry['metadata'])
        properties = catalog_entry['schema'].get('properties', {})

        return [k for k in properties.keys()
                if singer.should_sync_field(metadata.get(mdata, ('properties', k), 'inclusion'),
                                            metadata.get(mdata, ('properties', k), 'selected'),
                                            self.select_fields_by_default)]


    def get_start_date(self, state, catalog_entry):
        """
            return start date if state is not provided
            else return bookmark from the state by subtracting lookback if provided
        """
        catalog_metadata = metadata.to_map(catalog_entry['metadata'])
        replication_key = catalog_metadata.get((), {}).get('replication-key')

        # get bookmark value from the state
        bookmark_value = singer.get_bookmark(state, catalog_entry['tap_stream_id'], replication_key)
        sync_start_date = bookmark_value or self.default_start_date

        # if the state contains a bookmark, subtract the lookback window from the bookmark
        if bookmark_value and self.lookback_window:
            sync_start_date = singer_utils.strftime(singer_utils.strptime_with_tz(sync_start_date) - datetime.timedelta(seconds=self.lookback_window))

        return sync_start_date

    def _build_query_string(self, catalog_entry, start_date, end_date=None, order_by_clause=True):
        selected_properties = self._get_selected_properties(catalog_entry)

        query = "SELECT {} FROM {}".format(",".join(selected_properties), catalog_entry['stream'])

        catalog_metadata = metadata.to_map(catalog_entry['metadata'])
        replication_key = catalog_metadata.get((), {}).get('replication-key')

        if replication_key:
            where_clause = " WHERE {} >= {} ".format(
                replication_key,
                start_date)
            if end_date:
                end_date_clause = " AND {} < {}".format(replication_key, end_date)
            else:
                end_date_clause = ""

            order_by = " ORDER BY {} ASC".format(replication_key)
            if order_by_clause:
                return query + where_clause + end_date_clause + order_by

            return query + where_clause + end_date_clause
        else:
            return query

    def query(self, catalog_entry, state):
        if self.api_type == BULK_API_TYPE:
            bulk = Bulk(self)
            return bulk.query(catalog_entry, state)
        elif self.api_type == REST_API_TYPE:
            rest = Rest(self)
            return rest.query(catalog_entry, state)
        else:
            raise TapSalesforceException(
                "api_type should be REST or BULK was: {}".format(
                    self.api_type))

    def get_blacklisted_objects(self):
        # 1. Create a base set of blacklisted objects that includes those that are incompatible with both APIs
        base_blacklisted_objects = QUERY_RESTRICTED_SALESFORCE_OBJECTS.union(QUERY_INCOMPATIBLE_SALESFORCE_OBJECTS)

        # 2. Filter based on API types
        if self.api_type == BULK_API_TYPE:
            # Extend the base set with static bulk unsupported objects.
            # Objects that are unsupported for dynamic reasons (e.g. categorical
            # suffixes like *Share/*Feed/*History/*EventRelation) are not
            # predicted here; Bulk.query() detects the "is not supported by
            # the Bulk API" error at job-creation time and falls back to REST
            # for that stream instead.
            return base_blacklisted_objects.union(UNSUPPORTED_BULK_API_SALESFORCE_OBJECTS)

        elif self.api_type == REST_API_TYPE:
            return base_blacklisted_objects

        else:
            raise TapSalesforceException(
                "api_type should be REST or BULK was: {}".format(
                    self.api_type))

    def check_org_environment_object_accessible(self, object_name):
        """Best-effort discovery-time accessibility probe for an object listed
        in ORG_ENVIRONMENT_DEPENDENT_BULK_OBJECTS, i.e. one whose Bulk API
        queries may fail for org-specific licensing reasons rather than a
        universal restriction.

        Issues a minimal `SELECT Id FROM <object_name> LIMIT 1` REST query
        (not a Bulk API job -- creating and polling a job for a single-row
        discovery-time probe would be needlessly slow and would consume Bulk
        API job quota) and returns:
          - True if the query succeeds, or fails for a reason NOT recognized
            as one of the known org-environment restriction patterns. This is
            a deliberate fail-open default: an unrelated or transient probe
            failure (network blip, momentary rate limit, etc.) must never
            silently remove a stream from discovery for every org.
          - False only when the failure matches a known
            org-environment-restriction pattern (reusing the same detector
            Bulk.query() uses at sync time via _is_org_environment_batch_failure()),
            meaning this specific org cannot query this object at all.

        Standard REST API error responses (what this queryAll endpoint
        returns) put the machine-readable identifier the detector looks for
        (e.g. `DATACLOUD_API_DISABLED_EXCEPTION`) in a dedicated `errorCode`
        field, separate from the free-text, human-readable `message` -- the
        identifier is not guaranteed to appear inside `message` itself. Both
        fields are extracted and combined before being handed to the
        detector so it sees the identifier regardless of which field
        Salesforce put it in.
        """
        url = "{}/services/data/v{}.0/queryAll".format(self.instance_url, API_VERSION)
        params = {"q": "SELECT Id FROM {} LIMIT 1".format(object_name)}
        try:
            self._make_request('GET', url, headers=self._get_standard_headers(), params=params)
            return True
        except RequestException as ex:
            response = getattr(ex, 'response', None)
            message = None
            error_code = None
            if response is not None:
                try:
                    body = response.json()
                    if isinstance(body, list) and body:
                        message = body[0].get('message', '')
                        error_code = body[0].get('errorCode', '')
                    elif isinstance(body, dict):
                        message = body.get('message') or body.get('exceptionMessage')
                        error_code = body.get('errorCode') or body.get('exceptionCode')
                except ValueError:
                    message = response.text

            # Combine errorCode and message so the detector matches whichever
            # field actually carries the identifier (errorCode for the
            # standard REST shape used here, message/exceptionMessage for the
            # Bulk 1.0 job-creation shape also handled by this detector).
            detection_text = ' '.join(filter(None, [error_code, message]))

            if detection_text and _is_org_environment_batch_failure(detection_text):
                LOGGER.warning(
                    "%s: excluding from discovery -- not queryable in this "
                    "organization's current environment (%s).",
                    object_name, message or error_code)
                return False

            LOGGER.warning(
                "%s: accessibility probe failed for an unrecognized reason; "
                "including the stream in discovery by default. Error: %s",
                object_name, message or error_code or str(ex))
            return True

    # pylint: disable=line-too-long
    def get_blacklisted_fields(self):
        if self.api_type == BULK_API_TYPE:
            return {('EntityDefinition', 'RecordTypesSupported'): "this field is unsupported by the Bulk API."}
        elif self.api_type == REST_API_TYPE:
            return {}
        else:
            raise TapSalesforceException(
                "api_type should be REST or BULK was: {}".format(
                    self.api_type))

    def get_window_end_date(self, start_date, end_date):
        # to update end_date, substract 'half_day_range' (i.e. half of the days between start_date and end_date)
        # when the 'half_day_range' is an odd number, we will round down to the nearest integer because of the '//'
        half_day_range = (end_date - start_date) // 2

        if half_day_range.days == 0:
            raise TapSalesforceException(
                "Attempting to query by 0 day range, this would cause infinite looping.")

        return end_date - half_day_range
