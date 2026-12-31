"""A result file that breaks or stalls mid-download is fetched again instead of failing the stream.

A Bulk query result file can be up to 1 GB, so one dropped connection must not cost the whole stream.
Nothing is read from a file until it is fully downloaded, so a retry cannot emit a record twice.
"""
import unittest
from unittest import mock

import requests

from tap_salesforce.salesforce import Salesforce
from tap_salesforce.salesforce.bulk import Bulk, RESULT_DOWNLOAD_MAX_TRIES

RESULT_LIST_XML = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<result-list xmlns="http://www.force.com/2009/06/asyncapi/dataload">'
    '<result>752AAA</result><result>752BBB</result>'
    '</result-list>'
)
FILES = {'752AAA': 'Id,Name\r\n001,Alice\r\n002,Bob\r\n', '752BBB': 'Id,Name\r\n003,Carol\r\n'}
CATALOG_ENTRY = {'stream': 'Contact', 'tap_stream_id': 'Contact'}


def _make_sf():
    sf = Salesforce(refresh_token='r', sf_client_id='c', sf_client_secret='s',
                    default_start_date='2021-01-01T00:00:00Z', api_type='BULK')
    sf.access_token = 'token'
    sf.instance_url = 'https://sf.example.com'
    return sf


def _result_response(body, fail_with=None):
    """Streams half the body, then raises `fail_with` (if given), like a connection that drops mid-download."""
    resp = mock.MagicMock()

    def iter_content(*_args, **_kwargs):
        yield body[:len(body) // 2]
        if fail_with:
            raise fail_with
        yield body[len(body) // 2:]

    resp.iter_content.side_effect = iter_content
    return resp


def _drain(failures):
    """Read the batch; `failures` maps a result id to the list of exceptions its successive downloads raise."""
    sf = _make_sf()
    attempts = {}

    def make_request(_method, url, **_kwargs):
        if url.endswith('/result'):
            resp = mock.MagicMock()
            resp.text = RESULT_LIST_XML
            return resp
        result_id = url.rsplit('/', 1)[-1]
        attempt = attempts[result_id] = attempts.get(result_id, 0) + 1
        errors = failures.get(result_id, [])
        return _result_response(FILES[result_id], errors[attempt - 1] if attempt <= len(errors) else None)

    with mock.patch('csv.field_size_limit'), \
            mock.patch('backoff._sync.time.sleep'), \
            mock.patch.object(sf, '_make_request', side_effect=make_request):
        return list(Bulk(sf).get_batch_results('750', '751', CATALOG_ENTRY)), attempts


class TestResultDownloadRetry(unittest.TestCase):

    def test_broken_download_is_retried_without_duplicates(self):
        for error in (requests.exceptions.ChunkedEncodingError('Response ended prematurely'),
                      requests.exceptions.ConnectionError('Read timed out.'),
                      requests.exceptions.ReadTimeout('Read timed out.')):
            with self.subTest(error=type(error).__name__):
                records, attempts = _drain({'752AAA': [error]})

                self.assertEqual([r['Id'] for r in records], ['001', '002', '003'])
                self.assertEqual(attempts, {'752AAA': 2, '752BBB': 1})

    def test_only_the_broken_file_is_downloaded_again(self):
        records, attempts = _drain({'752BBB': [requests.exceptions.ChunkedEncodingError('cut')] * 2})

        self.assertEqual([r['Id'] for r in records], ['001', '002', '003'])
        self.assertEqual(attempts, {'752AAA': 1, '752BBB': 3})

    def test_gives_up_after_the_last_attempt_and_emits_no_partial_file(self):
        failures = {'752BBB': [requests.exceptions.ChunkedEncodingError('cut')] * RESULT_DOWNLOAD_MAX_TRIES}
        sf = _make_sf()
        emitted = []

        def make_request(_method, url, **_kwargs):
            if url.endswith('/result'):
                resp = mock.MagicMock()
                resp.text = RESULT_LIST_XML
                return resp
            result_id = url.rsplit('/', 1)[-1]
            return _result_response(FILES[result_id], failures.get(result_id, [None])[0])

        with mock.patch('csv.field_size_limit'), \
                mock.patch('backoff._sync.time.sleep'), \
                mock.patch.object(sf, '_make_request', side_effect=make_request):
            with self.assertRaises(requests.exceptions.ChunkedEncodingError):
                for rec in Bulk(sf).get_batch_results('750', '751', CATALOG_ENTRY):
                    emitted.append(rec['Id'])

        # the complete first file was emitted; nothing of the broken second file was
        self.assertEqual(emitted, ['001', '002'])

    def test_http_errors_are_not_retried(self):
        error = requests.exceptions.HTTPError('400 Client Error')
        sf = _make_sf()
        calls = []

        def make_request(_method, url, **_kwargs):
            calls.append(url)
            if url.endswith('/result'):
                resp = mock.MagicMock()
                resp.text = RESULT_LIST_XML
                return resp
            raise error

        with mock.patch('csv.field_size_limit'), \
                mock.patch('backoff._sync.time.sleep'), \
                mock.patch.object(sf, '_make_request', side_effect=make_request):
            with self.assertRaises(requests.exceptions.HTTPError):
                list(Bulk(sf).get_batch_results('750', '751', CATALOG_ENTRY))

        self.assertEqual(len([c for c in calls if '/result/' in c]), 1)
