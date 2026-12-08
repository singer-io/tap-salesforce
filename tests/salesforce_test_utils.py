"""Independent Salesforce capability checks shared by integration tests."""
import json
import os
import tempfile

from tap_salesforce.salesforce import Salesforce

_TEST_ORG_SOBJECT_NAMES = {}


def get_test_org_sobject_names(properties, credentials):
    instance_url = properties['instance_url']
    if instance_url not in _TEST_ORG_SOBJECT_NAMES:
        with tempfile.TemporaryDirectory() as temp_dir:
            config_path = os.path.join(temp_dir, 'config.json')
            with open(config_path, 'w', encoding='utf-8') as config_file:
                json.dump({**credentials, **properties}, config_file)
            sf = Salesforce(
                refresh_token=credentials['refresh_token'],
                sf_client_id=credentials['client_id'],
                sf_client_secret=credentials['client_secret'],
                instance_url=instance_url,
                is_sandbox=properties['is_sandbox'],
                default_start_date=properties['start_date'],
                api_type=properties['api_type'],
                config_path=config_path)
            try:
                sf.login()
                _TEST_ORG_SOBJECT_NAMES[instance_url] = {
                    sobject['name'] for sobject in sf.describe()['sobjects']
                }
            finally:
                if sf.login_timer:
                    sf.login_timer.cancel()

    return _TEST_ORG_SOBJECT_NAMES[instance_url]
