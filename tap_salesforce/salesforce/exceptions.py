# pylint: disable=super-init-not-called

class TapSalesforceException(Exception):
    pass

class TapSalesforceQuotaExceededException(TapSalesforceException):
    pass

class TapSalesforceBulkAPIDisabledException(TapSalesforceException):
    pass

class Client406Error(Exception):
    pass

class TapSalesforcePrefetchStopped(TapSalesforceException):
    pass

class TapSalesforceSubmissionUnknown(TapSalesforceException):
    """Adding the batch failed in a way that does not show whether Salesforce created it."""
