"""Schemas of the raw files in the landing zone.

Raw fields are read as strings so that no bad value is lost at ingestion;
types are enforced in the silver layer, where failures can be quarantined.
"""

from pyspark.sql.types import StringType, StructField, StructType


def _strings(*names: str) -> StructType:
    return StructType([StructField(n, StringType(), True) for n in names])


# Voice and SMS call detail records (CDRs) exported by the mobile switching centres
CDR_RAW = _strings(
    "record_id", "record_type", "call_ref", "partial_seq", "is_last_partial",
    "calling_number", "called_number", "start_time", "duration_sec",
    "cell_id", "switch_id", "charge_xaf",
)

# Mobile data sessions from the packet core (JSON lines)
DATA_SESSIONS_RAW = _strings(
    "session_id", "msisdn", "start_time", "end_time", "bytes_up", "bytes_down",
    "cell_id", "rat", "apn", "charge_xaf", "_corrupt_record",
)

# Daily subscriber snapshot from the CRM / billing system
CUSTOMERS_RAW = _strings(
    "customer_id", "msisdn", "full_name", "date_of_birth", "segment", "tariff_plan",
    "activation_date", "region", "status",
)

# Radio network inventory
CELLS_RAW = _strings("cell_id", "site_id", "region", "latitude", "longitude", "technology")

SOURCES = {
    "cells": {"subdir": "cells", "format": "csv", "schema": CELLS_RAW},
    "customers": {"subdir": "customers", "format": "csv", "schema": CUSTOMERS_RAW},
    "cdr": {"subdir": "cdr", "format": "csv", "schema": CDR_RAW},
    "data_sessions": {"subdir": "data_sessions", "format": "json", "schema": DATA_SESSIONS_RAW},
}
