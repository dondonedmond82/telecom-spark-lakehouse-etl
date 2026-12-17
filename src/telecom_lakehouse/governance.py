"""Data governance: phone number normalisation, pseudonymisation and masking.

Phone numbers (MSISDNs) are personal data. Silver and gold tables keep only a
salted SHA-256 key, so analysts can count and join subscribers without seeing
their numbers. Quarantined rows keep a masked number for troubleshooting.

The number plan below is simplified for the synthetic data in this project
(country code 236, 8-digit national numbers starting with 7).
"""

from __future__ import annotations

import logging
import os

from pyspark.sql import Column
from pyspark.sql import functions as F

log = logging.getLogger(__name__)

COUNTRY_CODE = "236"
ONNET_PREFIXES = ("75", "77")        # synthetic "own network" prefixes
DEV_SALT = "dev-only-salt-change-me"


def get_salt(env_var: str) -> str:
    salt = os.environ.get(env_var)
    if not salt:
        log.warning("%s is not set: using a development salt. Set a secret salt in production.",
                    env_var)
        return DEV_SALT
    return salt


def _digits(col: Column) -> Column:
    d = F.regexp_replace(col, r"[^0-9]", "")
    return F.regexp_replace(d, r"^00", "")          # 00236... -> 236...


def normalize_msisdn(col: Column) -> Column:
    """Subscriber number in international format (2367XXXXXXX), or null if invalid."""
    d = _digits(col)
    return (
        F.when(d.rlike(r"^7[0-9]{7}$"), F.concat(F.lit(COUNTRY_CODE), d))
        .when(d.rlike(r"^2367[0-9]{7}$"), d)
        .otherwise(F.lit(None).cast("string"))
    )


def normalize_any_number(col: Column) -> Column:
    """Any dialled number: national numbers get the country code; foreign numbers are kept."""
    d = _digits(col)
    return (
        F.when(d.rlike(r"^[0-9]{8}$"), F.concat(F.lit(COUNTRY_CODE), d))
        .when(d.rlike(r"^[0-9]{9,15}$"), d)
        .otherwise(F.lit(None).cast("string"))
    )


def is_onnet(normalized: Column) -> Column:
    prefixes = [F.lit(COUNTRY_CODE + p) for p in ONNET_PREFIXES]
    cond = F.lit(False)
    for p in prefixes:
        cond = cond | normalized.startswith(p)
    return F.coalesce(cond, F.lit(False))


def pseudonymize(col: Column, salt: str) -> Column:
    """Salted SHA-256 hash. Same number + same salt -> same key; null stays null."""
    return F.sha2(F.concat(F.lit(salt), col), 256)


def mask(col: Column) -> Column:
    """Keep only the last two digits, e.g. 23675123456 -> ***56."""
    d = F.regexp_replace(col, r"[^0-9]", "")
    return F.when(col.isNull(), F.lit(None).cast("string")) \
        .otherwise(F.concat(F.lit("***"), F.substring(d, -2, 2)))
