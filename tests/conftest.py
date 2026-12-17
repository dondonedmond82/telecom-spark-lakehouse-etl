import csv
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from telecom_lakehouse.config import Config  # noqa: E402
from telecom_lakehouse.spark import get_spark  # noqa: E402
from telecom_lakehouse.storage import Lakehouse  # noqa: E402

# Tests use Parquet by default so they run without downloading Delta Lake JARs.
# Set TEST_TABLE_FORMAT=delta to run them against Delta Lake.
TABLE_FORMAT = os.environ.get("TEST_TABLE_FORMAT", "parquet")


@pytest.fixture(scope="session")
def spark():
    cfg = Config(table_format=TABLE_FORMAT, shuffle_partitions=2)
    session = get_spark(cfg, app_name="tests", master="local[2]")
    yield session
    session.stop()


@pytest.fixture
def cfg(tmp_path):
    return Config(
        lakehouse_root=str(tmp_path / "lake"),
        landing_root=str(tmp_path / "landing"),
        table_format=TABLE_FORMAT,
        shuffle_partitions=2,
        max_error_rate=0.5,
    )


@pytest.fixture
def lake(spark, cfg):
    return Lakehouse(spark, cfg.lakehouse_root, cfg.table_format)


def write_landing_csv(cfg, source: str, batch_date: str, rows: list[dict]) -> None:
    folder = Path(cfg.landing_root) / source / batch_date
    folder.mkdir(parents=True, exist_ok=True)
    with open(folder / "part-0.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
