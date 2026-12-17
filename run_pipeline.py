"""Entry script for spark-submit, e.g.:

    spark-submit --packages io.delta:delta-spark_2.12:3.2.0 run_pipeline.py run --date 2025-06-01
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from telecom_lakehouse.pipeline import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
