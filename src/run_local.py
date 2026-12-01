"""Run the WHOLE pipeline on one machine, without Airflow (handy for testing).

    python -m src.run_local --raw data/raw --workdir data/run_full
    python -m src.run_local --raw data/sample --workdir data/run_sample --export-csv
"""
import argparse
import logging
import time
from pathlib import Path

from src.extract import run_extract
from src.quality import run_quality
from src.transform import run_transform, run_validate


def main():
    parser = argparse.ArgumentParser(description="Run extract -> validate -> transform -> quality")
    parser.add_argument("--raw", default="data/raw")
    parser.add_argument("--workdir", default="data/run")
    parser.add_argument("--export-csv", action="store_true",
                        help="also write cleaned CSVs (utf-8-sig) to <workdir>/cleaned_data")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    work = Path(args.workdir)
    staging, clean, star = work / "staging", work / "clean", work / "star"
    rejected, quality = work / "rejected", work / "quality"

    steps = [
        ("extract", lambda: run_extract(args.raw, staging)),
        ("validate", lambda: run_validate(staging, quality)),
        ("transform", lambda: run_transform(staging, clean, star, rejected,
                                            export_csv=args.export_csv,
                                            csv_dir=work / "cleaned_data")),
        ("quality", lambda: run_quality(star, clean, quality)),
    ]
    for name, step in steps:
        started = time.time()
        step()
        print(f"[OK] {name:<10} {time.time() - started:6.1f}s")


if __name__ == "__main__":
    main()
