"""Run from the terminal:  python -m src.extract --sample"""
import argparse
import logging

from . import make_sample, run_extract

parser = argparse.ArgumentParser(description="Olist extract stage")
parser.add_argument("--raw", default=None, help="folder with the raw CSV files")
parser.add_argument("--staging", default=None, help="folder for staged output")
parser.add_argument("--sample", action="store_true", help="also build the 1000-order sample")
parser.add_argument("--with-api", action="store_true", help="also call the REST API")
args = parser.parse_args()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
manifest = run_extract(args.raw, args.staging, args.with_api)
print({k: v["rows"] for k, v in manifest.items()})
if args.sample:
    print(make_sample(args.raw))
