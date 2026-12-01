"""Folders used by the validate / transform / quality stages.

Same idea as the extract config: paths come from environment variables so
Airflow / Docker can change them without touching the code.
"""
import os
from pathlib import Path

from src.extract.config import STAGING_DIR  # noqa: F401  (re-exported on purpose)

CLEAN_DIR = Path(os.getenv("CLEAN_DIR", "data/clean"))
STAR_DIR = Path(os.getenv("STAR_DIR", "data/star"))
REJECT_DIR = Path(os.getenv("REJECT_DIR", "data/rejected"))
QUALITY_DIR = Path(os.getenv("QUALITY_DIR", "data/quality"))
CLEAN_CSV_DIR = Path(os.getenv("CLEAN_CSV_DIR", "data/cleaned_data"))

# Brazil bounding box used to drop impossible coordinates (geolocation).
BRAZIL_LAT = (-34.0, 6.0)
BRAZIL_LNG = (-74.0, -34.0)

# Share of bad records above which validation FAILS instead of warning.
# 2% matches the "data quality pass rate >= 98%" KPI of the project plan.
MAX_VIOLATION_RATE = 0.02

# The Olist translation file misses these two categories (Milestone 4).
EXTRA_TRANSLATIONS = {
    "pc_gamer": "pc_gamer",
    "portateis_cozinha_e_preparadores_de_alimentos": "portable_kitchen_and_food_preparers",
}

# Hand-made fixes for city values that normalisation cannot solve alone.
CITY_FIXES = {
    "sbc": "sao bernardo do campo",
    "sp": "sao paulo",
}

BRAZIL_STATES = [
    "ac", "al", "am", "ap", "ba", "ce", "df", "es", "go", "ma", "mg", "ms", "mt",
    "pa", "pb", "pe", "pi", "pr", "rj", "rn", "ro", "rr", "rs", "sc", "se", "sp", "to",
]
