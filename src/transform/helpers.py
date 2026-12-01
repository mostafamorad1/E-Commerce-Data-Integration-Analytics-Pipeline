"""Small reusable cleaning helpers used by every clean_* function."""
import logging
import re
import unicodedata

import pandas as pd

from .config import BRAZIL_STATES, CITY_FIXES

log = logging.getLogger(__name__)

_SEPARATORS = re.compile(r"\s*(?:/|\\|,|\s-\s|\()\s*")
_TRAILING_STATE = re.compile(r"\s*-\s*(?:" + "|".join(BRAZIL_STATES) + r")$")
_QUOTE_LOOKALIKES = str.maketrans({"´": "'", "`": "'", "’": "'", "‘": "'"})


def map_unique(series, func):
    """Apply `func` once per distinct value (fast on big columns)."""
    mapping = {value: func(value) for value in series.dropna().unique()}
    return series.map(mapping).astype("str")


def strip_accents(text):
    """'são paulo' -> 'sao paulo'."""
    decomposed = unicodedata.normalize("NFKD", text.translate(_QUOTE_LOOKALIKES))
    return decomposed.encode("ascii", "ignore").decode("ascii")


def normalize_city_value(value):
    """Return one clean, comparable city name.

    Steps: remove accents -> lower case -> keep only the part before
    '/', '\\', ',', ' - ' or '(' -> drop a trailing '-uf' -> collapse
    spaces -> 'unknown' if there are no letters -> apply manual fixes.
    Hyphens/apostrophes INSIDE a name are kept ('mogi-guacu', "dias d'avila").
    """
    text = strip_accents(str(value)).lower().strip()
    text = _SEPARATORS.split(text, maxsplit=1)[0]
    text = _TRAILING_STATE.sub("", text)
    text = re.sub(r"\s+", " ", text).strip(" .'-")
    if not re.search("[a-z]", text):
        return "unknown"
    return CITY_FIXES.get(text, text)


def normalize_city(series):
    return map_unique(series, normalize_city_value)


def fix_zip(series):
    """Keep digits only and left-pad to 5 characters ('1037' -> '01037')."""
    return series.str.strip().str.replace(r"\D", "", regex=True).str.zfill(5)


def to_datetime(series, label):
    """Convert text to datetime. Bad/missing values become NaT (never invented)."""
    converted = pd.to_datetime(series, errors="coerce")
    created = int(converted.isna().sum() - series.isna().sum())
    if created > 0:
        log.warning("%s: %d values could not be parsed as dates (set to NaT)", label, created)
    return converted


def record_rejects(rejects, name, rows, reason):
    """Remember dropped rows (with the reason) so they can be saved and audited."""
    if rejects is None or rows is None or len(rows) == 0:
        return
    tagged = rows.copy()
    tagged["reject_reason"] = reason
    rejects[name] = pd.concat([rejects[name], tagged]) if name in rejects else tagged
    log.warning("[%s] rejected %d rows: %s", name, len(rows), reason)
