"""Basic tests for the extract stage (a starting point for the QA owner)."""
import pandas as pd
import pytest
import requests

from src.extract import ExtractError, extract_csv
from src.extract import api_extractor
from src.extract.config import SOURCES


def write_customers(folder, rows, columns=None):
    columns = columns or SOURCES["customers"]["columns"]
    pd.DataFrame(rows, columns=columns).to_csv(
        folder / SOURCES["customers"]["file"], index=False)


def test_missing_file_raises(tmp_path):
    with pytest.raises(ExtractError, match="not found"):
        extract_csv("customers", tmp_path)


def test_missing_column_raises(tmp_path):
    write_customers(tmp_path, [["a", "b", "01037", "sao paulo"]],
                    columns=["customer_id", "customer_unique_id",
                             "customer_zip_code_prefix", "customer_city"])
    with pytest.raises(ExtractError, match="missing columns"):
        extract_csv("customers", tmp_path)


def test_zip_code_keeps_leading_zero(tmp_path):
    write_customers(tmp_path, [["a", "b", "01037", "sao paulo", "SP"]])
    df = extract_csv("customers", tmp_path)
    assert df.loc[0, "customer_zip_code_prefix"] == "01037"


def test_api_uses_fallback_when_all_attempts_fail(tmp_path, monkeypatch):
    def boom(*args, **kwargs):
        raise requests.ConnectionError("network down")

    monkeypatch.setattr(api_extractor.requests, "get", boom)
    monkeypatch.setattr(api_extractor.time, "sleep", lambda s: None)
    fallback = tmp_path / "fallback.json"
    fallback.write_text('{"rates": {"BRL": 5.0}, "date": "2026-01-01"}')

    data = api_extractor.fetch_json("http://x", retries=2, fallback_path=fallback)
    assert data["rates"]["BRL"] == 5.0


def test_api_raises_when_no_fallback(tmp_path, monkeypatch):
    def boom(*args, **kwargs):
        raise requests.ConnectionError("network down")

    monkeypatch.setattr(api_extractor.requests, "get", boom)
    monkeypatch.setattr(api_extractor.time, "sleep", lambda s: None)
    with pytest.raises(ExtractError):
        api_extractor.fetch_json("http://x", retries=2)
