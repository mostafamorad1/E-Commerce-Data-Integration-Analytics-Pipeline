"""Custom exceptions for the validate / transform stages."""


class ValidationError(Exception):
    """Raised when raw data is structurally wrong (schema, types, keys)."""
