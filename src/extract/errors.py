"""Custom exceptions for the extract stage."""


class ExtractError(Exception):
    """Raised when a source cannot be read or does not look as expected.

    The Airflow task fails on this exception, so the retry / alert logic
    of the DAG kicks in.
    """
