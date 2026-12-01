class QualityError(Exception):
    """Raised when a critical data-quality check fails (the DAG task must fail)."""
