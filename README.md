# Olist E-Commerce Data Pipeline (DEPI) - Extract / Validate / Transform / Quality

    pip install -r requirements.txt
    python -m src.run_local --raw data/raw --workdir data/run_full      # whole pipeline, no Airflow
    python -m src.run_local --raw data/sample --workdir data/run_sample # fast check on 1000 orders
    python -m pytest -q --cov=src tests
    python -m flake8 --max-line-length=100 src tests

Put the 9 raw Olist CSV files in data/raw/ (they are not committed).
Full explanation of every file, function and decision (Arabic): docs/EXPLANATION_AR.md (or .html).

Stages and owners: extract (Sara) -> validate/transform/quality (Mariam) -> load (Jannat) -> DAG (Mostafa).
