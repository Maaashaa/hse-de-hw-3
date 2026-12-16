from apache/airflow:2.10.5-python3.11
user airflow
copy requirements.txt /tmp/dbt-requirements.txt
run python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
       -r /tmp/dbt-requirements.txt
