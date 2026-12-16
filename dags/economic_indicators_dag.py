from datetime import timedelta
import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from src import pipeline

@dag(
    dag_id="economic_indicators_etl",
    description="World Bank indicators incremental ETL",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "maria",
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    params={
        "batch_id": Param(
            "batch_001",
            type="string",
            pattern="^batch_[a-zA-Z0-9_]+$",
        )
    },
    tags=["world-bank", "etl", "postgresql"],
)
def economic_indicators_etl():

    @task
    def init_storage():
        pipeline.init_storage()

    @task
    def extract_to_stg():
        context = get_current_context()
        batch_id = context["params"]["batch_id"]
        return pipeline.extract_to_stg(batch_id)

    @task(retries=0)
    def validate_batch(batch_id):
        return pipeline.validate_batch(batch_id)

    @task
    def run_dbt(batch_id):
        pipeline.run_dbt()
        return batch_id

    @task
    def load_to_ods(batch_id):
        return pipeline.load_to_ods(batch_id)

    @task(retries=0)
    def check_ods(batch_id):
        pipeline.check_ods(batch_id)

    @task
    def sync_history():
        pipeline.sync_history()

    @task
    def build_mart():
        pipeline.run_dbt(
            selector="path:models/marts"
        )

    @task(retries=0)
    def test_mart():
        pipeline.run_dbt(
            selector="path:tests",
            command="test",
        )

    storage = init_storage()
    extracted = extract_to_stg()
    validated = validate_batch(extracted)
    transformed = run_dbt(validated)
    loaded = load_to_ods(transformed)
    checked = check_ods(loaded)
    history = sync_history()

    mart = build_mart()
    tested = test_mart()

    checked >> history >> mart >> tested

    storage >> extracted


economic_indicators_etl()
