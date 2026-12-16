import hashlib
import json
import logging
import re
from contextlib import closing
from datetime import date
from pathlib import Path

import psycopg2
from airflow.hooks.base import BaseHook

ROOT = Path("/opt/airflow")
logger = logging.getLogger(__name__)


def get_connection():
    connection = BaseHook.get_connection("macro_db")
    return psycopg2.connect(
        host=connection.host,
        port=connection.port,
        dbname=connection.schema,
        user=connection.login,
        password=connection.password,
    )


def init_storage():
    with closing(get_connection()) as conn, conn, conn.cursor() as cur:
        for filename in (
            "01_create_tables.sql",
            "03_create_history.sql",
        ):
            cur.execute((ROOT / "sql" / filename).read_text())

    logger.info("Storage initialized")


def extract_to_stg(batch_id):
    if not re.fullmatch(r"batch_[a-zA-Z0-9_]+", batch_id):
        raise ValueError("Invalid batch_id")

    path = ROOT / "sample_data" / f"{batch_id}.json"
    raw = path.read_bytes()
    batch = json.loads(raw)

    if batch["batch_id"] != batch_id:
        raise ValueError("Batch identifier mismatch")

    batch_order = batch["batch_order"]
    records = batch["records"]
    source_date = date.fromisoformat(batch["source_updated_at"])
    input_hash = hashlib.sha256(raw).hexdigest()

    if type(batch_order) is not int or batch_order <= 0:
        raise ValueError("Invalid batch_order")

    if not isinstance(records, list) or not records:
        raise ValueError("Empty or invalid batch")

    with closing(get_connection()) as conn, conn, conn.cursor() as cur:
        cur.execute(
            """
            select input_hash
            from etl.batch_inputs
            where batch_id = %s
            """,
            (batch_id,),
        )
        existing = cur.fetchone()

        if existing:
            if existing[0] != input_hash:
                raise ValueError("Existing batch has changed")

            logger.info("Batch %s already exists in STG", batch_id)
            return batch_id

        cur.execute(
            """
            insert into etl.batch_inputs (
                batch_id,
                batch_order,
                source_updated_at,
                input_hash,
                row_count
            )
            values (%s, %s, %s, %s, %s)
            """,
            (
                batch_id,
                batch_order,
                source_date,
                input_hash,
                len(records),
            ),
        )

        cur.execute(
            """
            insert into stg.economic_indicators_raw (
                batch_id,
                row_num,
                payload
            )
            select
                %s,
                ordinality::integer,
                record
            from jsonb_array_elements(
                (%s::jsonb) -> 'records'
            ) with ordinality as r(record, ordinality)
            """,
            (batch_id, raw.decode("utf-8")),
        )

    logger.info(
        "STG: batch=%s, loaded rows=%s",
        batch_id,
        len(records),
    )

    return batch_id


def validate_batch(batch_id):
    with closing(get_connection()) as conn, conn, conn.cursor() as cur:
        cur.execute(
            """
            select count(*)
            from stg.economic_indicators_raw
            where batch_id = %s
              and (
                  coalesce(payload ->> 'countryiso3code', '')
                      !~ '^[A-Z]{3}$'
                  or coalesce(
                      btrim(payload #>> '{country,value}'), ''
                  ) = ''
                  or coalesce(payload #>> '{indicator,id}', '')
                      !~ '^[A-Za-z0-9._-]{1,50}$'
                  or coalesce(
                      btrim(payload #>> '{indicator,value}'), ''
                  ) = ''
                  or coalesce(payload ->> 'date', '')
                      !~ '^[0-9]{4}$'
                  or (payload ->> 'date')
                      not between '1900' and '2100'
                  or coalesce(
                      jsonb_typeof(payload -> 'value'), 'missing'
                  ) not in ('number', 'null')
              )
            """,
            (batch_id,),
        )

        invalid_rows = cur.fetchone()[0]

        if invalid_rows:
            raise ValueError(
                f"Invalid mandatory fields or types: {invalid_rows}"
            )

        logger.info("Mandatory fields and types: PASSED")

        cur.execute(
            """
            select count(*)
            from (
                select
                    payload ->> 'countryiso3code',
                    payload #>> '{indicator,id}',
                    payload ->> 'date'
                from stg.economic_indicators_raw
                where batch_id = %s
                group by 1, 2, 3
                having count(*) > 1
            ) duplicates
            """,
            (batch_id,),
        )

        duplicate_keys = cur.fetchone()[0]

        if duplicate_keys:
            raise ValueError(
                f"Duplicate business keys: {duplicate_keys}"
            )

        logger.info("Business key uniqueness: PASSED")

    return batch_id


def load_to_ods(batch_id):
    with closing(get_connection()) as conn, conn, conn.cursor() as cur:
        cur.execute(
            """
            select 1
            from etl.processed_batches
            where batch_id = %s
            """,
            (batch_id,),
        )

        if cur.fetchone():
            logger.info(
                "Batch %s already processed. ODS unchanged.",
                batch_id,
            )
            return batch_id

        cur.execute(
            """
            select
                count(*) filter (
                    where o.country_code is null
                ),
                count(*) filter (
                    where o.country_code is not null
                      and s.batch_order > o.last_batch_order
                      and row(
                          s.country_name,
                          s.indicator_name,
                          s.value
                      ) is distinct from row(
                          o.country_name,
                          o.indicator_name,
                          o.value
                      )
                )
            from stg.economic_indicators_typed s
            left join ods.economic_indicators o
                using (country_code, indicator_code, year)
            where s.batch_id = %s
            """,
            (batch_id,),
        )

        inserted_rows, updated_rows = cur.fetchone()

        cur.execute(
            """
            insert into ods.economic_indicators as target (
                country_code,
                country_name,
                indicator_code,
                indicator_name,
                year,
                value,
                source_updated_at,
                last_batch_id,
                last_batch_order
            )
            select
                country_code,
                country_name,
                indicator_code,
                indicator_name,
                year,
                value,
                source_updated_at,
                batch_id,
                batch_order
            from stg.economic_indicators_typed
            where batch_id = %s
            on conflict (country_code, indicator_code, year)
            do update set
                country_name = excluded.country_name,
                indicator_name = excluded.indicator_name,
                value = excluded.value,
                source_updated_at = excluded.source_updated_at,
                last_batch_id = excluded.last_batch_id,
                last_batch_order = excluded.last_batch_order,
                loaded_at = current_timestamp
            where excluded.last_batch_order
                > target.last_batch_order
            """,
            (batch_id,),
        )

        cur.execute(
            """
            insert into etl.processed_batches (
                batch_id,
                inserted_rows,
                updated_rows
            )
            values (%s, %s, %s)
            """,
            (batch_id, inserted_rows, updated_rows),
        )

    logger.info(
        "ODS: batch=%s, inserted=%s, business updates=%s",
        batch_id,
        inserted_rows,
        updated_rows,
    )

    return batch_id


def check_ods(batch_id):
    with closing(get_connection()) as conn, conn, conn.cursor() as cur:
        cur.execute(
            """
            select
                count(*),
                count(distinct (
                    country_code,
                    indicator_code,
                    year
                ))
            from ods.economic_indicators
            """
        )

        total, unique_keys = cur.fetchone()

        if total == 0:
            raise ValueError("ODS is empty")

        if total != unique_keys:
            raise ValueError("Duplicate keys in ODS")

        cur.execute(
            """
            select count(*)
            from ods.economic_indicators
            where country_code is null
               or country_name is null
               or indicator_code is null
               or indicator_name is null
               or year is null
               or year not between 1900 and 2100
            """
        )

        invalid_rows = cur.fetchone()[0]

        if invalid_rows:
            raise ValueError(
                f"Invalid rows in ODS: {invalid_rows}"
            )

        cur.execute(
            """
            select count(*)
            from etl.processed_batches
            where batch_id = %s
            """,
            (batch_id,),
        )

        if cur.fetchone()[0] != 1:
            raise ValueError("Batch processing is not registered")

        logger.info(
            "ODS quality: PASSED, rows=%s, unique keys=%s, "
            "invalid rows=%s",
            total,
            unique_keys,
            invalid_rows,
        )


def sync_history():
    with closing(get_connection()) as conn, conn, conn.cursor() as cur:
        cur.execute(
            (ROOT / "sql" / "04_sync_history.sql").read_text()
        )

        for notice in conn.notices:
            logger.info(notice.strip())

        cur.execute(
            """
            select
                count(*),
                count(*) filter (where is_current),
                count(*) filter (where not is_current)
            from ods.economic_indicators_history
            """
        )

        total, current, closed = cur.fetchone()

        cur.execute(
            """
            select count(*)
            from (
                select
                    valid_to,
                    lead(valid_from) over (
                        partition by
                            country_code,
                            indicator_code,
                            year
                        order by valid_from
                    ) as next_valid_from
                from ods.economic_indicators_history
            ) versions
            where next_valid_from is not null
              and (
                  valid_to is null
                  or valid_to > next_valid_from
              )
            """
        )

        overlaps = cur.fetchone()[0]

        if overlaps:
            raise ValueError(
                f"Overlapping history intervals: {overlaps}"
            )

        logger.info(
            "SCD2: total=%s, current=%s, closed=%s, overlaps=%s",
            total,
            current,
            closed,
            overlaps,
        )


def run_dbt(selector="path:models/staging", command="run"):
    import os
    import subprocess

    connection = BaseHook.get_connection("macro_db")

    env = os.environ.copy()
    env.update({
        "DBT_POSTGRES_HOST": connection.host,
        "DBT_POSTGRES_PORT": str(connection.port),
        "DBT_POSTGRES_USER": connection.login,
        "DBT_POSTGRES_PASSWORD": connection.password,
        "DBT_POSTGRES_DB": connection.schema,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    })

    result = subprocess.run(
        [
            "/home/airflow/dbt-venv/bin/dbt",
            command,
            "--select",
            selector,
            "--project-dir",
            str(ROOT / "dbt"),
            "--profiles-dir",
            str(ROOT / "dbt"),
        ],
        env=env,
        cwd=ROOT / "dbt",
        capture_output=True,
        text=True,
    )

    logger.info(result.stdout)

    if result.stderr:
        logger.warning(result.stderr)

    result.check_returncode()

    logger.info("dbt models completed successfully")
