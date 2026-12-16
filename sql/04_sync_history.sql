do $$
declare
    incoming record;
    closed_rows integer;
    inserted_rows integer;
begin
    for incoming in
        select p.batch_id, p.processed_at
        from etl.processed_batches p
        left join etl.history_processed_batches h
            on p.batch_id = h.batch_id
        where h.batch_id is null
        order by p.processed_at, p.batch_id
    loop
        update ods.economic_indicators_history h
        set valid_to = incoming.processed_at
        from stg.economic_indicators_typed s
        where s.batch_id = incoming.batch_id
          and h.country_code = s.country_code
          and h.indicator_code = s.indicator_code
          and h.year = s.year
          and h.is_current
          and s.batch_order > h.last_seen_batch_order
          and row(
              h.country_name,
              h.indicator_name,
              h.value
          ) is distinct from row(
              s.country_name,
              s.indicator_name,
              s.value
          );

        get diagnostics closed_rows = row_count;

        insert into ods.economic_indicators_history (
            country_code,
            country_name,
            indicator_code,
            indicator_name,
            year,
            value,
            source_updated_at,
            batch_id,
            batch_order,
            last_seen_batch_order,
            valid_from,
            valid_to
        )
        select
            s.country_code,
            s.country_name,
            s.indicator_code,
            s.indicator_name,
            s.year,
            s.value,
            s.source_updated_at,
            s.batch_id,
            s.batch_order,
            s.batch_order,
            incoming.processed_at,
            null
        from stg.economic_indicators_typed s
        where s.batch_id = incoming.batch_id
          and not exists (
              select 1
              from ods.economic_indicators_history h
              where h.country_code = s.country_code
                and h.indicator_code = s.indicator_code
                and h.year = s.year
                and h.is_current
          );

        get diagnostics inserted_rows = row_count;

        update ods.economic_indicators_history h
        set last_seen_batch_order = s.batch_order
        from stg.economic_indicators_typed s
        where s.batch_id = incoming.batch_id
          and h.country_code = s.country_code
          and h.indicator_code = s.indicator_code
          and h.year = s.year
          and h.is_current
          and s.batch_order > h.last_seen_batch_order;

        insert into etl.history_processed_batches (
            batch_id
        )
        values (incoming.batch_id);

        raise notice 'SCD2: batch=%, closed=%, inserted=%',
            incoming.batch_id,
            closed_rows,
            inserted_rows;
    end loop;
end;
$$;
