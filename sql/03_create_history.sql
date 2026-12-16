create table if not exists ods.economic_indicators_history (
    country_code varchar(3) not null,
    country_name text not null,
    indicator_code varchar(50) not null,
    indicator_name text not null,
    year smallint not null,
    value numeric,
    source_updated_at date,
    batch_id text not null references etl.batch_inputs(batch_id),
    batch_order integer not null,
    valid_from timestamptz not null,
    valid_to timestamptz,
    is_current boolean generated always as (
        valid_to is null
    ) stored,

    primary key (
        country_code,
        indicator_code,
        year,
        valid_from
    ),

    check (
        valid_to is null or valid_to > valid_from
    )
);

create unique index if not exists idx_history_current
on ods.economic_indicators_history (
    country_code,
    indicator_code,
    year
)
where is_current;

alter table ods.economic_indicators_history
add column if not exists last_seen_batch_order integer;

update ods.economic_indicators_history
set last_seen_batch_order = batch_order
where last_seen_batch_order is null;

alter table ods.economic_indicators_history
alter column last_seen_batch_order set not null;

create table if not exists etl.history_processed_batches (
    batch_id text primary key
        references etl.processed_batches(batch_id),
    synced_at timestamptz not null default current_timestamp
);
