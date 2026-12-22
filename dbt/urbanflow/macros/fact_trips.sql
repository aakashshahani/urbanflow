{# The pieces fact_trips' merge and its clean-up have to agree on. #}

{# A deterministic key over the trip's attributes, so a replayed row merges instead of
   duplicating. Nullable parts are coalesced: real TLC rows carry a null passenger_count
   and dropoff zone, and concatenating a null in Trino yields a null key. #}
{% macro trip_key() -%}
to_hex(md5(to_utf8(
    cast(pickup_ts as varchar) || '|'
    || cast(dropoff_ts as varchar) || '|'
    || cast(pickup_zone_id as varchar) || '|'
    || coalesce(cast(dropoff_zone_id as varchar), '') || '|'
    || cast(trip_distance as varchar) || '|'
    || cast(total_amount as varchar) || '|'
    || coalesce(cast(passenger_count as varchar), '')
)))
{%- endmacro %}

{# Which months already in the fact this run processes again: the ones named with
   --vars '{"months": ["2024-01"]}' (Airflow passes the months it just loaded), or the
   newest one if none are named. #}
{% macro reprocessed_months() -%}
{%- if var('months', []) -%}
('{{ var('months') | join("', '") }}')
{%- else -%}
(select max(latest.source_month) from {{ this }} as latest)
{%- endif -%}
{%- endmacro %}

{# The merge adds and updates trips but never removes one, so a corrected TLC file that
   drops trips would leave them in the fact. This runs first and deletes the trips silver
   no longer has. Only months silver has at all are touched: losing bronze must not empty
   the fact. Readers never miss a valid trip, and an interrupted run is fixed by re-running. #}
{% macro delete_withdrawn_trips() -%}
{%- if is_incremental() -%}
delete from {{ this }}
where source_month in {{ reprocessed_months() }}
    and source_month in (select stg.source_month from {{ ref('stg_yellow_trips') }} as stg)
    and trip_key not in (
        select {{ trip_key() }}
        from {{ ref('stg_yellow_trips') }}
        where source_month in {{ reprocessed_months() }}
            and dropoff_ts >= pickup_ts
            -- one null in the list would make "not in" match nothing, and delete nothing
            and pickup_zone_id is not null
    )
{%- endif -%}
{%- endmacro %}
