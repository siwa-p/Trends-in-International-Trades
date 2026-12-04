{{ config(
    materialized='view',
    on_schema_change = 'ignore',
    schema='staged',
    database = 'nessie'
) }}
select
    cast(hts6 as int) as hts6,
    cast(country as int) as cty_code,
    country_name,
    cast(valid_from as date) as valid_from,
    cast(valid_until as date) as valid_until,
    base_rate,
    total_rate as effective_rate,
    total_additional,
    revision
from nessie.silver.raw_tariff_timeline at BRANCH main