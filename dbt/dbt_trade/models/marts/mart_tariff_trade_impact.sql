{{ config(
    materialized='view',
    schema='marts',
    database='nessie'
) }}

with monthly_trade as (
    select
        'export' as trade_type,
        CTY_CODE as cty_code,
        CTY_NAME as cty_name,
        E_COMMODITY as hts6,
        EXPORT_YEAR as trade_year,
        EXPORT_MONTH as trade_month,
        ALL_VAL_MO as trade_value
    from nessie.staged.staged_export_hs
    where CTY_CODE is not null
      and DIST_NAME != 'TOTAL FOR ALL DISTRICTS'

    union all

    select
        'import' as trade_type,
        CTY_CODE as cty_code,
        CTY_NAME as cty_name,
        I_COMMODITY as hts6,
        IMPORT_YEAR as trade_year,
        IMPORT_MONTH as trade_month,
        GEN_VAL_MO as trade_value
    from nessie.staged.staged_import_hs
    where CTY_CODE is not null
      and DIST_NAME != 'TOTAL FOR ALL DISTRICTS'
),

monthly_trade_dated as (
    select
        *,
        cast(
            cast(trade_year as varchar) || '-' || lpad(cast(trade_month as varchar), 2, '0') || '-01'
            as date
        ) as trade_date
    from monthly_trade
)

select
    t.trade_type,
    t.cty_code,
    t.cty_name,
    t.hts6,
    t.trade_year,
    t.trade_month,
    t.trade_date,
    t.trade_value,
    r.country_name as tariff_country_name,
    r.base_rate,
    r.effective_rate,
    r.total_additional,
    r.revision,
    r.valid_from,
    r.valid_until
from monthly_trade_dated t
left join nessie.staged.staged_tariff_timeline r
    on r.hts6 = t.hts6
    and r.cty_code = t.cty_code
    and t.trade_date >= r.valid_from
    and t.trade_date < r.valid_until
