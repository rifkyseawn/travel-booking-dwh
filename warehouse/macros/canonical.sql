{% macro utc_date(ts_expr) -%}
    CAST(({{ ts_expr }}) AT TIME ZONE 'UTC' AS DATE)
{%- endmacro %}

{% macro canonical_utc_ts(ts_expr) -%}
    strftime(({{ ts_expr }}) AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%S.%fZ')
{%- endmacro %}

{% macro dimension_sk(dim_name, key_exprs) -%}
    sha256(CAST(to_json(['{{ dim_name }}'{% for expr in key_exprs %}, {{ expr }}{% endfor %}]) AS VARCHAR))
{%- endmacro %}

{% macro safe_ratio(numerator_expr, denominator_expr) -%}
    CASE
        WHEN ({{ denominator_expr }}) IS NULL OR ({{ denominator_expr }}) = 0 THEN NULL
        ELSE CAST(({{ numerator_expr }}) AS DOUBLE) / CAST(({{ denominator_expr }}) AS DOUBLE)
    END
{%- endmacro %}

{% macro bool_count(flag_expr) -%}
    COALESCE(SUM(CASE WHEN ({{ flag_expr }}) THEN CAST(1 AS BIGINT) ELSE CAST(0 AS BIGINT) END), CAST(0 AS BIGINT))
{%- endmacro %}

{% macro impacted_key_filter(entity_name, key_col_expr) -%}
    {%- if is_incremental() and var('incremental_mode', false) -%}
        WHERE {{ key_col_expr }} IN (
            SELECT DISTINCT entity_key
            FROM {{ source('raw', 'raw_impact') }}
            WHERE entity = '{{ entity_name }}'
        )
    {%- endif -%}
{%- endmacro %}

{% macro impacted_day_partition_cleanup(entity_name, date_col_name) -%}
    {%- if is_incremental() and var('incremental_mode', false) and var('mart_strategy', 'p0_full') == 'p1_partition_replace' -%}
        DELETE FROM {{ this }}
        WHERE CAST({{ date_col_name }} AS VARCHAR) IN (
            SELECT DISTINCT entity_key
            FROM {{ source('raw', 'raw_impact') }}
            WHERE entity = '{{ entity_name }}'
        )
    {%- else -%}
        SELECT 1
    {%- endif -%}
{%- endmacro %}

{% macro impacted_day_partition_filter(entity_name, date_col_expr, clause_prefix='WHERE') -%}
    {%- if is_incremental() and var('incremental_mode', false) and var('mart_strategy', 'p0_full') == 'p1_partition_replace' -%}
        {{ clause_prefix }} CAST({{ date_col_expr }} AS VARCHAR) IN (
            SELECT DISTINCT entity_key
            FROM {{ source('raw', 'raw_impact') }}
            WHERE entity = '{{ entity_name }}'
        )
    {%- endif -%}
{%- endmacro %}

{% macro impacted_key_cleanup(entity_name, key_col_name) -%}
    {%- if is_incremental() and var('incremental_mode', false) and var('mart_strategy', 'p0_full') == 'p1_partition_replace' -%}
        DELETE FROM {{ this }}
        WHERE {{ key_col_name }} IN (
            SELECT DISTINCT entity_key
            FROM {{ source('raw', 'raw_impact') }}
            WHERE entity = '{{ entity_name }}'
        )
    {%- else -%}
        SELECT 1
    {%- endif -%}
{%- endmacro %}

{% macro impacted_mart_key_filter(entity_name, key_col_expr, clause_prefix='AND') -%}
    {%- if is_incremental() and var('incremental_mode', false) and var('mart_strategy', 'p0_full') == 'p1_partition_replace' -%}
        {{ clause_prefix }} {{ key_col_expr }} IN (
            SELECT DISTINCT entity_key
            FROM {{ source('raw', 'raw_impact') }}
            WHERE entity = '{{ entity_name }}'
        )
    {%- endif -%}
{%- endmacro %}
