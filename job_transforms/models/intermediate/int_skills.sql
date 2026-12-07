{{
config(
    materialized='incremental',
    unique_key=['job_id','skill'],
    partition_by={
            "field": "posting_week",
            "data_type": "DATE",
            "granularity": "day"
        },

        cluster_by=[
            "skill",
            "location_name"]
)
}}

WITH jobs AS (

    SELECT

        job_id,
        company_name,
        location_name,
        job_category,
        LOWER(description_clean) AS description_clean,
        salary_min,
        salary_max,
        posted_at,

        DATE_TRUNC(
            DATE(posted_at),
            WEEK(MONDAY)
        ) AS posting_week,
        fetched_at

    FROM {{ ref('stg_jobs') }}
    {% if is_incremental() %}

WHERE fetched_at >

(
    SELECT MAX(fetched_at)

    FROM {{ this }}

)

{% endif %}

),

skill_keywords AS (

    SELECT skill

    FROM UNNEST([

        'python',
        'sql',
        'spark',
        'kafka',
        'airflow',
        'dbt',
        'snowflake',
        'databricks',
        'pyspark',
        'terraform',
        'aws',
        'gcp',
        'azure',
        'docker'

    ]) AS skill

),

cross_joined AS (

SELECT

    job_id,
    company_name,
    location_name,
    job_category,
    salary_min,
    salary_max,
    posted_at,
    posting_week,
    skill,
    description_clean

FROM jobs

CROSS JOIN skill_keywords

)

SELECT

    job_id,
    company_name,
    location_name,
    job_category,
    salary_min,
    salary_max,
    posted_at,
    posting_week,
    skill

FROM cross_joined

WHERE REGEXP_CONTAINS(

    description_clean,

    CONCAT(

        r'(^|[^a-z])',

        skill,

        r'([^a-z]|$)'

    )

)


