{{
    config(
        materialized='incremental',
        unique_key='job_id',

        partition_by={
            "field": "posted_at",
            "data_type": "timestamp",
            "granularity": "day"
        },

        cluster_by=[
            "job_category",
            "company_name"
        ]
    )
}}

WITH source AS (

    SELECT *

    FROM {{ source('raw','raw_jobs_api_v3') }}

    {% if is_incremental() %}

    WHERE fetched_at >

    (
        SELECT MAX(fetched_at)

        FROM {{ this }}

    )

    {% endif %}

),

renamed AS (

    SELECT

        id AS job_id,

        title AS job_title,

        company_name,

        location_name,

        category_label AS job_category,

        contract_type,

        SAFE_CAST(salary_min AS INT64) AS salary_min,

        SAFE_CAST(salary_max AS INT64) AS salary_max,

        SAFE_CAST(created AS TIMESTAMP) AS posted_at,

        LOWER(description) AS description_clean,

        redirect_url AS job_url,
        fetched_at

    FROM source

    WHERE id IS NOT NULL
      AND title IS NOT NULL

),

deduplicated AS (

    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY job_id
            ORDER BY posted_at DESC
        ) AS row_num

    FROM renamed

)

SELECT * EXCEPT(row_num)
FROM deduplicated
WHERE row_num = 1

