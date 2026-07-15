WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_jobs') }}
),

renamed AS (
    SELECT
        id                               AS job_id,
        title                            AS job_title,
        company_name,
        location_name,
        category_label                   AS job_category,
        contract_type,
        TRY_CAST(salary_min AS INTEGER)  AS salary_min,
        TRY_CAST(salary_max AS INTEGER)  AS salary_max,
        TRY_CAST(created AS TIMESTAMP)   AS posted_at,
        LOWER(description)               AS description_clean,
        redirect_url                     AS job_url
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

SELECT * EXCLUDE (row_num)
FROM deduplicated
WHERE row_num = 1