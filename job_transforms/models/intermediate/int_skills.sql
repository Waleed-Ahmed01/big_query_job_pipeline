

WITH jobs AS (
    SELECT
        job_id,
        company_name,
        location_name,
        job_category,
        lower(description_clean) AS description_clean,
        salary_min,
        salary_max,
        posted_at,
        date_trunc('week', posted_at) AS posting_week
    FROM {{ ref('stg_jobs') }}
    WHERE posted_at IS NOT NULL
),

skill_keywords AS (
    SELECT unnest([
        'python', 'sql', 'spark', 'kafka', 'airflow',
        'dbt', 'snowflake', 'databricks', 'pyspark',
        'terraform', 'aws', 'gcp', 'azure', 'docker'
    ]) AS skill
),

-- grain: one row per job-skill match
-- this is the atomic unit every mart aggregates fromcross_joined as 
cross_joined as (SELECT
     job_id,
     company_name,
     location_name,
     job_category,
     salary_min,
     salary_max,
     posted_at,
     posting_week,
    s.skill,
     description_clean
FROM jobs j
CROSS JOIN skill_keywords s
)

SELECT job_id,
     company_name,
     location_name,
     job_category,
     salary_min,
     salary_max,
     posted_at,
     posting_week,
     skill
FROM cross_joined 
    WHERE regexp_matches(
        description_clean,
        '(^|[^a-z])' || skill || '([^a-z]|$)'
    )









--WITH jobs AS (
--    SELECT
--        job_id,
--        job_title,
--        company_name,
--        posted_at,
--        description_clean
--    FROM {{ ref('stg_jobs') }}
--),
--
--skill_keywords AS (
--    SELECT unnest([
--        'python', 'sql', 'spark', 'kafka', 'airflow',
--        'dbt', 'snowflake', 'databricks', 'pyspark',
--        'terraform', 'aws', 'gcp', 'azure', 'docker'
--    ]) AS skill
--),
--
--cross_joined AS (
--    SELECT
--        j.job_id,
--        j.job_title,
--        j.company_name,
--        j.posted_at,
--        lower(j.description_clean) AS description_clean,
--        s.skill
--    FROM jobs j
--    CROSS JOIN skill_keywords s
--),
--
--matched AS (
--    SELECT
--        job_id,
--        job_title,
--        company_name,
--        posted_at,
--        skill
--    FROM cross_joined
--    WHERE regexp_matches(
--        description_clean,
--        '(^|[^a-z])' || skill || '([^a-z]|$)'
--    )
--)
--
--SELECT
--    skill,
--    COUNT(*)                          AS mention_count,
--    COUNT(DISTINCT company_name)      AS company_count,
--    date_trunc('week', posted_at)  AS week_start
--FROM matched
--GROUP BY skill, week_start
--ORDER BY mention_count DESC