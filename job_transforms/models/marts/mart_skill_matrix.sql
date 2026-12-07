{{
    config(materialized='table')
}}

WITH skill_matches AS (
    SELECT job_id, skill
    FROM {{ ref('int_skills') }}
),

-- self join to find all skill pairs in the same job
-- a < b prevents duplicates (python,sql and sql,python
-- are the same pair — only keep one)
skill_pairs AS (
    SELECT
        a.skill                  AS skill_a,
        b.skill                  AS skill_b,
        COUNT(DISTINCT a.job_id) AS jobs_requiring_both
    FROM skill_matches a
    JOIN skill_matches b
        ON  a.job_id = b.job_id
        AND a.skill  < b.skill
    GROUP BY a.skill, b.skill
),

total_jobs AS (
    SELECT COUNT(DISTINCT job_id) AS total
    FROM skill_matches
)

SELECT
    sp.skill_a,
    sp.skill_b,
    sp.jobs_requiring_both,
    ROUND(
        sp.jobs_requiring_both * 100.0 / t.total, 1
    )                            AS pct_of_all_jobs
FROM skill_pairs sp
CROSS JOIN total_jobs t
ORDER BY sp.jobs_requiring_both DESC