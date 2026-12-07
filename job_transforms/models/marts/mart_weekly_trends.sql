WITH skill_matches AS (

    SELECT *
    FROM {{ ref('int_skills') }}

),

-- Total jobs per week (used as denominator)
weekly_totals AS (

    SELECT

        DATE_TRUNC(
            DATE(posted_at),
            WEEK(MONDAY)
        ) AS posting_week,

        COUNT(DISTINCT job_id) AS total_postings

    FROM {{ ref('stg_jobs') }}

    WHERE posted_at IS NOT NULL

    GROUP BY posting_week

),

-- One row per skill per week
skill_weekly AS (

    SELECT

        skill,

        posting_week AS week_start,

        COUNT(DISTINCT job_id) AS mention_count,

        COUNT(DISTINCT company_name) AS company_count

    FROM skill_matches

    GROUP BY skill, posting_week

)

SELECT

    sw.skill,

    sw.week_start,

    sw.mention_count,

    sw.company_count,

    wt.total_postings,

    ROUND(
        sw.mention_count * 100.0 / wt.total_postings,
        1
    ) AS skill_demand_pct

FROM skill_weekly sw

JOIN weekly_totals wt

ON sw.week_start = wt.posting_week

ORDER BY

    sw.week_start DESC,

    sw.mention_count DESC
--
--
--WITH skill_matches AS (
--    SELECT * FROM {{ ref('int_skills') }}
--),
--
---- total jobs per week regardless of skill
---- correct denominator for demand percentage
--weekly_totals AS (
--    SELECT
--        date_trunc('week', posted_at) AS posting_week,
--        COUNT(DISTINCT job_id) AS total_postings
--    FROM {{ ref('stg_jobs') }}
--    WHERE posted_at IS NOT NULL
--    GROUP BY posting_week
--),
--
---- grain: one row per skill per week
--skill_weekly AS (
--    SELECT
--        s.skill,
--        s.posting_week                    AS week_start,
--        COUNT(DISTINCT job_id)          AS mention_count,
--        COUNT(DISTINCT company_name)    AS company_count
--    FROM skill_matches s
--    GROUP BY s.skill, s.posting_week
--)
--
--SELECT
--    sw.skill,
--    sw.week_start,
--    sw.mention_count,
--    sw.company_count,
--    wt.total_postings,
--    ROUND(
--        sw.mention_count * 100.0 / wt.total_postings, 1
--    )                                   AS skill_demand_pct
--
--FROM skill_weekly sw
--JOIN weekly_totals wt
--    ON sw.week_start = wt.posting_week
--
--ORDER BY sw.week_start DESC, sw.mention_count DESC


--WITH jobs AS (
--    SELECT * FROM {{ ref('stg_jobs') }}
--),
--
--skills AS (
--    SELECT * FROM {{ ref('int_skills') }}
--),
--
---- salary calculated PER SKILL
---- joins back to the matched jobs for each skill
--skill_salary AS (
--    SELECT
--        s.skill,
--        ROUND(AVG(j.salary_min), 0)  AS avg_salary_min,
--        ROUND(AVG(j.salary_max), 0)  AS avg_salary_max
--    FROM {{ ref('int_skills') }} s
--    JOIN jobs j
--        ON LOWER(j.description_clean) LIKE '%' || s.skill || '%'
--        AND j.salary_min IS NOT NULL
--    GROUP BY s.skill
--),
--
---- total postings per week regardless of skill
---- this is the denominator for skill_demand_pct
--weekly_totals AS (
--    SELECT
--        date_trunc('week',posted_at)  AS week_start,
--        COUNT(*)                          AS total_postings,
--        COUNT(CASE WHEN salary_min IS NOT NULL
--                   THEN 1 END)            AS postings_with_salary
--    FROM jobs
--    group by week_start
--),
--
---- top hiring companies per skill
--top_companies AS (
--    SELECT
--        s.skill,
--        LIST(DISTINCT j.company_name)[:3] AS top_companies
--    FROM {{ ref('int_skills') }} s
--    JOIN jobs j
--        ON LOWER(j.description_clean) LIKE '%' || s.skill || '%'
--        AND j.company_name IS NOT NULL
--    GROUP BY s.skill
--)
--
--SELECT
--    -- skill info
--    sk.skill,
--    sk.mention_count,
--    sk.company_count,
--    sk.week_start,
--
--    -- weekly totals
--    wt.total_postings,
--    wt.postings_with_salary,
--
--    -- salary per skill (not global average)
--    ss.avg_salary_min,
--    ss.avg_salary_max,
--    ROUND((ss.avg_salary_max + ss.avg_salary_min) / 2, 0) AS avg_salary_mid,
--
--    -- demand percentage
--    ROUND(sk.mention_count * 100.0 / wt.total_postings, 1) AS skill_demand_pct,
--
--    -- top companies hiring for this skill
--    tc.top_companies
--
--FROM skills sk
--LEFT JOIN skill_salary ss
--    ON sk.skill = ss.skill
--CROSS JOIN weekly_totals wt
--LEFT JOIN top_companies tc
--    ON sk.skill = tc.skill
--
--ORDER BY sk.mention_count DESC