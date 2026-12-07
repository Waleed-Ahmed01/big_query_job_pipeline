WITH salary_matches AS (

    SELECT
        skill,
        posting_week,
        job_id,
        company_name,
        salary_min,
        salary_max,
        (salary_min + salary_max) / 2.0 AS salary_mid

    FROM {{ ref('int_skills') }}

    WHERE salary_min IS NOT NULL
      AND salary_max IS NOT NULL
      AND salary_min > 0
      AND salary_max > 0

),

skill_salary AS (

    SELECT

        skill,

        posting_week AS week_start,

        COUNT(DISTINCT job_id) AS jobs_with_salary,

        COUNT(DISTINCT company_name) AS companies_with_salary,

        ROUND(AVG(salary_min), 0) AS avg_salary_min,

        ROUND(AVG(salary_max), 0) AS avg_salary_max,

        ROUND(AVG(salary_mid), 0) AS avg_salary_mid,

        ROUND(MIN(salary_min), 0) AS min_salary,

        ROUND(MAX(salary_max), 0) AS max_salary,

        ROUND(
            APPROX_QUANTILES(salary_mid, 2)[OFFSET(1)],
            0
        ) AS median_salary

    FROM salary_matches

    GROUP BY
        skill,
        posting_week

),

weekly_salary_totals AS (

    SELECT

        posting_week,

        COUNT(DISTINCT job_id) AS total_postings_with_salary

    FROM {{ ref('int_skills') }}

    WHERE salary_min IS NOT NULL

    GROUP BY posting_week

)

SELECT

    ss.skill,

    ss.week_start,

    ss.jobs_with_salary,

    ss.companies_with_salary,

    ss.avg_salary_min,

    ss.avg_salary_max,

    ss.avg_salary_mid,

    ss.min_salary,

    ss.max_salary,

    ss.median_salary,

    wst.total_postings_with_salary,

    ROUND(
        ss.jobs_with_salary * 100.0
        / wst.total_postings_with_salary,
        1
    ) AS salary_coverage_pct

FROM skill_salary ss

JOIN weekly_salary_totals wst

ON ss.week_start = wst.posting_week

ORDER BY
    ss.week_start DESC,
    ss.avg_salary_mid DESC
--
--
---- only rows where salary data exists
--WITH salary_matches AS (
--    SELECT
--        skill,
--        posting_week,
--        job_id,
--        company_name,
--        salary_min,
--        salary_max,
--        (salary_min + salary_max) / 2.0 AS salary_mid
--    FROM {{ ref('int_skills') }}
--    WHERE salary_min IS NOT NULL
--      AND salary_max IS NOT NULL
--      AND salary_min > 0
--      AND salary_max > 0
--),
--
---- grain: one row per skill per week
--skill_salary AS (
--    SELECT
--        skill,
--        posting_week                        AS week_start,
--        COUNT(DISTINCT job_id)              AS jobs_with_salary,
--        COUNT(DISTINCT company_name)        AS companies_with_salary,
--        ROUND(AVG(salary_min), 0)           AS avg_salary_min,
--        ROUND(AVG(salary_max), 0)           AS avg_salary_max,
--        ROUND(AVG(salary_mid), 0)           AS avg_salary_mid,
--        ROUND(MIN(salary_min), 0)           AS min_salary,
--        ROUND(MAX(salary_max), 0)           AS max_salary,
--        ROUND(MEDIAN(salary_mid), 0)        AS median_salary
--    FROM salary_matches
--    GROUP BY skill, posting_week
--),
--
---- total jobs with salary that week
---- denominator for salary coverage pct
--weekly_salary_totals AS (
--    SELECT
--        posting_week,
--        COUNT(DISTINCT job_id) AS total_postings_with_salary
--    FROM {{ ref('int_skills') }}
--    WHERE salary_min IS NOT NULL
--    GROUP BY posting_week
--)
--
--SELECT
--    ss.skill,
--    ss.week_start,
--    ss.jobs_with_salary,
--    ss.companies_with_salary,
--    ss.avg_salary_min,
--    ss.avg_salary_max,
--    ss.avg_salary_mid,
--    ss.min_salary,
--    ss.max_salary,
--    ss.median_salary,
--    wst.total_postings_with_salary,
--    ROUND(
--        ss.jobs_with_salary * 100.0
--        / wst.total_postings_with_salary, 1
--    )                                   AS salary_coverage_pct
--
--FROM skill_salary ss
--JOIN weekly_salary_totals wst
--    ON ss.week_start = wst.posting_week
--
--ORDER BY ss.week_start DESC, ss.avg_salary_mid DESC
--
--
