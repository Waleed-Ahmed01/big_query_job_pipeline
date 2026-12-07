WITH skill_matches AS (

    SELECT *
    FROM {{ ref('int_skills') }}

),

-- One row per company per week
company_weekly AS (

    SELECT

        company_name,

        posting_week AS week_start,

        COUNT(DISTINCT job_id) AS total_postings,

        COUNT(DISTINCT skill) AS skills_count,

        ARRAY_TO_STRING(
            ARRAY_AGG(DISTINCT skill ORDER BY skill),
            ', '
        ) AS skills_required,

        ROUND(AVG(salary_min), 0) AS avg_salary_min,

        ROUND(AVG(salary_max), 0) AS avg_salary_max,

        ROUND(
            AVG((salary_min + salary_max) / 2.0),
            0
        ) AS avg_salary_mid

    FROM skill_matches

    WHERE company_name IS NOT NULL

    GROUP BY
        company_name,
        posting_week

),

ranked AS (

    SELECT

        *,

        ROW_NUMBER() OVER (

            PARTITION BY week_start

            ORDER BY total_postings DESC

        ) AS company_rank

    FROM company_weekly

)

SELECT

    company_name,

    week_start,

    company_rank,

    total_postings,

    skills_count,

    skills_required,

    avg_salary_min,

    avg_salary_max,

    avg_salary_mid

FROM ranked

ORDER BY

    week_start DESC,

    company_rank ASC

--
--
--WITH skill_matches AS (
--    SELECT * FROM {{ ref('int_skills') }}
--),
--
---- grain: one row per company per week
---- shows hiring volume and skill breadth
--company_weekly AS (
--    SELECT
--        company_name,
--        posting_week                        AS week_start,
--        COUNT(DISTINCT job_id)              AS total_postings,
--        COUNT(DISTINCT skill)               AS skills_count,
--        ARRAY_TO_STRING(LIST(DISTINCT skill),', ') AS skills_required,
--
--        ROUND(AVG(salary_min), 0)           AS avg_salary_min,
--        ROUND(AVG(salary_max), 0)           AS avg_salary_max,
--        ROUND(
--            AVG((salary_min + salary_max)
--                / 2.0), 0
--        )                                   AS avg_salary_mid
--    FROM skill_matches
--    WHERE company_name IS NOT NULL
--    GROUP BY company_name, posting_week
--),
--
---- rank companies by hiring volume within each week
--ranked AS (
--    SELECT
--        *,
--        ROW_NUMBER() OVER (
--            PARTITION BY week_start
--            ORDER BY total_postings DESC
--        )                                   AS company_rank
--    FROM company_weekly
--)
--
--SELECT
--    company_name,
--    week_start,
--    company_rank,
--    total_postings,
--    skills_count,
--    skills_required,
--    avg_salary_min,
--    avg_salary_max,
--    avg_salary_mid
--FROM ranked
--ORDER BY week_start DESC, company_rank ASC