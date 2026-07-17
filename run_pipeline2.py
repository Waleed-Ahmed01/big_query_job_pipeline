import duckdb
import subprocess
import os
import sys
from datetime import datetime

PYTHON = sys.executable
def run_command(command, cwd=None):
    """
    Run a shell command.
    Prints the command being run.
    Exits the entire pipeline if the command fails.
    """
    print(f"\n  $ {' '.join(command)}")
    result = subprocess.run(command, cwd=cwd)
    if result.returncode != 0:
        print(f"\n  FAILED: {' '.join(command)}")
        print(f"  Pipeline stopped at this step.")
        sys.exit(1)


def append_to_history(con):
    """
    Append this run's mart_weekly_trends results
    to mart_history for trend tracking over time.
    Skips if today's data already exists.
    """
    con.execute("""
        CREATE TABLE IF NOT EXISTS mart_history AS
        SELECT
            skill,
            week_start,
            mention_count,
            company_count,
            total_postings,
            skill_demand_pct,
            current_date AS run_date
        FROM mart_weekly_trends
        WHERE 1=0
    """)

    already_loaded = con.execute("""
        SELECT COUNT(*) FROM mart_history
        WHERE run_date = current_date
    """).fetchone()[0]

    if already_loaded > 0:
        print(f"  History already updated today — skipping")
        return

    con.execute("""
        INSERT INTO mart_history
        SELECT
            skill,
            week_start,
            mention_count,
            company_count,
            total_postings,
            skill_demand_pct,
            current_date AS run_date
        FROM mart_weekly_trends
    """)

    inserted = con.execute("""
        SELECT COUNT(*) FROM mart_history
        WHERE run_date = current_date
    """).fetchone()[0]

    print(f"  Inserted {inserted} rows into mart_history")


def print_summary(con):
    """
    Print a readable summary of all four marts
    after the pipeline completes.
    """

    # ── pipeline run log ─────────────────────────
    print("\n  Pipeline run history (last 5 runs)")
    print("  " + "-"*50)
    runs = con.execute("""
        SELECT
            run_at,
            staged_count,
            inserted_count,
            skipped_count,
            total_raw_jobs
        FROM pipeline_runs
        ORDER BY run_at DESC
        LIMIT 5
    """).fetchdf()
    print(runs.to_string(index=False))

    # ── weekly trends ─────────────────────────────
    print("\n  mart_weekly_trends — top 10 skills")
    print("  " + "-"*50)
    weekly = con.execute("""
        SELECT
            skill,
            week_start,
            mention_count,
            company_count,
            total_postings,
            skill_demand_pct
        FROM mart_weekly_trends
        ORDER BY week_start DESC, mention_count DESC
        LIMIT 10
    """).fetchdf()
    print(weekly.to_string(index=False))

    # ── salary ────────────────────────────────────
    print("\n  mart_salary — top 5 by avg salary")
    print("  " + "-"*50)
    try:
        salary = con.execute("""
            SELECT
                skill,
                week_start,
                jobs_with_salary,
                avg_salary_min,
                avg_salary_max,
                avg_salary_mid,
                median_salary
            FROM mart_salary
            ORDER BY week_start DESC, avg_salary_mid DESC
            LIMIT 5
        """).fetchdf()
        if salary.empty:
            print("  No salary data available yet")
        else:
            print(salary.to_string(index=False))
    except Exception as e:
        print(f"  mart_salary not available: {e}")

    # ── company ───────────────────────────────────
    print("\n  mart_company — top 5 companies this week")
    print("  " + "-"*50)
    try:
        company = con.execute("""
            SELECT
                company_name,
                week_start,
                company_rank,
                total_postings,
                skills_count,
                skills_required,
                avg_salary_mid
            FROM mart_company
            WHERE company_rank <= 5
            ORDER BY week_start DESC, company_rank ASC
            LIMIT 5
        """).fetchdf()
        if company.empty:
            print("  No company data available yet")
        else:
            print(company.to_string(index=False))
    except Exception as e:
        print(f"  mart_company not available: {e}")

    # ── history ───────────────────────────────────
    print("\n  mart_history — weekly accumulation")
    print("  " + "-"*50)
    try:
        history = con.execute("""
            SELECT
                run_date,
                COUNT(*)           AS skills_tracked,
                SUM(mention_count) AS total_mentions,
                MAX(total_postings) AS jobs_that_week
            FROM mart_history
            GROUP BY run_date
            ORDER BY run_date DESC
        """).fetchdf()
        if history.empty:
            print("  No history yet — builds up over weekly runs")
        else:
            print(history.to_string(index=False))
    except Exception as e:
        print(f"  mart_history not available: {e}")


# ══════════════════════════════════════════════════
# PIPELINE
# ══════════════════════════════════════════════════

start_time = datetime.now()

print(f"\n{'='*55}")
print(f"  Job market pipeline")
print(f"  Started: {start_time:%Y-%m-%d %H:%M:%S}")
print(f"{'='*55}")

# ── step 1: fetch ─────────────────────────────────
print(f"\n[1/5] Fetching jobs from Adzuna API...")
run_command([PYTHON, "fetch_jobs2.py"])

# ── step 2: load ──────────────────────────────────
print(f"\n[2/5] Loading new records into DuckDB...")
run_command([PYTHON, "load_to_db2.py"])

# ── step 3: transform ─────────────────────────────
print(f"\n[3/5] Running dbt transformations...")
run_command(
    ["dbt", "run", "--full-refresh"],
    cwd="job_transforms"
)
run_command(
    ["dbt", "source", "freshness"],
    cwd="job_transforms"
)

# ── step 4: test ──────────────────────────────────
print(f"\n[4/5] Running dbt data quality tests...")
run_command(
    ["dbt", "test"],
    cwd="job_transforms"
)

# ── step 5: history ───────────────────────────────
print(f"\n[5/5] Appending to history table...")
con = duckdb.connect("jobs.duckdb")
append_to_history(con)

# ── summary ───────────────────────────────────────
print(f"\n{'='*55}")
print(f"  Pipeline summary")
print(f"{'='*55}")
print_summary(con)
con.close()

# ── duration ──────────────────────────────────────
end_time  = datetime.now()
duration  = end_time - start_time
minutes   = int(duration.total_seconds() // 60)
seconds   = int(duration.total_seconds() % 60)

print(f"\n{'='*55}")
print(f"  Pipeline complete")
print(f"  Finished:  {end_time:%Y-%m-%d %H:%M:%S}")
print(f"  Duration:  {minutes}m {seconds}s")
print(f"{'='*55}\n")