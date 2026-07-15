import duckdb
import subprocess
import os
from datetime import datetime
import sys
print(f"\n{'='*50}")
print(f"Pipeline run starting: {datetime.now()}")
print(f"{'='*50}\n")

# ── Step 1: fetch fresh jobs ──────────────────────
print("Step 1 — Fetching jobs from Adzuna API...")
subprocess.run([sys.executable, "fetch_jobs.py"], check=True)

# ── Step 2: load into DuckDB ──────────────────────
print("\nStep 2 — Loading into DuckDB...")
subprocess.run([sys.executable, "load_to_db.py"], check=True)

# ── Step 3: run dbt ───────────────────────────────
print("\nStep 3 — Running dbt transforms...")
os.chdir("job_transforms")
subprocess.run(["dbt", "run", "--full-refresh"], check=True)
subprocess.run(["dbt", "test"], check=True)
os.chdir("..")

# ── Step 4: append to history table ──────────────
print("\nStep 4 — Appending to history table...")

con = duckdb.connect("jobs.duckdb")

con.execute("""
    CREATE TABLE IF NOT EXISTS mart_history AS
    SELECT 
        skill,
        mention_count,
        company_count,
        week_start,
        total_postings,
        postings_with_salary,
        avg_salary_min,
        avg_salary_max,
        avg_salary_mid,
        skill_demand_pct,
        top_companies,
        current_date AS run_date
    FROM mart_weekly_trends
    WHERE 1=0
""")

already_exists = con.execute("""
    SELECT COUNT(*) FROM mart_history
    WHERE run_date = current_date
""").fetchone()[0]

if already_exists > 0:
    print(f"  Today's data already in history — skipping")
else:
    con.execute("""
        INSERT INTO mart_history
        SELECT
            skill,
            mention_count,
            company_count,
            week_start,
            total_postings,
            postings_with_salary,
            avg_salary_min,
            avg_salary_max,
            avg_salary_mid,
            skill_demand_pct,
            top_companies,
            current_date AS run_date
        FROM mart_weekly_trends
    """)

    inserted = con.execute("""
        SELECT COUNT(*) FROM mart_history
        WHERE run_date = current_date
    """).fetchone()[0]
    print(f"  Inserted {inserted} rows for today")

weeks = con.execute("""
    SELECT COUNT(DISTINCT run_date) 
    FROM mart_history
""").fetchone()[0]

history = con.execute("""
    SELECT 
        run_date,
        COUNT(*) as skills_tracked,
        SUM(mention_count) as total_mentions
    FROM mart_history
    GROUP BY run_date
    ORDER BY run_date DESC
""").fetchdf()

print(f"\n  History table: {weeks} weeks of data")
print(history.to_string(index=False))

con.close()

print(f"\n{'='*50}")
print(f"Pipeline complete: {datetime.now()}")
print(f"{'='*50}\n")