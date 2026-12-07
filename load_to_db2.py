import duckdb
import glob
from datetime import datetime

con = duckdb.connect("jobs.duckdb")

# ── create raw_jobs ───────────────────────────────
# flat schema — no nested types
# matches exactly what fetch_jobs.py saves
con.execute("""
    CREATE TABLE IF NOT EXISTS raw_jobs_api (
        id              VARCHAR,
        title           VARCHAR,
        company_name    VARCHAR,
        location_name   VARCHAR,
        category_label  VARCHAR,
        contract_type   VARCHAR,
        salary_min      DOUBLE,
        salary_max      DOUBLE,
        description     VARCHAR,
        redirect_url    VARCHAR,
        created         VARCHAR,
        fetched_at      TIMESTAMP
    )
""")

# ── create run log ────────────────────────────────
con.execute("""
    CREATE TABLE IF NOT EXISTS pipeline_runs (
        run_at          VARCHAR,
        file_loaded     VARCHAR,
        staged_count    INTEGER,
        inserted_count  INTEGER,
        skipped_count   INTEGER,
        total_raw_jobs  INTEGER
    )
""")

# ── find latest file ──────────────────────────────
files = sorted(glob.glob("data/raw_*.json"))

if not files:
    print("No raw files found — run fetch_jobs.py first")
    con.close()
    exit()

latest_file = files[-1]
print(f"File:    {latest_file}")

# ── load into staging ─────────────────────────────
# read_json_auto works cleanly now because
# the JSON is already flat with consistent keys
con.execute("DROP TABLE IF EXISTS _staging")
con.execute(f"""
    CREATE TABLE _staging AS
    SELECT
        id,
        title,
        company_name,
        location_name,
        category_label,
        contract_type,
        TRY_CAST(salary_min AS DOUBLE) AS salary_min,
        TRY_CAST(salary_max AS DOUBLE) AS salary_max,
        description,
        redirect_url,
        created,
        strptime('{datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')}', '%Y-%m-%d %H:%M:%S')  AS fetched_at
    FROM read_json_auto('{latest_file}')
""")

staged_count = con.execute(
    "SELECT COUNT(*) FROM _staging"
).fetchone()[0]
print(f"Staged:  {staged_count} rows")

# ── insert only new records ───────────────────────
con.execute("""
    INSERT INTO raw_jobs
    SELECT s.*
    FROM _staging s
    WHERE s.id IS NOT NULL
      AND s.id NOT IN (
          SELECT id FROM raw_jobs
          WHERE id IS NOT NULL
      )
""")

# ── count results ─────────────────────────────────
inserted_count = con.execute("""
    SELECT COUNT(*) FROM raw_jobs
    WHERE fetched_at = (
        SELECT MAX(fetched_at) FROM raw_jobs
    )
""").fetchone()[0]

skipped_count  = staged_count - inserted_count

# ── clean up ──────────────────────────────────────
con.execute("DROP TABLE IF EXISTS _staging")

# ── summary stats ─────────────────────────────────
total_raw_jobs = con.execute(
    "SELECT COUNT(*) FROM raw_jobs"
).fetchone()[0]

oldest = con.execute(
    "SELECT MIN(created) FROM raw_jobs"
).fetchone()[0]

newest = con.execute(
    "SELECT MAX(created) FROM raw_jobs"
).fetchone()[0]

# ── log the run ───────────────────────────────────
con.execute("""
    INSERT INTO pipeline_runs VALUES (?, ?, ?, ?, ?, ?)
""", [
    datetime.utcnow().isoformat(),
    latest_file,
    staged_count,
    inserted_count,
    skipped_count,
    total_raw_jobs
])

# ── print output ──────────────────────────────────
print(f"\nLoad summary:")
print(f"  Staged:             {staged_count}")
print(f"  New inserted:       {inserted_count}")
print(f"  Duplicates skipped: {skipped_count}")

print(f"\nraw_jobs:")
print(f"  Total rows:         {total_raw_jobs}")
print(f"  Oldest posting:     {oldest}")
print(f"  Newest posting:     {newest}")

print(f"\nPipeline run history:")
history = con.execute("""
    SELECT
        run_at,
        file_loaded,
        staged_count,
        inserted_count,
        skipped_count,
        total_raw_jobs
    FROM pipeline_runs
    ORDER BY run_at DESC
    LIMIT 10
""").fetchdf()
print(history.to_string(index=False))

con.close()