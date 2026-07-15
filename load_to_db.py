import duckdb, glob, os

DB_PATH  = "jobs.duckdb"
RAW_PATH = "data/raw_*.json"

con = duckdb.connect(DB_PATH)

from datetime import datetime

con = duckdb.connect("jobs.duckdb")

con.execute("DROP TABLE IF EXISTS raw_jobs")
con.execute("""
    CREATE TABLE raw_jobs AS
    SELECT DISTINCT *
    FROM read_json_auto('data/raw_*.json', union_by_name=True)
""")

count = con.execute("SELECT COUNT(*) FROM raw_jobs").fetchone()[0]
print(f"Total rows in raw_jobs: {count}")
con.close()