import os
import time
import requests
import pandas as pd

from datetime import datetime, timezone
from dotenv import load_dotenv
from google.cloud import bigquery

# ---------------------------------------------------------
# Load environment variables
# ---------------------------------------------------------

load_dotenv()

APP_ID = os.getenv("ADZUNA_APP_ID")
API_KEY = os.getenv("ADZUNA_API_KEY")
PROJECT = os.getenv("GCP_PROJECT")

DATASET = "raw_jobs"
TABLE = "raw_jobs_api_v3"
TABLE_ID = f"{PROJECT}.{DATASET}.{TABLE}"

ROLES = [
    "data engineer",
    "analytics engineer",
    "data analyst",
    "machine learning engineer",
    "data scientist",
]

COUNTRIES = ["us", "gb"]

# ---------------------------------------------------------
# BigQuery Client
# ---------------------------------------------------------

client = bigquery.Client(project=PROJECT)

schema = [
    bigquery.SchemaField("id", "STRING"),
    bigquery.SchemaField("title", "STRING"),
    bigquery.SchemaField("company_name", "STRING"),
    bigquery.SchemaField("location_name", "STRING"),
    bigquery.SchemaField("category_label", "STRING"),
    bigquery.SchemaField("contract_type", "STRING"),
    bigquery.SchemaField("salary_min", "FLOAT64"),
    bigquery.SchemaField("salary_max", "FLOAT64"),
    bigquery.SchemaField("description", "STRING"),
    bigquery.SchemaField("redirect_url", "STRING"),
    bigquery.SchemaField("created", "TIMESTAMP"),
    bigquery.SchemaField("country", "STRING"),
    bigquery.SchemaField("search_role", "STRING"),
    bigquery.SchemaField("fetched_at", "TIMESTAMP"),
]

# ---------------------------------------------------------
# Ensure table exists
# ---------------------------------------------------------

def ensure_table():

    table = bigquery.Table(TABLE_ID, schema=schema)

    client.create_table(table, exists_ok=True)

    print(f"Table ready: {TABLE_ID}")


# ---------------------------------------------------------
# Read existing IDs
# ---------------------------------------------------------

def get_existing_ids():

    try:

        query = f"""
        SELECT id
        FROM `{TABLE_ID}`
        """

        rows = client.query(query).result()

        ids = {row.id for row in rows}

        print(f"Existing records: {len(ids)}")

        return ids

    except Exception:

        print("Table empty or does not exist yet.")

        return set()


# ---------------------------------------------------------
# Fetch jobs from Adzuna
# ---------------------------------------------------------
def pages_needed(client):
    try:
        row = list(client.query(
            f"SELECT MAX(fetched_at) AS m FROM `{TABLE_ID}`").result())[0]
        if row.m is None:
            return 20
        days = (datetime.now(timezone.utc) - row.m).days
        return min(20, max(5, (days // 7 + 1) * 5))
    except Exception:
        return 20


def fetch_jobs(role, country, pages=pages_needed(client)):

    jobs = []

    for page in range(1, pages + 1):

        url = (
            f"https://api.adzuna.com/v1/api/jobs/"
            f"{country}/search/{page}"
            f"?app_id={APP_ID}"
            f"&app_key={API_KEY}"
            f"&what={role.replace(' ', '+')}"
            f"&results_per_page=50"
            f"&sort_by=date"
        )

        try:

            response = requests.get(url, timeout=40)

            response.raise_for_status()

            results = response.json().get("results", [])

            if not results:
                break

            jobs.extend(results)

            print(f"{role} ({country}) page {page}: {len(results)} jobs")

            time.sleep(0.5)

        except requests.exceptions.RequestException as e:

            print(e)

            break

    return jobs


# ---------------------------------------------------------
# Flatten JSON
# ---------------------------------------------------------

def flatten_job(job, country, role):

    return {

        "id": str(job.get("id", "")),

        "title": job.get("title", ""),

        "company_name": job.get("company", {}).get("display_name", ""),

        "location_name": job.get("location", {}).get("display_name", ""),

        "category_label": job.get("category", {}).get("label", ""),

        "contract_type": job.get("contract_type", ""),

        "salary_min": float(job["salary_min"]) if job.get("salary_min") else None,

        "salary_max": float(job["salary_max"]) if job.get("salary_max") else None,

        "description": job.get("description", ""),

        "redirect_url": job.get("redirect_url", ""),

        "created": job.get("created", ""),

        "country": country,

        "search_role": role,

        "fetched_at": datetime.now(timezone.utc),

    }


# ---------------------------------------------------------
# Batch Load into BigQuery
# ---------------------------------------------------------

def insert_batch(rows):

    if not rows:

        print("No rows to insert.")

        return

    print(f"Preparing {len(rows)} rows for BigQuery...")

    df = pd.DataFrame(rows)
    # Convert ISO8601 strings to timezone-aware datetime
    df["created"] = pd.to_datetime(
        df["created"],
        format="%Y-%m-%dT%H:%M:%SZ",
        utc=True,
        errors="coerce"
    )

    job_config = bigquery.LoadJobConfig(

        schema=schema,

        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,

    )

    try:

        load_job = client.load_table_from_dataframe(

            dataframe=df,

            destination=TABLE_ID,

            job_config=job_config,

        )

        print("Uploading...")

        load_job.result()

        print(f"Successfully inserted {len(df)} rows.")

    except Exception as e:

        print("BigQuery Load Failed")

        raise e


# ---------------------------------------------------------
# Main
# ---------------------------------------------------------

if __name__ == "__main__":

    ensure_table()

    existing_ids = get_existing_ids()

    new_jobs = []

    for country in COUNTRIES:

        for role in ROLES:

            print(f"\nFetching {role} ({country})")

            jobs = fetch_jobs(role, country)

            for job in jobs:

                flat = flatten_job(job, country, role)

                if flat["id"] not in existing_ids:

                    new_jobs.append(flat)

                    existing_ids.add(flat["id"])

    print(f"\nNew unique jobs: {len(new_jobs)}")

    if new_jobs:

        insert_batch(new_jobs)

        total = list(

            client.query(

                f"""
                SELECT COUNT(*) AS cnt
                FROM `{TABLE_ID}`
                """

            ).result()

        )[0].cnt

        print(f"Total rows in BigQuery: {total}")

    else:

        print("No new jobs found.")

