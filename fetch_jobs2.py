import requests, json, os, time
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

APP_ID  = os.getenv("ADZUNA_APP_ID")
API_KEY = os.getenv("ADZUNA_API_KEY")

ROLES = [
    "data engineer",
    "analytics engineer",
    "data analyst"
]

COUNTRIES = ["us", "gb"]


def fetch_jobs(role, country, pages):
    jobs = []
    for page in range(1, pages + 1):
        url = (
            f"https://api.adzuna.com/v1/api/jobs"
            f"/{country}/search/{page}"
            f"?app_id={APP_ID}&app_key={API_KEY}"
            f"&what={role.replace(' ', '+')}"
            f"&results_per_page=50"
            f"&sort_by=date"
        )
        try:
            response = requests.get(url, timeout=120)
            response.raise_for_status()
            results  = response.json().get("results", [])

            if not results:
                print(f"  {role} ({country}) "
                      f"page {page}: no more results")
                break

            jobs    += results
            print(f"  {role} ({country}) "
                  f"page {page}: {len(results)} jobs")
            time.sleep(1.5)

        except requests.exceptions.RequestException as e:
            print(f"  Error on page {page}: {e}")
            break

    return jobs


def flatten_job(job):
    """
    Extract only the fields we need from the raw API response.
    Converts nested objects into flat string fields.
    Returns a clean dictionary with consistent keys every time.
    """
    return {
        "id":             str(job.get("id", "") or ""),
        "title":          str(job.get("title", "") or ""),
        "company_name":   str(
            job.get("company", {}).get("display_name", "") or ""
        ),
        "location_name":  str(
            job.get("location", {}).get("display_name", "") or ""
        ),
        "category_label": str(
            job.get("category", {}).get("label", "") or ""
        ),
        "contract_type":  str(
            job.get("contract_type", "") or ""
        ),
        "salary_min":     job.get("salary_min"),
        "salary_max":     job.get("salary_max"),
        "description":    str(
            job.get("description", "") or ""
        ),
        "redirect_url":   str(
            job.get("redirect_url", "") or ""
        ),
        "created":        str(job.get("created", "") or ""),
    }


if __name__ == "__main__":
    all_jobs = []

    for country in COUNTRIES:
        for role in ROLES:
            print(f"\nFetching: {role} in {country}")
            raw_jobs = fetch_jobs(
                role,
                country=country,
                pages=10
            )
            for job in raw_jobs:
                flat = flatten_job(job)
                if flat["id"]:
                    all_jobs.append(flat)

    if not all_jobs:
        print("\nNo jobs fetched — check API credentials")
    else:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filepath  = f"data/raw_{timestamp}.json"

        os.makedirs("data", exist_ok=True)
        with open(filepath, "w") as f:
            json.dump(all_jobs, f, indent=2)

        print(f"\nFetched {len(all_jobs)} jobs")
        print(f"Saved to {filepath}")