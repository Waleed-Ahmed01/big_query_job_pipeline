import requests, json, os
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

APP_ID  = os.getenv("ADZUNA_APP_ID")
API_KEY = os.getenv("ADZUNA_API_KEY")

ROLES = ["data engineer", "analytics engineer", "data analyst"]

def fetch_jobs(role, pages=10):
    jobs = []
    for page in range(1, pages + 1):
        url = (f"https://api.adzuna.com/v1/api/jobs/us/search/{page}"
               f"?app_id={APP_ID}&app_key={API_KEY}"
               f"&what={role.replace(' ', '+')}&results_per_page=50")
        response = requests.get(url, timeout=40)
        results  = response.json().get("results", [])
        jobs    += results
        print(f"  {role} — page {page}: {len(results)} jobs fetched")
    return jobs

if __name__ == "__main__":
    all_jobs = []
    for role in ROLES:
        print(f"\nFetching: {role}")
        all_jobs += fetch_jobs(role)

    timestamp = datetime.now().strftime("%Y%m%d")
    filepath  = f"data/raw_{timestamp}.json"

    with open(filepath, "w") as f:
        json.dump(all_jobs, f, indent=2)

    print(f"\nDone. {len(all_jobs)} total jobs saved to {filepath}")