# Job Market Intelligence Pipeline

A production-grade ELT pipeline that tracks skill demand 
and salary trends across data engineering job postings — 
rebuilt from scratch to demonstrate real data engineering 
practices rather than tutorial patterns.

<img width="1788" height="574" alt="image" src="https://github.com/user-attachments/assets/46b33b36-4d8e-4426-9916-9fbc3394ffa7" />


---

## Why I built this

I wanted a project that goes beyond calling an API and 
dumping results into a CSV. The goal was to build something 
that reflects how data pipelines actually work in 
production — with proper layering, tested transformations, 
documented models, and a data model that makes analytical 
sense.

The subject matter was a deliberate choice. Job postings 
are publicly available, updated weekly, and directly 
relevant to anyone working in data. The insights the 
pipeline produces — which skills are rising, which roles 
pay the most, which companies are hiring most actively — 
are genuinely useful to the audience I want to reach.

---

## Architecture
Adzuna Jobs API
│
▼
fetch_jobs.py          Extract
│                Fetches job postings across roles
│                and countries. Flattens nested JSON
│                before saving to disk.
▼
data/raw_*.json        Raw JSON files — one per run
│
▼
load_to_db.py          Load
│                Reads the latest raw file.
│                Deduplicates by job id.
│                Inserts only new records.
│                Logs every run to pipeline_runs.
▼
DuckDB — raw_jobs      Bronze layer
│                Immutable. Never modified after load.
│                Source of truth for all transforms.
▼
dbt — stg_jobs         Silver layer
│                Cleaned, typed, deduplicated.
│                Descriptions lowercased for matching.
│                One row per unique job posting.
▼
dbt — int_skills       Intermediate layer
│                CROSS JOIN jobs × skill keywords.
│                Word boundary regex matching.
│                Alias normalisation (apache spark → spark).
│                One row per job-skill match.
├──────────────────────────┬──────────────────┐
▼                          ▼                  ▼
mart_weekly_trends       mart_salary          mart_company
Gold layer               Gold layer           Gold layer
Skill demand by week.    Salary by skill.     Hiring activity
mention_count,           avg, median,         by company.
company_count,           min, max per         Skill breadth,
skill_demand_pct.        skill per week.      company rank.

---

## Tech stack

### | Layer | Tool | Why this tool |

| Ingestion | Python + requests | No framework overhead. Clean separation between fetch and load. |
| Storage | DuckDB | Zero infrastructure. Columnar storage. Native JSON ingestion. Same architecture as Snowflake and BigQuery — migration requires only a config change. |
| Transformation | dbt | Industry standard. Automatic dependency ordering, built-in testing, auto-generated documentation, version controlled SQL. Replaced what would have been 300 lines of fragile pandas scripts. |
| Orchestration | run_pipeline.py | Single command runs the full pipeline — fetch, load, transform, test, freshness check, history append. |
| Quality | dbt tests | not_null and unique constraints on every critical column. Pipeline fails loudly rather than producing silent bad data. |
| Monitoring | dbt source freshness | Automatically warns if raw_jobs has not been updated in 8 days. Errors at 15 days. Catches failed pipeline runs before they produce stale insights. |

---

## Why ELT and not ETL

The traditional ETL approach transforms data before it 
enters the warehouse. The transformation logic lives in 
a Python script, the raw data is discarded after 
processing, and if something goes wrong you have nothing 
to replay from.

This pipeline does the opposite. Raw data lands first, 
exactly as the API returned it. Every transformation 
happens inside DuckDB using dbt — version controlled, 
tested, and documented. If a transformation model has a 
bug, the raw data is always there. Fix the SQL, run 
dbt run --full-refresh, and the entire pipeline 
reprocesses from the source of truth.
ETL  →  transform externally → load clean data → raw data lost
ELT  →  load raw data first  → transform inside warehouse
→ raw data always available

## Why dbt over plain SQL scripts

Before dbt, transformation logic in most pipelines lived 
in one of two places — stored procedures nobody could 
read, or Python scripts nobody could maintain. Both 
approaches share the same problems.

dbt treats SQL as source code. Every model is a .sql 
file. Every file is version controlled. Dependencies 
are declared with ref() and source() — dbt builds the 
execution DAG automatically and runs models in the 
correct order without you managing it.

The specific things dbt gave this project that plain 
SQL scripts could not:

**Automatic dependency ordering**
stg_jobs runs before int_skills which runs before the 
three marts. If stg_jobs fails, the downstream models 
do not run and dbt tells you exactly why.

**Built-in data quality tests**
Every critical column has a test. job_id is unique and 
not null. skill is not null. skill_demand_pct is not 
null. These run automatically after every dbt run. Bad 
data fails loudly — it never reaches the marts silently.

**Source freshness monitoring**
dbt checks MAX(fetched_at) in raw_jobs after every 
pipeline run. If the data is more than 8 days old it 
raises a warning. If it is more than 15 days old it 
raises an error. This catches failed fetches before 
they produce stale insights.

**Auto-generated documentation**
Every model and every column has a description. dbt 
generates a browsable documentation site from these 
automatically — including a lineage graph showing the 
full data journey from API source to mart.

<img width="1868" height="832" alt="image" src="https://github.com/user-attachments/assets/a49f2cb6-47c4-4b85-a02e-c7813533715a" />


## Why DuckDB

The usual options for a local data warehouse are SQLite 
and PostgreSQL. Both are wrong for this use case.

SQLite is row-oriented and was designed for application 
storage — fast single-row reads and writes. Running 
analytical queries across hundreds of thousands of rows 
with GROUP BY, window functions, and CROSS JOINs is not 
what it was built for. The SQL support is limited — no 
proper window functions, no UNNEST, no regex functions.

PostgreSQL has the SQL support but requires running a 
database server — installing, configuring, managing a 
service, handling connections. For a local pipeline 
this is unnecessary infrastructure overhead.

DuckDB is an in-process analytical database. The entire 
warehouse is one file. It runs inside your Python 
process — no server, no connection string, no service 
to manage. It reads JSON natively with read_json_auto. 
It supports the full analytical SQL you would use in 
Snowflake or BigQuery — window functions, UNNEST, 
CROSS JOIN, regex, EXCLUDE, LIST aggregations.

When this project migrates to BigQuery, profiles.yml 
changes. The SQL models stay identical.

---

## Data model

### Bronze — raw_jobs
One row per unique job posting fetched from Adzuna. 
Loaded by load_to_db.py. Never modified after insert. 
Deduplicated by id — the same job posting appearing 
across multiple weekly fetches is only stored once.

### Silver — stg_jobs
Cleaned and consistently typed version of raw_jobs. 
Column names standardised. Descriptions lowercased for 
consistent skill matching. Salary fields cast to 
integers. Timestamps parsed. Duplicates removed with 
ROW_NUMBER() window function. One row per unique job 
posting.

### Intermediate — int_skills
The analytical core of the pipeline. Every job posting 
CROSS JOINed against a curated skill keyword dictionary. 
Word boundary regex matching — skill must appear as a 
standalone word, not inside another word. Alias 
normalisation maps "apache spark" and "amazon web 
services" to their canonical names. One row per 
job-skill match. This is the shared foundation that 
all three marts read from.

### Gold — three marts

**mart_weekly_trends**
One row per skill per posting week. mention_count is 
how many jobs mentioned that skill. company_count is 
how many distinct companies mentioned it — a more 
meaningful signal than raw job counts since one company 
posting 50 identical jobs inflates mention_count but 
not company_count. skill_demand_pct normalises by total 
postings that week making week-over-week comparisons 
valid regardless of how many jobs were fetched.

**mart_salary**
One row per skill per posting week. Only includes jobs 
where salary data was provided. avg_salary_mid is the 
mean of (salary_min + salary_max) / 2. median_salary 
is reported alongside the average because salary 
distributions are skewed by outliers — a small number 
of very high salary postings pull the mean up 
significantly. The median gives a more honest picture 
of what a typical role pays.

**mart_company**
One row per company per posting week. Companies ranked 
within each week by total job postings. skills_required 
is a comma-separated string of every distinct skill 
that company mentioned across all their postings that 
week. skills_count shows breadth — a company with 
skills_count of 8 wants a generalist, a company with 
skills_count of 2 wants a specialist.

## Key findings (3rd week of July 2026)

<img width="1279" height="491" alt="image" src="https://github.com/user-attachments/assets/47350611-b32c-435f-83a9-7d041aecd512" />

**Skill demand**
SQL and Python skill is mentioned by a majority of companies. Cloud platforms 
(AWS, Azure) are the next tier. Specialist tools like pyspark and kafka appear in fewer postings 
but signal more senior roles.

**Salary by skill**
AWS-related roles show the highest median salary — 
jobs requiring AWS tend to be infrastructure-heavy 
senior positions rather than entry-level analyst roles. 
Python's median salary is lower despite being the most 
mentioned skill because Python appears across the full 
seniority spectrum from junior analyst to senior 
engineer.
<img width="1547" height="396" alt="image" src="https://github.com/user-attachments/assets/45e28b9e-65ae-491b-9659-7e299a22aada" />


**Company hiring activity**
<img width="1530" height="489" alt="image" src="https://github.com/user-attachments/assets/407e5378-3eb9-4bc5-890f-d9b033f764d0" />


## Pipeline operations

Every pipeline run is logged to pipeline_runs:

<img width="1422" height="275" alt="image" src="https://github.com/user-attachments/assets/aef6ea99-9955-4525-b899-a148282ec2cb" />


skipped shows how many job postings were already in 
raw_jobs from a previous run. inserted shows genuinely 
new postings that entered the market since the last run.

dbt source freshness runs automatically after each 
pipeline execution and verifies raw_jobs was updated 
within the expected window.

<img width="1290" height="786" alt="image" src="https://github.com/user-attachments/assets/625c1327-0417-4ce5-b79e-04e50b2f6d4b" />
<img width="1290" height="305" alt="image" src="https://github.com/user-attachments/assets/9c2fb740-a89b-471a-a9da-9d1111c7c6b3" />

## Running locally

```bash
git clone https://github.com/WaleedAhmed/job-market-pipeline
cd job-market-pipeline

python -m venv venv
venv\Scripts\activate          # Windows
source venv/bin/activate       # Mac/Linux

pip install -r requirements.txt

# create .env file with your Adzuna API credentials
# get free API keys at developer.adzuna.com
cp .env.example .env

# run the full pipeline
python run_pipeline.py
```

The pipeline runs end to end with one command. 
fetch_jobs.py, load_to_db.py, dbt run, dbt test, 
dbt source freshness, and history append all execute 
in sequence. If any step fails the pipeline stops 
and tells you exactly where.

## Project structure
job-market-pipeline/
│
├── fetch_jobs.py              Extract — Adzuna API ingestion
│                              Flattens nested JSON at source
│
├── load_to_db.py              Load — incremental insert to DuckDB
│                              Deduplicates by job id
│                              Logs every run to pipeline_runs
│
├── run_pipeline.py            Orchestration — runs all steps
│                              in sequence with error handling
│
├── job_transforms/            dbt project
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml    Source registration + freshness
│   │   │   ├── stg_jobs.sql   Silver layer
│   │   │   └── stg_jobs.yml   Tests + descriptions
│   │   ├── intermediate/
│   │   │   ├── int_skills.sql Skill extraction + normalisation
│   │   │   └── int_skills.yml Tests + descriptions
│   │   └── marts/
│   │       ├── mart_weekly_trends.sql
│   │       ├── mart_weekly_trends.yml
│   │       ├── mart_salary.sql
│   │       ├── mart_salary.yml
│   │       ├── mart_company.sql
│   │       ├── mart_company.yml
│   │       ├── mart_skill_matrix.sql
│   │       └── mart_skill_matrix.yml
│   └── profiles.yml           Connection config (not in repo)
│
├── .env.example               Credential template
├── .gitignore                 Excludes secrets and data files
└── requirements.txt           Python dependencies

## What comes next

- Migrate warehouse from DuckDB to BigQuery free tier
- Automate weekly runs with GitHub Actions
- Add role comparison mart — data engineer vs data 
  analyst vs ML engineer skill profiles
- Expand to additional job APIs for broader coverage
- Add Middle East specific data sources (Bayt.com)
