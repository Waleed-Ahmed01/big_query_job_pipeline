# Job Market Intelligence Pipeline
An end-to-end ELT data engineering pipeline that tracks 
skill demand, salary ranges, company hiring patterns, 
and skill co-occurrence across data domain job postings. 
Built to reflect how production pipelines are actually 
structured — not how tutorials present them.
## Architecture
<img width="2720" height="1840" alt="project_structure_diagram (1)" src="https://github.com/user-attachments/assets/3d31cb74-0816-40b2-8219-c15f46b26d5d" />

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

## Tech stack
<img width="1097" height="333" alt="image" src="https://github.com/user-attachments/assets/c3668393-ecad-4855-bee3-d7c084494a52" />

### | Layer | Tool | Why this tool |

| Layer | Tool | Why this tool |
|-------|------|---------------|
| **Ingestion** | Python + `requests` | Lightweight and flexible. Keeps extraction and loading logic cleanly separated without unnecessary framework overhead. |
| **Storage** | DuckDB | Zero infrastructure, columnar storage, excellent analytical performance, and native JSON support. Similar architecture to Snowflake and BigQuery, making future migration straightforward. |
| **Transformation** | dbt | Industry standard for analytics engineering. Handles dependency ordering, testing, documentation, and version-controlled SQL. Replaces hundreds of lines of fragile transformation code. |
| **Orchestration** | `run_pipeline.py` | Executes the complete pipeline with a single command: fetch → load → transform → test → source freshness checks. |
| **Data Quality** | dbt Tests | Enforces `not_null` and `unique` constraints on critical columns so the pipeline fails fast instead of silently producing incorrect data. |
| **Monitoring** | dbt Source Freshness | Monitors raw data freshness. Warns if `raw_jobs` has not been updated for 8 days and fails after 15 days, helping detect ingestion issues before stale data reaches downstream models. |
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
<img width="1825" height="621" alt="dbt-dag" src="https://github.com/user-attachments/assets/54bc7144-d67b-43d7-90fd-ed0257c69c9d" />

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

### Gold — four marts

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

**mart_skill_matrix**
These co-occurrence patterns are more actionable 
than individual skill counts. They show which 
skills are expected together, which combinations 
signal senior roles, and where to invest learning 
time to match real hiring patterns.
<img width="811" height="645" alt="image" src="https://github.com/user-attachments/assets/31f3f6a3-9bc7-443d-9781-aea7979d048d" />

## Key findings (3rd week of July 2026)

<img width="1279" height="491" alt="image" src="https://github.com/user-attachments/assets/47350611-b32c-435f-83a9-7d041aecd512" />

**Skill demand**
Cloud and foundational skills dominate the top of 
the demand table — AWS, SQL, and Python collectively 
appear in the vast majority of postings. What is 
worth noting is the difference between mention count 
and company count. SQL appears across 155 distinct 
companies while AWS appears across 99, despite AWS 
having a higher raw mention count. This suggests SQL 
is genuinely universal across the market while AWS 
demand is more concentrated among specific employers. 
Company count is the more honest signal of how broadly 
a skill is valued.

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
Amazon leads by a significant margin with 82 postings 
in this snapshot — reflecting both its scale and 
its heavy investment in data infrastructure. 
SynergisticIT and Jobot are staffing-oriented 
companies aggregating demand from multiple clients, 
which explains their high posting counts.

The skills_required column reveals hiring philosophy. 
Adecco lists 8 distinct skills across its postings, 
indicating broad generalist demand. Companies with 
skills_count of 1 or 2 — like Stryker and Bright 
Vision Technologies — are hiring for specific 
capability, not breadth.

<img width="1530" height="489" alt="image" src="https://github.com/user-attachments/assets/407e5378-3eb9-4bc5-890f-d9b033f764d0" />

**Skill co-occurrence**
Python and SQL appear together in 111 postings — 
15.4% of the full dataset. This is the strongest 
co-occurrence pair and confirms what practitioners 
already know: these two skills are effectively a 
baseline requirement, not differentiators.

<img width="500" height="578" alt="image" src="https://github.com/user-attachments/assets/8fa4c6c1-e69e-4a95-a54a-bde253e9cb63" />


## Pipeline operations

Every pipeline run is logged to pipeline_runs:

<img width="1422" height="275" alt="image" src="https://github.com/user-attachments/assets/aef6ea99-9955-4525-b899-a148282ec2cb" />


skipped shows how many job postings were already in 
raw_jobs from a previous run. inserted shows genuinely 
new postings that entered the market since the last run.

dbt source freshness runs automatically after each 
pipeline execution and verifies raw_jobs was updated 
within the expected window.

<img width="1000" height="500" alt="image" src="https://github.com/user-attachments/assets/625c1327-0417-4ce5-b79e-04e50b2f6d4b" />
<img width="1000" height="305" alt="image" src="https://github.com/user-attachments/assets/9c2fb740-a89b-471a-a9da-9d1111c7c6b3" />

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
```text
job-market-pipeline/
│
├── fetch_jobs.py              # Extract — Adzuna API ingestion
│                               Flattens nested JSON at source
│
├── load_to_db.py              # Load — Incremental insert into DuckDB
│                               Deduplicates by job ID
│                               Logs every run to pipeline_runs
│
├── run_pipeline.py            # Orchestration — Executes pipeline
│                               Runs all steps sequentially with error handling
│
├── job_transforms/            # dbt project
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml        # Source registration & freshness tests
│   │   │   ├── stg_jobs.sql       # Silver layer transformations
│   │   │   └── stg_jobs.yml       # Tests & documentation
│   │   │
│   │   ├── intermediate/
│   │   │   ├── int_skills.sql     # Skill extraction & normalization
│   │   │   └── int_skills.yml     # Tests & documentation
│   │   │
│   │   └── marts/
│   │       ├── mart_weekly_trends.sql
│   │       ├── mart_weekly_trends.yml
│   │       ├── mart_salary.sql
│   │       ├── mart_salary.yml
│   │       ├── mart_company.sql
│   │       ├── mart_company.yml
│   │       ├── mart_skill_matrix.sql
│   │       └── mart_skill_matrix.yml
│   │
│   └── profiles.yml           # Local dbt connection config (excluded from Git)
│
├── .env.example               # Environment variable template
├── .gitignore                 # Excludes secrets, virtual env, and database files
└── requirements.txt           # Python dependencies
```

## What comes next

- Migrate warehouse from DuckDB to BigQuery free tier
- Automate weekly runs with GitHub Actions
- Add role comparison mart — data engineer vs data 
  analyst vs ML engineer skill profiles
- Expand to additional job APIs for broader coverage
- Add Middle East specific data sources (Bayt.com)
