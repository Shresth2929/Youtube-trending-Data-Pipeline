# AWS Data Engineering Complete Study Guide & Interview Preparation

**Project:** YouTube Trending Data Pipeline – AWS S3, Lambda, Glue, Athena, and Step Functions  
**Original Repository:** [darshilparmar/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction](https://github.com/darshilparmar/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction)  
**Original Creator Attribution:** Darshil Parmar (git commit author: `darshil`)  
**Target Role:** AWS Data Engineer Trainee — CARE Health Insurance Limited  

> [!IMPORTANT]
> **Verification & Honesty Note:** Every technical claim in this guide has been verified directly against the cloned repository source files. Where the `README.md` or architecture diagram (`YouTube Trending Data Pipeline.png`) differs from the actual code—or where features are documented but unimplemented—those differences are explicitly flagged so you never make inaccurate claims in an interview.

---

## Table of Contents

1. [Executive Summary & Attribution](#1-executive-summary--attribution)
2. [Repository Structure & Complete Inventory (Part 1)](#2-repository-structure--complete-inventory-part-1)
3. [Complete Architecture & Service Interactions (Part 2)](#3-complete-architecture--service-interactions-part-2)
4. [File-by-File Source Code Deep Dive (Part 3)](#4-file-by-file-source-code-deep-dive-part-3)
5. [AWS Services in Depth: Implemented vs. Related (Parts 2 & 7)](#5-aws-services-in-depth-implemented-vs-related-parts-2--7)
6. [Data Engineering Fundamentals (Part 4)](#6-data-engineering-fundamentals-part-4)
7. [Python, Pandas, Boto3 & PySpark Mastery (Part 5)](#7-python-pandas-boto3--pyspark-mastery-part-5)
8. [SQL & Data Warehousing Mastery (Part 6)](#8-sql--data-warehousing-mastery-part-6)
9. [Project Execution, Deployment & Debugging Guide (Part 8)](#9-project-execution-deployment--debugging-guide-part-8)
10. [Insurance Industry Application: Hypothetical CARE Health Insurance Architecture (Part 9)](#10-insurance-industry-application-hypothetical-care-health-insurance-architecture-part-9)
11. [Comprehensive Interview Question Bank — 280 Q&As (Part 10)](#11-comprehensive-interview-question-bank--280-qas-part-10)
12. [Project Presentation Scripts & Interview Defense (Part 11)](#12-project-presentation-scripts--interview-defense-part-11)
13. [Important Revision Notes](#13-important-revision-notes)
14. [Technical Gaps, Bugs & Production Improvements](#14-technical-gaps-bugs--production-improvements)

---

## 1. Executive Summary & Attribution

### What This Project Does
This open-source project, originally created by **Darshil Parmar**, implements an end-to-end, serverless/managed **AWS Medallion (Bronze → Silver → Gold) batch data pipeline** for YouTube trending video analytics.

In plain English:
1. **Extract (Ingest):** An AWS Lambda function (`lambdas/youtube_api_integstion/lambda_function.py`) calls the **YouTube Data API v3** for up to 10 countries (`US,GB,CA,DE,FR,IN,JP,KR,MX,RU`) to fetch the top 50 currently trending videos and category lookup mappings, saving them as raw JSON files in an Amazon S3 **Bronze** bucket. Historical Kaggle CSV/JSON datasets (also included in `data/`) can be uploaded manually via `scripts/aws_copy.sh`.
2. **Transform to Silver (Cleansed Layer):** Two processes run in parallel:
   - An **AWS Glue PySpark job** (`glue_jobs/bronze_to_silver_statistics.py`) reads raw video statistics from the Bronze Glue Data Catalog table, handles both API JSON and Kaggle CSV schemas, enforces types, cleanses nulls, parses dates, computes `like_ratio` and `engagement_rate`, deduplicates rows, and writes Snappy-compressed **Parquet** files partitioned by `region` into the S3 **Silver** bucket (`clean_statistics`).
   - An **AWS Lambda function** (`lambdas/json_to_parquet/lambda_function.py`) flattens nested category JSON into tabular data using `pandas.json_normalize`, deduplicates category IDs, adds metadata, and writes Parquet files partitioned by `region` into the S3 **Silver** bucket (`clean_reference_data`).
3. **Validate (Data Quality Gate):** A **Data Quality Lambda** (`data_quality/dq_lambda.py`) queries the Silver tables via **Amazon Athena** (`awswrangler.athena.read_sql_query`) to check row counts, null percentages, required schema columns, view-count sanity ranges, and data freshness. If validation fails, it publishes an **Amazon SNS** alert and blocks Gold processing.
4. **Aggregate to Gold (Analytics Layer):** An **AWS Glue PySpark job** (`glue_jobs/silver_to_gold_analytics.py`) joins `clean_statistics` with `clean_reference_data` (using a broadcast join) and produces three analytics-ready Parquet tables in S3 **Gold** (`trending_analytics`, `channel_analytics`, and `category_analytics`) registered in the Glue Data Catalog for Athena/QuickSight querying.
5. **Orchestrate:** **AWS Step Functions** (`step_functions/pipeline_orchestation.json`) coordinates Ingestion → Wait → Parallel Silver Transforms → Data Quality Gate → Choice Branch → Gold Aggregation → SNS Success/Failure Notifications, with retries and catch blocks.

### Attribution & Interview Honesty
- You **cloned** and **reverse-engineered** Darshil Parmar's open-source repository to study real-world AWS Data Engineering patterns.
- Never claim in an interview that you built this repository from scratch. Instead, frame it accurately: *"I studied and reverse-engineered Darshil Parmar's open-source AWS YouTube Trending Data Pipeline to understand Medallion architecture, Step Functions orchestration, PySpark ETL in Glue, and Data Quality gates—and I even audited its IAM policies, EventBridge/Step Functions payload contracts, and Glue partition pushdowns to identify production gaps."* That level of honesty + engineering depth impresses senior interviewers far more than pretending to own an open-source repo.

### Implementation Status Matrix (Fact Check)

| Feature / Component | Implemented in Code | Documented in README / Diagram | Status / Reality Check |
|---|---|---|---|
| YouTube API v3 Ingestion Lambda | `lambdas/youtube_api_integstion/lambda_function.py` | Yes | **Implemented** (Python + `urllib` + `boto3`). |
| Historical Kaggle CSV/JSON Data & Upload Script | `data/*`, `scripts/aws_copy.sh` | Yes | **Implemented**, but `aws_copy.sh` has bucket typo `brozne`. |
| JSON-to-Parquet Reference Lambda | `lambdas/json_to_parquet/lambda_function.py` | Yes | **Implemented** for S3 event payloads; **broken** when called by Step Functions with `{"triggered_by": "step_functions"}`. |
| Bronze → Silver PySpark Glue Job | `glue_jobs/bronze_to_silver_statistics.py` | Yes | **Implemented**, but `push_down_predicate` hardcodes only 4 regions (`ca,gb,us,in`) instead of 10. |
| Data Quality Validation Lambda | `data_quality/dq_lambda.py` | Yes | **Implemented** using `awswrangler` + Athena (`LIMIT 10000`). |
| Silver → Gold PySpark Glue Job | `glue_jobs/silver_to_gold_analytics.py` | Yes | **Implemented** (3 Gold tables), minor column-name discrepancies vs README. |
| Step Functions State Machine | `step_functions/pipeline_orchestation.json` | Yes | **Implemented** with hardcoded account ID `206986907456` and `ap-south-1` ARNs. |
| IAM Permission Policies | `iam_permission/*.json` | Referenced in Prerequisites | **Partially implemented**: 3 policy JSONs exist, but use `us-east-1`, `YOUR_ACCOUNT_ID`, and lack CloudWatch/Glue/Athena-bucket permissions. |
| Amazon EventBridge Schedule | Not in repo (CLI snippet only in README) | Yes (README + PNG) | **Documented only** — no IaC/rule JSON in repo. |
| AWS Glue Crawler (Bronze) | Not in repo | Yes (PNG diagram) | **Missing** — required to catalog Bronze before Glue runs, not provided in repo. |
| Amazon Athena / QuickSight | `dq_lambda.py` runs Athena SQL; README has 1 SQL snippet | Yes (README + PNG) | **Athena partially used** via DQ Lambda; **QuickSight documented only**. |
| S3 Glacier Lifecycle Archive | Not in repo | Yes (PNG diagram) | **Documented in diagram only** — no lifecycle policy in repo. |
| Amazon CloudWatch Alarms/Dashboards | Standard `logging` in Python scripts | Yes (README + PNG) | **Implicit logs only** — no custom metrics/alarms IaC. |
| Amazon Redshift / Amazon EMR | Not in repo | Mentioned in study scope | **Not used** in this project (covered in Parts 7 & 9 as related/enterprise options). |

---

## 2. Repository Structure & Complete Inventory (Part 1)

### Complete Directory Tree

```text
youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/
├── README.md                                  # Project documentation, setup CLI commands & overview (442 lines)
├── YouTube Trending Data Pipeline.png         # Visual architecture diagram (3.17 MB)
├── data/                                      # Kaggle historical CSVs & YouTube category JSONs (20 files)
│   ├── CAvideos.csv / CA_category_id.json     # Canada (~64.1 MB CSV, ~8.2 KB JSON)
│   ├── DEvideos.csv / DE_category_id.json     # Germany (~63.0 MB CSV, ~8.2 KB JSON)
│   ├── FRvideos.csv / FR_category_id.json     # France (~51.4 MB CSV, ~8.2 KB JSON)
│   ├── GBvideos.csv / GB_category_id.json     # Great Britain (~53.2 MB CSV, ~8.2 KB JSON)
│   ├── INvideos.csv / IN_category_id.json     # India (~59.6 MB CSV, ~8.2 KB JSON)
│   ├── JPvideos.csv / JP_category_id.json     # Japan (~28.7 MB CSV, ~8.2 KB JSON)
│   ├── KRvideos.csv / KR_category_id.json     # South Korea (~34.8 MB CSV, ~8.2 KB JSON)
│   ├── MXvideos.csv / MX_category_id.json     # Mexico (~45.2 MB CSV, ~8.2 KB JSON)
│   ├── RUvideos.csv / RU_category_id.json     # Russia (~76.3 MB CSV, ~8.2 KB JSON)
│   └── USvideos.csv / US_category_id.json     # United States (~62.8 MB CSV, ~8.5 KB JSON)
├── lambdas/
│   ├── youtube_api_integstion/                # (Note typo: 'integstion') Live API ingestion Lambda
│   │   └── lambda_function.py                 # Fetches trending videos & categories (202 lines)
│   └── json_to_parquet/                       # Reference data transformation Lambda
│       └── lambda_function.py                 # Normalizes JSON categories to Silver Parquet (173 lines)
├── glue_jobs/
│   ├── bronze_to_silver_statistics.py         # PySpark ETL: Bronze raw → Silver clean_statistics (251 lines)
│   └── silver_to_gold_analytics.py            # PySpark ETL: Silver → 3 Gold analytics tables (229 lines)
├── data_quality/
│   └── dq_lambda.py                           # Athena-backed Data Quality validation Lambda (238 lines)
├── step_functions/
│   └── pipeline_orchestation.json             # (Note typo: 'orchestation') ASL state machine (231 lines)
├── iam_permission/
│   ├── yt-data-pipeline-glue-access.json      # IAM policy template for Glue S3 access (25 lines)
│   ├── yt-data-pipeline-lambda-access.json    # IAM policy template for Lambda roles (50 lines)
│   └── yt-data-pipeline-sfn-access.json       # IAM policy template for Step Functions role (25 lines)
└── scripts/
    ├── aws_copy.sh                            # Bash script to upload data/* to Bronze S3 (22 lines)
    └── information.md                         # Author's dev resource names & CLI arg notes (22 lines)
```

### Complete File Inventory Table

| File Path | Type | Size / Lines | Purpose | Entry Point / Invocation |
|---|---|---|---|---|
| [README.md](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/README.md) | Markdown | 442 lines | Architecture overview, setup instructions, Gold schema docs, CLI commands | Documentation |
| [YouTube Trending Data Pipeline.png](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/YouTube%20Trending%20Data%20Pipeline.png) | PNG Image | 3.17 MB | End-to-end visual architecture diagram | Visual reference |
| [lambdas/youtube_api_integstion/lambda_function.py](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/lambdas/youtube_api_integstion/lambda_function.py) | Python | 202 lines | Calls YouTube Data API v3 (`/videos`, `/videoCategories`), writes raw JSON to Bronze S3 | `lambda_handler(event, context)` via Step Functions or EventBridge |
| [lambdas/json_to_parquet/lambda_function.py](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/lambdas/json_to_parquet/lambda_function.py) | Python | 173 lines | Reads Bronze category JSON, flattens with `pd.json_normalize`, writes Parquet to Silver S3 + Catalog | `lambda_handler(event, context)` via S3 Event (intended) or Step Functions (currently broken payload) |
| [glue_jobs/bronze_to_silver_statistics.py](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/glue_jobs/bronze_to_silver_statistics.py) | PySpark | 251 lines | Reads Bronze catalog table, standardizes API JSON or Kaggle CSV, cleanses, deduplicates, computes ratios, writes Silver Parquet + Catalog | Glue `glueetl` script via `RunBronzeToSilverGlueJob` |
| [glue_jobs/silver_to_gold_analytics.py](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/glue_jobs/silver_to_gold_analytics.py) | PySpark | 229 lines | Reads `clean_statistics` & `clean_reference_data`, broadcast joins, builds `trending_analytics`, `channel_analytics`, `category_analytics` | Glue `glueetl` script via `RunSilverToGoldGlueJob` |
| [data_quality/dq_lambda.py](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/data_quality/dq_lambda.py) | Python | 238 lines | Runs 5 DQ checks on Silver tables via Athena (`wr.athena.read_sql_query`), alerts SNS on failure, returns `quality_passed` | `lambda_handler(event, context)` via Step Functions |
| [step_functions/pipeline_orchestation.json](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/step_functions/pipeline_orchestation.json) | ASL JSON | 231 lines | Orchestrates Ingestion → Wait → Parallel Silver → DQ → Choice → Gold → SNS notifications | Triggered manually or via EventBridge (`StartAt: IngestFromYouTubeAPI`) |
| [iam_permission/yt-data-pipeline-glue-access.json](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-access.json) *(actual: [yt-data-pipeline-glue-access.json](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/iam_permission/yt-data-pipeline-glue-access.json))* | IAM JSON | 25 lines | Grants S3 read/write/delete on 4 buckets (`us-east-1` template) | Attached to Glue IAM Role |
| [iam_permission/yt-data-pipeline-lambda-access.json](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/iam_permission/yt-data-pipeline-lambda-access.json) | IAM JSON | 50 lines | Grants S3 (Bronze/Silver), Glue Catalog, SNS Publish, Athena query execution | Attached to Lambda IAM Role(s) |
| [iam_permission/yt-data-pipeline-sfn-access.json](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/iam_permission/yt-data-pipeline-sfn-access.json) | IAM JSON | 25 lines | Grants `lambda:InvokeFunction`, Glue job run control, `sns:Publish` | Attached to Step Functions IAM Role |
| [scripts/aws_copy.sh](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/scripts/aws_copy.sh) | Shell | 22 lines | Runs 20 `aws s3 cp` commands to upload `data/*.csv` and `data/*.json` to Bronze S3 | Manual CLI execution from `data/` |
| [scripts/information.md](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/scripts/information.md) | Markdown | 22 lines | Scratchpad of author's `ap-south-1` bucket names, SNS ARN, Glue DBs, CLI args | Reference notes |
| `data/{REGION}videos.csv` (10 files) | CSV | ~28–76 MB each | Historical Kaggle YouTube trending datasets (16 columns, ~20k–45k rows per file) | Uploaded by `aws_copy.sh` |
| `data/{REGION}_category_id.json` (10 files) | JSON | ~8.2–8.5 KB each | Historical YouTube category ID → title mapping (`youtube#videoCategoryListResponse`) | Uploaded by `aws_copy.sh` |

### Dependencies, Libraries & Environment Variables

#### Python & PySpark Dependencies
1. **Standard Library:** `os`, `json`, `sys`, `logging`, `datetime` (`timezone`, `timedelta`), `urllib.request`, `urllib.error`, `urllib.parse`.
2. **AWS SDK (`boto3`):** Included natively in AWS Lambda Python runtimes; used for `s3`, `sns`.
3. **AWS SDK for pandas (`awswrangler`) + `pandas`:** Used in `lambdas/json_to_parquet/lambda_function.py` and `data_quality/dq_lambda.py`. **Not included in default Lambda Python 3.9 runtime**—requires attaching the AWS-managed `AWSSDKPandas` Lambda Layer or bundling dependencies in a deployment package.
4. **PySpark & AWS Glue (`awsglue`, `pyspark`):** Provided automatically by the AWS Glue 4.0 runtime (`GlueContext`, `DynamicFrame`, `getResolvedOptions`, `Job`, `pyspark.sql.functions`, `Window`, `types`).

#### Environment Variables & Job Arguments

| Component | Variable / Parameter | Required? | Default in Code | Purpose |
|---|---|---|---|---|
| `youtube_api_integstion` | `YOUTUBE_API_KEY` | **Yes** (`os.environ[...]`) | None | Google API key for YouTube Data API v3 |
| `youtube_api_integstion` | `S3_BUCKET_BRONZE` | **Yes** (`os.environ[...]`) | None | Target S3 bucket for raw JSON |
| `youtube_api_integstion` | `YOUTUBE_REGIONS` | Optional | `"US,GB,CA,DE,FR,IN,JP,KR,MX,RU"` | Comma-separated ISO country codes |
| `youtube_api_integstion` | `SNS_ALERT_TOPIC_ARN` | Optional | `""` | SNS topic ARN for partial-failure alerts |
| `json_to_parquet` | `S3_BUCKET_SILVER` | **Yes** (`os.environ[...]`) | None | Target S3 bucket for reference Parquet |
| `json_to_parquet` | `GLUE_DB_SILVER` | Optional | `"yt_pipeline_silver_dev"` | Target Silver Glue database |
| `json_to_parquet` | `GLUE_TABLE_REFERENCE` | Optional | `"clean_reference_data"` | Target Silver Glue table |
| `json_to_parquet` | `SNS_ALERT_TOPIC_ARN` | Optional | `""` | SNS topic ARN for failure alerts |
| `dq_lambda` | `SNS_ALERT_TOPIC_ARN` | Optional | `""` | SNS topic ARN for DQ failure alerts |
| `dq_lambda` | `DQ_MIN_ROW_COUNT` | Optional | `"10"` | Minimum rows required per table |
| `dq_lambda` | `DQ_MAX_NULL_PERCENT` | Optional | `"5.0"` | Max allowed null % on critical columns |
| `dq_lambda` | `S3_BUCKET_SILVER` | *Docstring only* | Unused in code | Listed in docstring/README, not read in code |
| `bronze_to_silver_statistics` | `--JOB_NAME`, `--bronze_database`, `--bronze_table`, `--silver_bucket`, `--silver_database`, `--silver_table` | **Yes** (`getResolvedOptions`) | Passed by Step Functions | Bronze source & Silver destination configuration |
| `silver_to_gold_analytics` | `--JOB_NAME`, `--silver_database`, `--gold_bucket`, `--gold_database` | **Yes** (`getResolvedOptions`) | Passed by Step Functions | Silver source & Gold destination configuration |

### Data Files & Formats
- **Kaggle CSVs (`data/{CC}videos.csv`):** 16 columns:
  `video_id, trending_date, title, channel_title, category_id, publish_time, tags, views, likes, dislikes, comment_count, thumbnail_link, comments_disabled, ratings_disabled, video_error_or_removed, description`.
  - Notice `trending_date` uses `YY.DD.MM` format (e.g., `17.14.11` = November 14, 2017).
  - Multi-line descriptions contain `\n` inside double quotes; `tags` are pipe-delimited (`"tag1"|"tag2"`).
- **Category JSONs (`data/{CC}_category_id.json`):** Nested JSON object with `"kind": "youtube#videoCategoryListResponse"`, `"etag"`, and `"items": [ { "kind", "etag", "id", "snippet": { "channelId", "title", "assignable" } } ]`.

### Entry Points & Execution Flow
1. **Trigger:** EventBridge scheduled rule (documented in README, e.g., `rate(6 hours)`) or manual `aws stepfunctions start-execution` triggers `yt-data-pipeline` (`step_functions/pipeline_orchestation.json`).
2. **Step 1 (`IngestFromYouTubeAPI`):** Invokes `yt-data-pipeline-youtube-ingestion-dev`, fetching trending videos & categories for 10 regions into Bronze S3.
3. **Step 2 (`WaitForS3Consistency`):** Waits 10 seconds.
4. **Step 3 (`ProcessInParallel`):** Runs two branches concurrently:
   - Branch A (`TransformReferenceData`): Invokes `yt-data-pipeline-json-to-parquet-dev`. *(See Gap #1: payload mismatch.)*
   - Branch B (`RunBronzeToSilverGlueJob`): Runs Glue job `yt-data-pipeline-bronze-to-silver-dev` synchronously (`.sync`), reading `yt_pipeline_bronze_dev.raw_statistics` and writing `yt_pipeline_silver_dev.clean_statistics`.
5. **Step 4 (`RunDataQualityChecks`):** Invokes `yt-data-pipeline-data-quality-dev` against `clean_statistics` and `clean_reference_data`.
6. **Step 5 (`EvaluateDataQuality`):** Step Functions `Choice` state checks `$.dq_result.Payload.quality_passed == true`.
7. **Step 6 (`RunSilverToGoldGlueJob`):** If passed, runs Glue job `yt-data-pipeline-silver-to-gold-dev` (`.sync`), writing 3 Gold tables.
8. **Step 7 (`NotifySuccess` / Failure states):** Publishes status message to Amazon SNS.

---

## 3. Complete Architecture & Service Interactions (Part 2)

### End-to-End Architecture Diagram

```mermaid
flowchart LR
    subgraph Sources["Data Sources"]
        YT["YouTube Data API v3"]
        KAG["Kaggle Historical CSV & JSON"]
    end

    subgraph Bronze["Bronze Layer (Raw S3)"]
        ING["Lambda: youtube_api_integstion"]
        SH["Script: aws_copy.sh"]
        S3B[("S3 Bronze Bucket<br/>JSON + CSV")]
        CRAWL["Glue Crawler<br/>(Diagrammed, not in repo)"]
    end

    subgraph Silver["Silver Layer (Cleansed Parquet)"]
        J2P["Lambda: json_to_parquet"]
        B2S["Glue PySpark: bronze_to_silver_statistics"]
        S3S[("S3 Silver Bucket<br/>Snappy Parquet")]
        CATS["Glue Data Catalog<br/>(clean_statistics, clean_reference_data)"]
    end

    subgraph DQ["Data Quality Gate"]
        DQL["Lambda: dq_lambda"]
        ATH_DQ["Amazon Athena<br/>(via awswrangler)"]
        CHOICE{"quality_passed == true?"}
    end

    subgraph Gold["Gold Layer (Business Aggregations)"]
        S2G["Glue PySpark: silver_to_gold_analytics"]
        S3G[("S3 Gold Bucket<br/>trending / channel / category_analytics")]
        CATG["Glue Data Catalog<br/>(Gold DB)"]
    end

    subgraph Consume["Consumption & Ops"]
        ATH["Amazon Athena"]
        QS["Amazon QuickSight (Diagrammed)"]
        SNS["Amazon SNS Alerts"]
        CW["CloudWatch Logs"]
        SFN["AWS Step Functions + EventBridge"]
    end

    YT --> ING --> S3B
    KAG --> SH --> S3B
    S3B --> CRAWL
    S3B --> J2P --> S3S
    S3B --> B2S --> S3S
    S3S --> CATS
    CATS --> DQL <--> ATH_DQ
    DQL --> CHOICE
    CHOICE -- "Yes" --> S2G --> S3G --> CATG --> ATH --> QS
    CHOICE -- "No" --> SNS
    SFN -. "Orchestrates" .-> ING
    SFN -. "Orchestrates" .-> J2P
    SFN -. "Orchestrates" .-> B2S
    SFN -. "Orchestrates" .-> DQL
    SFN -. "Orchestrates" .-> S2G
    ING -. "Logs" .-> CW
    B2S -. "Logs" .-> CW
```

### Detailed Service Breakdown (12 Core Services)

Below, every service listed in your preparation blueprint is broken down across all 7 dimensions: **What it is**, **Why needed**, **Problem solved**, **How this project uses it**, **Implementing file**, **Failure impact**, and **Insurance company use cases**.

#### 1. YouTube Data API v3
1. **What it is:** Google's RESTful HTTP API for retrieving YouTube metadata (videos, channels, playlists, categories).
2. **Why it is needed:** Replaces static, outdated 2017–2018 Kaggle CSV files with live trending video data.
3. **Problem it solves:** Eliminates manual dataset downloads and enables automated daily/hourly ingestion.
4. **How this project uses it:** `fetch_trending_videos()` calls `/youtube/v3/videos?part=snippet,statistics,contentDetails&chart=mostPopular&maxResults=50` and `fetch_video_categories()` calls `/youtube/v3/videoCategories?part=snippet` per region.
5. **Implemented in:** `lambdas/youtube_api_integstion/lambda_function.py` (lines 41–79).
6. **If it fails:** `HTTPError`/`URLError` is caught per region (`lines 149–156, 177–180`), logged, added to `results["failed"]`, and triggers an SNS partial-failure alert. Note: Because exceptions are caught internally and the Lambda still returns `statusCode: 200`, Step Functions will **not** enter its `Retry` or `NotifyIngestionFailure` state on partial API failure!
7. **Insurance use case:** Comparable to external third-party APIs such as **ABDM (Ayushman Bharat Digital Mission) APIs**, **VAHAN/IIB motor/health registries**, **hospital network empanelment APIs**, or **CIBIL/KYC verification APIs** ingested periodically.

#### 2. AWS Lambda
1. **What it is:** Event-driven, serverless compute service that runs code on demand (up to 15 min max execution, up to 10 GB RAM) without provisioning servers.
2. **Why it is needed:** Ideal for lightweight, fast, I/O-bound tasks (REST API calls, small JSON parsing, triggering Athena SQL checks) where spinning up a Spark cluster would be overkill and slow.
3. **Problem it solves:** Eliminates idle EC2/server costs and auto-scales per invocation.
4. **How this project uses it:** Three functions:
   - `youtube_api_integstion` (API → Bronze JSON)
   - `json_to_parquet` (Reference JSON → Silver Parquet)
   - `dq_lambda` (Silver Data Quality validation via Athena)
5. **Implemented in:** `lambdas/youtube_api_integstion/lambda_function.py`, `lambdas/json_to_parquet/lambda_function.py`, `data_quality/dq_lambda.py`.
6. **If it fails:** Ingestion stops (no new raw data), reference categories don't update, or the DQ gate fails/errors out—halting Gold aggregation via Step Functions `Catch` or `Choice` states and sending SNS alerts.
7. **Insurance use case:** Real-time claim document upload triggers (S3 → Lambda → OCR/Textract initiation), policy webhook ingestion from payment gateways (Razorpay/PayU), or lightweight DQ validation before actuarial reporting.

#### 3. Amazon S3 (Simple Storage Service)
1. **What it is:** Virtually unlimited, 11-nines durability (`99.999999999%`) object storage with pay-per-GB pricing and lifecycle tiers.
2. **Why it is needed:** Serves as the central **Data Lake** storage backbone decoupling storage from compute (Lambda, Glue, Athena all read/write S3).
3. **Problem it solves:** Traditional databases/SANs are expensive and rigid for raw JSON/CSV + columnar Parquet at scale; S3 stores multi-format data cheaply with Hive-style folder partitioning (`region=us/date=2026-04-01/`).
4. **How this project uses it:** Uses 4 buckets (`bronze`, `silver`, `gold`, `script`) storing raw JSON/CSV in Bronze, cleansed Snappy Parquet in Silver, aggregated Snappy Parquet in Gold, and Glue PySpark `.py` scripts in Script bucket.
5. **Implemented in:** All Lambdas, both Glue jobs, `scripts/aws_copy.sh`, `scripts/information.md`, `iam_permission/*.json`.
6. **If it fails:** Bucket misconfiguration, wrong IAM permissions, or typos (like `brozne` in `aws_copy.sh`) cause `AccessDenied` or `NoSuchBucket` failures across every stage.
7. **Insurance use case:** Landing zone for daily policy issuance extracts, hospital claim PDFs/images, TPA (Third-Party Administrator) claim feeds, and immutable audit archives (IRDAI regulatory retention in S3 Glacier).

#### 4. AWS Glue (ETL)
1. **What it is:** Serverless Apache Spark (PySpark) ETL service that provisions, scales, and tears down Spark workers (`G.1X`, `G.2X`) automatically.
2. **Why it is needed:** Kaggle CSVs are ~28–76 MB each (~540 MB total across 10 regions) and grow daily—too large/complex for Lambda's memory/15-minute limit when performing distributed joins, window deduplication, and multi-table Parquet aggregations.
3. **Problem it solves:** Runs distributed PySpark transformations without managing EMR clusters, HDFS, or Spark master/worker tuning manually.
4. **How this project uses it:** Two Glue 4.0 jobs: `bronze_to_silver_statistics.py` (cleansing, type casting, derived KPIs, window deduplication) and `silver_to_gold_analytics.py` (broadcast join + 3 analytical aggregations).
5. **Implemented in:** `glue_jobs/bronze_to_silver_statistics.py`, `glue_jobs/silver_to_gold_analytics.py`, invoked via `arn:aws:states:::glue:startJobRun.sync` in `step_functions/pipeline_orchestation.json`.
6. **If it fails:** Step Functions retries twice (`IntervalSeconds: 60, BackoffRate: 2`) and on persistent failure routes to `NotifyTransformFailure` or `NotifyGoldFailure` SNS states. Silver or Gold tables are not updated.
7. **Insurance use case:** Nightly batch Spark ETL joining millions of policy master records, premium transaction logs, and medical claim line items to compute loss ratios and IBNR (Incurred But Not Reported) actuarial datasets.

#### 5. PySpark
1. **What it is:** The Python API for Apache Spark—a distributed in-memory data processing engine.
2. **Why it is needed:** Allows writing expressive DataFrame transformations (`select`, `filter`, `withColumn`, `groupBy`, `Window`, `broadcast` join) in Python while executing in parallel across Spark executors.
3. **Problem it solves:** Pandas runs on a single machine in single-node RAM and crashes on multi-GB datasets; PySpark distributes partitions across a cluster.
4. **How this project uses it:** Used inside both Glue scripts (`F.when`, `F.to_date`, `F.coalesce`, `Window.partitionBy().orderBy()`, `F.broadcast()`, `F.collect_set()`).
5. **Implemented in:** `glue_jobs/bronze_to_silver_statistics.py` and `glue_jobs/silver_to_gold_analytics.py`.
6. **If it fails:** Schema mismatches, memory OOM on skewed joins, or missing columns throw Spark `AnalysisException` / `Py4JJavaError` inside Glue, failing the Glue job run.
7. **Insurance use case:** Deduplicating multi-million-row hospital claim submissions, computing rolling 12-month claim frequency per policyholder using Window functions, and masking/hashing PII at scale.

#### 6. AWS Glue Data Catalog
1. **What it is:** A managed Apache Hive Metastore-compatible metadata repository storing database names, table schemas, column types, S3 locations, SerDes, and partition keys.
2. **Why it is needed:** S3 only stores bytes/files; SQL engines like Athena and Spark ETL jobs need a schema layer to know column names, types, and where partitions live.
3. **Problem it solves:** Decouples metadata from S3 files so both Glue and Athena share a single source of truth ("schema-on-read" catalog).
4. **How this project uses it:** Three databases (`yt_pipeline_bronze_dev`, `yt_pipeline_silver_dev`, `yt_pipeline_gold_dev`). Glue jobs and `awswrangler` read from and auto-update Catalog tables (`enableUpdateCatalog=True`, `updateBehavior="UPDATE_IN_DATABASE"`). *(Note: Bronze Crawler is shown in diagram but missing in repo.)*
5. **Implemented in:** Referenced in `bronze_to_silver_statistics.py`, `silver_to_gold_analytics.py`, `json_to_parquet/lambda_function.py`, `dq_lambda.py`, and `step_functions/pipeline_orchestation.json`.
6. **If it fails:** Glue jobs fail with `EntityNotFoundException` (`Table not found`), and Athena queries fail because tables/partitions aren't registered.
7. **Insurance use case:** Enterprise Data Catalog tracking `bronze_claims`, `silver_claims_cleansed`, `silver_policy_master`, and `gold_loss_ratio_mart` so actuarial, fraud, and finance teams discover tables consistently.

#### 7. AWS Step Functions
1. **What it is:** Serverless workflow orchestrator based on Amazon States Language (ASL) JSON state machines.
2. **Why it is needed:** Pipelines have dependencies (Bronze must finish before Silver; Silver DQ must pass before Gold; independent Silver transforms can run in parallel).
3. **Problem it solves:** Replaces fragile cron scripts or Lambda-calling-Lambda chains with visual state tracking, built-in retries, exponential backoff, `Parallel` branching, `Choice` gates, and `Catch` error routing.
4. **How this project uses it:** Coordinates all 6 pipeline stages synchronously (`lambda:invoke`, `glue:startJobRun.sync`, `sns:publish`).
5. **Implemented in:** `step_functions/pipeline_orchestation.json` and `iam_permission/yt-data-pipeline-sfn-access.json`.
6. **If it fails:** If the state machine itself fails (e.g., missing IAM permission to invoke Glue/Lambda), execution enters `FAILED` state; no downstream steps execute, requiring CloudWatch/EventBridge monitoring on Step Functions execution failure events.
7. **Insurance use case:** Orchestrating month-end regulatory reporting (IRDAI) pipelines: ingest claims → validate reconciliation totals → halt & page finance if totals mismatch → refresh executive Redshift/Athena marts.

#### 8. Amazon EventBridge
1. **What it is:** Serverless event bus and scheduler (formerly CloudWatch Events) supporting cron/rate schedules and AWS service event patterns.
2. **Why it is needed:** Automates pipeline runs on a recurring schedule (e.g., every 6 hours) without human clicks.
3. **Problem it solves:** Eliminates external cron servers or manual script execution.
4. **How this project uses it:** **Documented in README only** (`aws events put-rule --schedule-expression "rate(6 hours)"` targeting the Step Functions state machine) and shown in the PNG diagram; also mentioned in `json_to_parquet` docstring/comments. No EventBridge rule template exists in the repo.
5. **Implemented in:** Documented in `README.md` (lines 368–378) and `YouTube Trending Data Pipeline.png`.
6. **If it fails:** Scheduled pipeline runs simply won't trigger automatically; manual Step Functions execution still works.
7. **Insurance use case:** Triggering daily 2:00 AM batch claims reconciliation, or event-driven triggers whenever a hospital partner drops a new claim batch file into S3.

#### 9. Amazon Athena
1. **What it is:** Serverless, interactive SQL query engine (built on Trino/Presto) that queries data directly in Amazon S3 using the Glue Data Catalog—billed per TB scanned (\$5/TB).
2. **Why it is needed:** Lets analysts and automated DQ checks run standard SQL on Parquet files without loading data into a database server.
3. **Problem it solves:** Eliminates maintaining an always-on RDBMS/warehouse just for ad-hoc exploration and DQ validation on S3.
4. **How this project uses it:** Actively used by `data_quality/dq_lambda.py` (`wr.athena.read_sql_query`) to query Silver tables; documented in `README.md` (lines 411–418) for querying Gold `channel_analytics`.
5. **Implemented in:** `data_quality/dq_lambda.py` (lines 188–193), `iam_permission/yt-data-pipeline-lambda-access.json` (lines 40–48), `README.md`.
6. **If it fails:** `dq_lambda.py` cannot read Silver tables, marks `overall_passed = False`, publishes an SNS failure alert, and Step Functions routes to `NotifyDQFailure`—halting Gold.
7. **Insurance use case:** Ad-hoc SQL investigation by fraud analysts over historical raw/silver claims in S3 (e.g., querying suspicious billing codes across hospitals without loading multi-year archives into Redshift).

#### 10. Amazon SNS (Simple Notification Service)
1. **What it is:** Fully managed pub/sub messaging service sending alerts via email, SMS, HTTP webhooks, Slack, or SQS.
2. **Why it is needed:** Data engineers shouldn't watch the AWS Console all day; failures and completions must push notifications proactively.
3. **Problem it solves:** Decouples alerting logic from ETL code and enables fan-out notifications to ops teams.
4. **How this project uses it:** Used both inside Step Functions (`NotifySuccess`, `NotifyIngestionFailure`, `NotifyTransformFailure`, `NotifyDQFailure`, `NotifyGoldFailure`) and inside all 3 Lambdas (`sns_client.publish`).
5. **Implemented in:** `step_functions/pipeline_orchestation.json`, `youtube_api_integstion/lambda_function.py`, `json_to_parquet/lambda_function.py`, `data_quality/dq_lambda.py`.
6. **If it fails:** Pipeline ETL logic still runs, unless `sns_client.publish` raises an unhandled error inside a Lambda (e.g., `AuthorizationError` or non-existent TopicArn—note `dq_lambda.py` and `youtube_api_integstion` call `sns_client.publish` outside `try/except`, which would crash the Lambda!).
7. **Insurance use case:** Alerting underwriting ops / data engineering on Slack/PagerDuty if daily premium reconciliation drops below threshold or a TPA claim ingestion fails SLA.

#### 11. Amazon CloudWatch
1. **What it is:** AWS's centralized observability service for logs (`CloudWatch Logs`), metrics, and alarms.
2. **Why it is needed:** Serverless Lambda and Glue jobs run ephemerally—when workers terminate, logs must persist for debugging.
3. **Problem it solves:** Centralizes `logger.info` / `logger.error` / Spark driver & executor logs in searchable log groups (`/aws-lambda/...`, `/aws-glue/jobs/...`).
4. **How this project uses it:** All Python and PySpark scripts use `logging` / `glueContext.get_logger()`, which automatically stream to CloudWatch Logs when executed in AWS (provided IAM allows `logs:*`). No custom CloudWatch Alarm templates exist in the repo.
5. **Implemented in:** Implicitly via `logging` in all `.py` files; documented in `README.md` and `YouTube Trending Data Pipeline.png`.
6. **If it fails:** If Lambda/Glue IAM roles lack `logs:CreateLogGroup`/`PutLogEvents`, jobs still run (or silently lose logs), making debugging impossible.
7. **Insurance use case:** Monitoring SLA breach alarms (e.g., Glue job runtime > 45 min), Lambda error-rate alarms, and audit logging for compliance.

#### 12. AWS IAM (Identity and Access Management)
1. **What it is:** AWS security service controlling *who* (principals/roles) can perform *what actions* on *which resources* (least-privilege policies).
2. **Why it is needed:** AWS services cannot access S3, Glue, Lambda, Athena, or SNS by default; each service assumes an IAM Role with explicit permissions.
3. **Problem it solves:** Prevents unauthorized data access and limits blast radius if one component is compromised.
4. **How this project uses it:** Three customer-managed policy JSON files in `iam_permission/` for Glue, Lambda, and Step Functions. *(Note: These templates have critical missing permissions and region/account placeholders—detailed in Sections 4 and 14.)*
5. **Implemented in:** `iam_permission/yt-data-pipeline-glue-access.json`, `iam_permission/yt-data-pipeline-lambda-access.json`, `iam_permission/yt-data-pipeline-sfn-access.json`.
6. **If it fails:** Immediate `AccessDeniedException` at the first cross-service call (S3 `PutObject`, Glue `StartJobRun`, SNS `Publish`, etc.).
7. **Insurance use case:** Strict RBAC separation for HIPAA/IRDAI-sensitive PHI/PII data—ensuring BI analysts can only query anonymized Gold tables while only restricted ETL roles access raw Bronze claim tables encrypted with KMS.

---

## 4. File-by-File Source Code Deep Dive (Part 3)

### 4.1 Ingestion Lambda: `lambdas/youtube_api_integstion/lambda_function.py`

*(Note: Folder name has typo `integstion` instead of `ingestion`.)*

#### Purpose
Connects to the live **YouTube Data API v3**, loops over configured country codes, fetches the top 50 trending videos and video category definitions per region, injects `_pipeline_metadata`, and writes raw JSON files into the Bronze S3 bucket using Hive-style partitioning (`region=.../date=.../hour=.../`).

#### Imports & Dependencies (Lines 18–26)
- `json`, `os`, `logging`, `datetime`, `timezone`: Python stdlib for JSON serialization, env vars, structured logging, UTC timestamps.
- `urllib.request.urlopen`, `urllib.request.Request`, `urllib.error.HTTPError`, `urllib.error.URLError`, `urllib.parse.urlencode`: Built-in HTTP client! **Why `urllib` instead of `requests`?** Because `requests` is not bundled in AWS Lambda's default Python runtime; using stdlib `urllib` avoids needing external pip packages or Lambda layers for this function.
- `boto3`: AWS SDK (pre-installed in Lambda) to interact with S3 and SNS.

#### Configuration & Module-Level Init (Lines 29–42)
- `s3_client = boto3.client("s3")` and `sns_client = boto3.client("sns")`: Initialized **outside** `lambda_handler` so warm Lambda containers reuse TCP connections/clients (best practice!).
- `API_KEY = os.environ["YOUTUBE_API_KEY"]` and `BUCKET = os.environ["S3_BUCKET_BRONZE"]`: Uses bracket lookup `[]`, meaning Lambda crashes immediately at cold start with `KeyError` if these required env vars are missing.
- `REGIONS = os.environ.get("YOUTUBE_REGIONS", "US,GB,CA,DE,FR,IN,JP,KR,MX,RU").split(",")`: Defaults to 10 regions.
- `SNS_TOPIC = os.environ.get("SNS_ALERT_TOPIC_ARN", "")`, `API_BASE = "https://www.googleapis.com/youtube/v3"`, `MAX_RESULTS = 50`.

#### Functions & Arguments

1. **`fetch_trending_videos(region_code: str) -> dict` (Lines 45–61)**
   - **Logic:** Builds query string `part=snippet,statistics,contentDetails&chart=mostPopular&regionCode={region_code}&maxResults=50&key={API_KEY}`.
   - **Syntax note:** `urlencode({...})` safely URL-encodes parameters; `with urlopen(req, timeout=30) as resp:` opens a 30s-timeout HTTP GET and parses UTF-8 JSON via `json.loads(resp.read().decode("utf-8"))`.
2. **`fetch_video_categories(region_code: str) -> dict` (Lines 64–78)**
   - **Logic:** Calls `/videoCategories?part=snippet&regionCode={region_code}&key={API_KEY}`. Replaces static Kaggle `{REGION}_category_id.json` files.
3. **`write_to_s3(data: dict, bucket: str, key: str) -> dict` (Lines 81–94)**
   - **Logic:** Serializes `data` with `json.dumps(data, ensure_ascii=False, indent=2)` (`ensure_ascii=False` preserves non-ASCII characters like Hindi, Japanese, Korean, Russian video titles!).
   - Calls `s3_client.put_object(...)` with `ContentType="application/json"` and S3 Object User Metadata (`ingestion_timestamp`, `source`).
4. **`send_alert(subject: str, message: str)` (Lines 97–104)**
   - Publishes to SNS if `SNS_TOPIC` is non-empty, truncating `subject[:100]` because AWS SNS enforces a 100-character limit on email/notification subjects!
5. **`lambda_handler(event, context)` (Lines 107–202)**
   - Captures `now = datetime.now(timezone.utc)` once per run so all 10 regions share a consistent `date_partition` (`%Y-%m-%d`), `hour_partition` (`%H`), and `ingestion_id` (`%Y%m%d_%H%M%S`).
   - Loops over `REGIONS`:
     - Normalizes `region = region.strip().lower()`.
     - Fetches trending videos → injects `_pipeline_metadata` dict → writes to `youtube/raw_statistics/region={region}/date={date_partition}/hour={hour_partition}/{ingestion_id}.json`.
     - If trending fails (`HTTPError`, `URLError`, or `Exception`), appends to `results["failed"]` and `continue`s (skipping categories for that region!).
     - Fetches categories → injects `_pipeline_metadata` → writes to `youtube/raw_statistics_reference_data/region={region}/date={date_partition}/{region}_category_id.json`.
     - Note: Lines 177–180 only catch `(HTTPError, URLError)` for categories, not generic `Exception` (unlike trending block).
   - If `results["failed"]` is non-empty, sends SNS partial-failure alert and still returns `{"statusCode": 200, "ingestion_id": ..., "results": results}`.

#### Inputs, Outputs & Error Handling Critique
- **Input:** `event` (ignored—triggered on schedule or by Step Functions), env vars, YouTube API responses.
- **Output:** Up to 20 JSON files per invocation (10 trending + 10 category files) in Bronze S3.
- **Critical Architectural Observations:**
  1. **Silent Step Functions Success on Failure:** Because exceptions are caught per region and `lambda_handler` returns `statusCode: 200`, if **all 10 regions fail** (e.g., expired API key), Step Functions sees success (`200`) and proceeds to Glue anyway!
  2. **API Key in Env Var:** `YOUTUBE_API_KEY` is read from `os.environ` in plaintext; production systems should fetch it from AWS Secrets Manager or SSM Parameter Store.
  3. **S3 Key Overwrite Risk for Categories:** `ref_key` uses `date={date_partition}/{region}_category_id.json` without `hour`, so running multiple times per day overwrites that day's category file (which is fine since categories rarely change, actually making it idempotent per day).

#### Possible Interview Questions on This File
- *Why did the author use `urllib.request` instead of `requests`?* (Zero external dependencies in Lambda runtime.)
- *Why use `ensure_ascii=False` in `json.dumps`?* (Preserves multi-byte Unicode titles for JP, KR, RU, IN, DE, FR instead of `\uXXXX` escapes.)
- *Why initialize `boto3.client("s3")` outside `lambda_handler`?* (Lambda execution-environment reuse / connection pooling across warm invocations.)
- *What happens if `YOUTUBE_API_KEY` expires during a Step Functions run?* (The Lambda catches `HTTPError 403/400`, alerts SNS directly, and returns 200—so Step Functions won't trigger `Catch` unless modified to raise on total failure.)

---

### 4.2 Reference Data Transformation Lambda: `lambdas/json_to_parquet/lambda_function.py`

#### Purpose
Reads nested YouTube category JSON files from Bronze S3, flattens the `items` array into a tabular Pandas DataFrame, removes duplicate category IDs, extracts the `region` from the S3 key, and writes Snappy-compressed Parquet to Silver S3 while updating the AWS Glue Data Catalog (`yt_pipeline_silver_dev.clean_reference_data`).

#### Imports & Dependencies (Lines 21–29)
- `json`, `os`, `logging`, `datetime`, `timezone`, `urllib.parse.unquote_plus`: `unquote_plus` decodes URL-encoded S3 object keys from S3 Event Notifications (e.g., spaces encoded as `+` or `%20`).
- `boto3`, `awswrangler as wr`, `pandas as pd`: Requires the `AWSSDKPandas` Lambda Layer!

#### Functions & Business Logic

1. **`read_json_from_s3(bucket: str, key: str) -> dict` (Lines 46–55)**
   - Uses `s3_client.get_object` + `json.loads`.
   - **Why not `wr.s3.read_json()`?** Look at the comment on lines 49–51 & 110–113: YouTube category JSON has mixed top-level types (`"kind": "string"`, `"etag": "string"`, `"items": [list of dicts]`). Passing that directly to `pandas.read_json` / `wr.s3.read_json` fails with `"Mixing dicts with non-Series may lead to ambiguous ordering"`. Reading via `boto3` + `json.loads` lets Python pull out `raw_data["items"]` cleanly!
2. **`validate_category_data(df: pd.DataFrame) -> pd.DataFrame` (Lines 58–81)**
   - Raises `ValueError` if `df.empty`.
   - Logs warning if `{"id", "snippet.title"}` are missing (does not raise—just logs!).
   - Deduplicates using `df.drop_duplicates(subset=["id"], keep="last")`.
3. **`lambda_handler(event, context)` (Lines 89–173)**
   - **Event Parsing (Lines 93–96):**
     ```python
     records = event.get("Records", [])
     if not records:
         records = [event] if "s3" in event else []
     ```
     **CRITICAL BUG DETECTED:** `step_functions/pipeline_orchestation.json` passes `{"triggered_by": "step_functions"}`. Neither `"Records"` nor `"s3"` exists! Thus `records` is `[]`, and this Lambda does **0 work** when invoked by Step Functions! It only works when triggered by an S3 PutObject Event Notification.
   - **Flattening Nested JSON (Lines 118–122):**
     ```python
     if "items" in raw_data and isinstance(raw_data["items"], list):
         df = pd.json_normalize(raw_data["items"])
     else:
         df = pd.json_normalize(raw_data)
     ```
     *Simple Example of `pd.json_normalize`*:
     Input item: `{"id": "10", "snippet": {"title": "Music", "assignable": true}}`  
     Output DataFrame columns: `id`, `snippet.title`, `snippet.assignable`.
   - **Region Extraction (Lines 134–139):** Splits S3 `key` by `/` looking for `part.startswith("region=")` and extracts value after `=`. Defaults to `"unknown"`.
   - **Metadata & Parquet Write (Lines 130–153):**
     Adds `_ingestion_timestamp` and `_source_file`, then writes via AWS Data Wrangler:
     ```python
     wr_response = wr.s3.to_parquet(
         df=df,
         path=SILVER_PATH,
         dataset=True,
         database=GLUE_DB,
         table=GLUE_TABLE,
         partition_cols=["region"],
         mode="overwrite_partitions",
         schema_evolution=True,
     )
     ```
     **Why `mode="overwrite_partitions"` is awesome:** When re-running for `region=us`, it deletes and replaces *only* the `region=us/` partition in Silver without touching `region=in/` or creating duplicate files. (Requires `s3:DeleteObject` in IAM—which is missing from `yt-data-pipeline-lambda-access.json`!)

---

### 4.3 Bronze → Silver Glue PySpark Job: `glue_jobs/bronze_to_silver_statistics.py`

#### Purpose
Reads raw YouTube trending statistics (either Kaggle CSV or YouTube API JSON) from the Bronze Glue Data Catalog, normalizes both into a single unified schema, cleanses nulls and dates, calculates `like_ratio` and `engagement_rate`, deduplicates using a Spark Window function, runs basic inline DQ warnings, and writes partitioned Snappy Parquet to Silver S3 + Glue Data Catalog.

#### Setup & Parameters (Lines 27–69)
- Uses `awsglue.utils.getResolvedOptions(sys.argv, ["JOB_NAME", "bronze_database", "bronze_table", "silver_bucket", "silver_database", "silver_table"])`.
- Creates `SparkContext()` → `GlueContext(sc)` → `spark = glueContext.spark_session` → `Job(glueContext)` → `job.init(...)`.
- Note: Docstring lists `--silver_path`, but code hardcodes `SILVER_PATH = f"s3://{SILVER_BUCKET}/youtube/statistics/"`.

#### Step-by-Step Transformations

1. **Step 1: Read from Bronze Catalog with Predicate Pushdown (Lines 71–90)**
   ```python
   predicate = "region in ('ca','gb','us', 'in')"
   datasource = glueContext.create_dynamic_frame.from_catalog(
       database=BRONZE_DB,
       table_name=BRONZE_TABLE,
       transformation_ctx="datasource",
       push_down_predicate=predicate,
   )
   df = datasource.toDF()
   ```
   - **What is `push_down_predicate`?** Instead of scanning S3 files across all 10 region folders and filtering afterward, Glue prunes S3 partitions *before reading* at the Catalog partition level!
   - **Bug / Limitation:** It hardcodes `('ca','gb','us', 'in')`, silently ignoring `de`, `fr`, `jp`, `kr`, `mx`, `ru` even though Ingestion & `aws_copy.sh` load all 10 regions!
   - Converts Glue `DynamicFrame` to Spark `DataFrame` (`.toDF()`) because Spark DataFrames support richer SQL expressions, Window functions, and Catalyst optimization.
   - Early exit guard (`if initial_count == 0:`): skips transformation and calls `job.commit()` cleanly.

2. **Step 2: Dual-Format Schema Enforcement (Lines 91–152)**
   Checks `if "snippet.title" in columns or "snippet__title" in columns:` to distinguish **YouTube API JSON** (nested fields flattened with `.` or `__` by a Glue Crawler/classifier) vs **Kaggle CSV** (flat columns):
   - **API branch (Lines 100–129):** Maps `id` → `video_id`, `snippet.title` → `title`, `statistics.viewCount` → `views` (cast to `LongType`), etc., fills `dislikes` as `0` (YouTube removed public dislikes in 2021, though note line 117 checks `statistics.dislikeCount` first), sets `comments_disabled`, `ratings_disabled`, `video_error_or_removed` to `False`, and sets `trending_date` to `datetime.utcnow().strftime("%y.%d.%m")`.
   - *Code note:* Backticks around `` `snippet.title` `` tell Spark SQL that the dot is part of the column name rather than a nested struct path!
   - **CSV branch (Lines 133–151):** Selects the 16 CSV columns + partition column `region`, explicitly casting numeric fields to `LongType()` and flags to `BooleanType()`.

3. **Step 3: Data Cleansing & Feature Engineering (Lines 154–196)**
   - Drops corrupt rows: `df = df.filter(F.col("video_id").isNotNull())`.
   - Standardizes partition value: `F.lower(F.trim(F.col("region")))`.
   - **Date Parsing (`trending_date_parsed`, Lines 164–172):**
     Kaggle dates look like `"17.14.11"` (`YY.DD.MM` — notice Day comes *before* Month!). Uses regex `r"^\d{2}\.\d{2}\.\d{2}$"` with `F.when(...).otherwise(...)` and `F.to_date(F.col("trending_date"), "yy.dd.MM")`.
   - **Null Filling (Lines 175–177):** Loops over `["views", "likes", "dislikes", "comment_count"]` replacing nulls with `0` via `F.coalesce(F.col(col_name), F.lit(0))`.
   - **Derived Metrics (Lines 180–191):** Division-by-zero safe!
     - `like_ratio`: `(likes / views) * 100`, rounded to 4 decimals when `views > 0`, else `0.0`.
     - `engagement_rate`: `((likes + dislikes + comment_count) / views) * 100`, rounded to 4 decimals when `views > 0`, else `0.0`.
   - **Audit Metadata (Lines 194–195):** `_processed_at = F.current_timestamp()`, `_job_name = F.lit(args["JOB_NAME"])`.

4. **Step 4: Deduplication via Window Function (Lines 198–212)**
   ```python
   window = Window.partitionBy("video_id", "region", "trending_date_parsed") \
       .orderBy(F.col("_processed_at").desc())
   df = df.withColumn("_row_num", F.row_number().over(window)) \
       .filter(F.col("_row_num") == 1) \
       .drop("_row_num")
   ```
   *Subtle Nuance:* Because `_processed_at` was created in line 194 with `F.current_timestamp()` inside the same batch, all rows in one job run share virtually the same `_processed_at`—still, `row_number()` guarantees at most 1 row per `(video_id, region, trending_date_parsed)` per batch!

5. **Step 5 & 6: Inline DQ Logging & Glue Sink Write (Lines 215–251)**
   - Counts nulls on `["video_id", "title", "channel_title", "views"]` and negative `views` (logs `WARN`, does not fail job).
   - Converts back `DynamicFrame.fromDF(df, glueContext, "silver_statistics")`.
   - Writes via `glueContext.getSink(...)` with `enableUpdateCatalog=True`, `updateBehavior="UPDATE_IN_DATABASE"`, `partitionKeys=["region"]`, `setFormat("glueparquet", compression="snappy")`.
   - Calls `job.commit()` at line 251 (commits Glue Job Bookmarks if enabled).

---

### 4.4 Data Quality Gate Lambda: `data_quality/dq_lambda.py`

#### Purpose
Acts as an automated **circuit breaker** between Silver and Gold. Triggered by Step Functions after Silver completes, it queries Silver Glue tables via Amazon Athena, validates 5 quality dimensions, publishes an SNS alert if anything fails, and returns `{"quality_passed": True/False, ...}` to Step Functions.

#### Thresholds & Configuration (Lines 31–44)
- `MIN_ROW_COUNT = int(os.environ.get("DQ_MIN_ROW_COUNT", "10"))`
- `MAX_NULL_PCT = float(os.environ.get("DQ_MAX_NULL_PERCENT", "5.0"))`
- `MAX_VIEWS = 50_000_000_000` (50 billion)
- `FRESHNESS_HOURS = 48`
- `CRITICAL_COLUMNS`:
  - `"clean_statistics"`: `["video_id", "title", "channel_title", "views", "region"]`
  - `"clean_reference_data"`: `["id", "region"]`

#### The 5 Data Quality Checks
1. **`check_row_count(df, table_name)` (Lines 47–58):** Passes if `len(df) >= MIN_ROW_COUNT`.
2. **`check_null_percentage(df, table_name)` (Lines 61–89):** Checks each critical column; fails if missing or if `(df[col].isna().sum() / len(df)) * 100 > MAX_NULL_PCT`.
3. **`check_schema(df, table_name)` (Lines 92–104):** Uses set difference `expected - actual` to verify all critical columns exist.
4. **`check_value_ranges(df, table_name)` (Lines 107–128):** Only runs on `clean_statistics`; verifies `views >= 0` and `views <= 50,000,000,000`.
5. **`check_freshness(df, table_name)` (Lines 131–163):** Checks `_processed_at` or `_ingestion_timestamp`. Skips (returns `passed: True`) if neither timestamp column exists. Otherwise checks `latest >= utcnow - 48h`.

#### Execution & Error Handling (`lambda_handler`, Lines 166–238)
- Reads `database = event.get("database", "yt_pipeline_silver_dev")` and `tables = event.get("tables", ["clean_statistics"])` (Step Functions passes both `"clean_statistics"` and `"clean_reference_data"`).
- Executes Athena query:
  ```python
  query = f'SELECT * FROM "{table_name}" LIMIT 10000'
  df = wr.athena.read_sql_query(sql=query, database=database, ctas_approach=False)
  ```
- **Why `ctas_approach=False`?** `ctas_approach=True` (default in some older patterns) creates a temporary CTAS Parquet table in S3 before reading—which is slower for a small `LIMIT 10000` sample and requires Glue Create/Drop table permissions on the database. `ctas_approach=False` reads standard Athena CSV results directly.
- **Important Subtlety:** Look at lines 225–237: If any check fails, `dq_lambda.py` publishes an SNS alert *and* returns `quality_passed: False` with HTTP-like success (no exception raised). Then Step Functions `EvaluateDataQuality` routes to `NotifyDQFailure`, which publishes a *second* SNS alert!

---

### 4.5 Silver → Gold Glue PySpark Job: `glue_jobs/silver_to_gold_analytics.py`

#### Purpose
Reads cleansed `clean_statistics` and optional `clean_reference_data` from Silver Glue Catalog, enriches videos with human-readable `category_name` via a **Broadcast Left Join**, and creates 3 business-ready Parquet tables in the Gold bucket and Gold Glue Catalog.

#### Reference Lookup & Broadcast Join (Lines 65–114)
```python
if "id" in ref_df.columns and "snippet.title" in ref_df.columns:
    category_lookup = ref_df.select(
        F.col("id").cast("long").alias("category_id"),
        F.col("`snippet.title`").alias("category_name"),
    ).dropDuplicates(["category_id"])
elif "id" in ref_df.columns and "snippet_title" in ref_df.columns: ...
...
stats_df = stats_df.join(F.broadcast(category_lookup), on="category_id", how="left")
```
- **Why `F.broadcast(category_lookup)`?** `category_lookup` only has ~30–40 rows (YouTube categories). Broadcasting sends a small copy of `category_lookup` to every Spark executor, eliminating expensive network **shuffle** of the large `stats_df` table!
- **Resilience:** Wrapped in `try/except`; if `clean_reference_data` fails to load, lines 111–114 guarantee `category_name` defaults to `"Unknown"` so the Gold job doesn't crash.

#### The 3 Gold Output Tables

1. **`trending_analytics` (Lines 119–150)** → `s3://{GOLD_BUCKET}/youtube/trending_analytics/` (partitioned by `region`)
   - Grain: One row per `(region, trending_date_parsed)`.
   - Metrics: `total_videos` (`count`), `total_views`, `total_likes`, `total_dislikes`, `total_comments`, `avg_views_per_video`, `avg_like_ratio`, `avg_engagement_rate`, `max_views`, `unique_channels` (`countDistinct`), `unique_categories` (`countDistinct`), `_aggregated_at`.

2. **`channel_analytics` (Lines 155–189)** → `s3://{GOLD_BUCKET}/youtube/channel_analytics/` (partitioned by `region`)
   - Grain: One row per `(channel_title, region)`.
   - Metrics: `total_videos` (`countDistinct("video_id")`), `total_views`, `total_likes`, `total_comments`, `avg_views_per_video`, `avg_engagement_rate`, `peak_views`, `times_trending`, `first_trending`, `last_trending`, `categories` (`F.collect_set("category_name")`), `rank_in_region` (`F.row_number().over(Window.partitionBy("region").orderBy(F.col("total_views").desc()))`), `_aggregated_at`.

3. **`category_analytics` (Lines 194–226)** → `s3://{GOLD_BUCKET}/youtube/category_analytics/` (partitioned by `region`)
   - Grain: One row per `(category_name, category_id, region, trending_date_parsed)`.
   - Metrics: `video_count`, `total_views`, `total_likes`, `total_comments`, `avg_engagement_rate`, `unique_channels`.
   - **Window Percentage Calculation (Lines 206–210):**
     ```python
     window_total = Window.partitionBy("region", "trending_date_parsed")
     category = category.withColumn(
         "view_share_pct",
         F.round(F.col("total_views") / F.sum("total_views").over(window_total) * 100, 2)
     )
     ```
     Notice how `F.sum("total_views").over(window_total)` computes the regional daily total views without collapsing rows, allowing instant share-of-voice percentage calculation!
   - *(Note discrepancy: `README.md` calls the column `category`, whereas actual code writes `category_name` + `category_id`.)*

---

### 4.6 Step Functions State Machine: `step_functions/pipeline_orchestation.json`

*(Note typo in filename: `pipeline_orchestation.json`.)*

#### Key ASL (Amazon States Language) Mechanics
- **`StartAt: "IngestFromYouTubeAPI"`:** Calls `arn:aws:states:::lambda:invoke` synchronously (default for `lambda:invoke`). Uses `"execution_id.$": "$$.Execution.Id"` (context object `$$` passes Step Functions execution ARN). Stores output at `"ResultPath": "$.ingestion_result"` so original input isn't overwritten.
- **Retries & Catches:**
  - Ingestion retries 3 times on `Lambda.ServiceException` / `Lambda.TooManyRequestsException` (`30s`, `BackoffRate: 2` → 30s, 60s, 120s). On `States.ALL`, catches to `NotifyIngestionFailure`.
  - Parallel state (`ProcessInParallel`) runs `TransformReferenceData` and `RunBronzeToSilverGlueJob` concurrently. Glue uses **`arn:aws:states:::glue:startJobRun.sync`** — the `.sync` integration pattern tells Step Functions to **wait until the Glue job finishes** before moving on (instead of fire-and-forget!).
  - `EvaluateDataQuality` (`Type: "Choice"`) checks `"Variable": "$.dq_result.Payload.quality_passed"`, `"BooleanEquals": true`. Notice `.Payload` because `arn:aws:states:::lambda:invoke` wraps the Lambda return dict inside `Payload`!
  - SNS States use `States.Format(...)` and `States.JsonToString($.error)` intrinsic functions.

---

### 4.7 IAM Policies & Scripts (`iam_permission/*`, `scripts/*`)

1. **[iam_permission/yt-data-pipeline-glue-access.json](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/iam_permission/yt-data-pipeline-glue-access.json):** Grants `s3:GetObject`, `PutObject`, `ListBucket`, `DeleteObject` on 4 `us-east-1` buckets (`yt-data-pipeline-*-us-east-1-dev`). *Missing:* Glue Catalog & CloudWatch Logs permissions (`AWSGlueServiceRole` is needed in practice).
2. **[iam_permission/yt-data-pipeline-lambda-access.json](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/iam_permission/yt-data-pipeline-lambda-access.json):** Grants S3 (`Get/Put/List` on Bronze & Silver—missing `DeleteObject` for `overwrite_partitions` and missing Athena output bucket), Glue Catalog actions, `sns:Publish`, and `athena:StartQueryExecution`/`GetQueryExecution`/`GetQueryResults`. *Missing:* CloudWatch Logs (`logs:CreateLogGroup`, `CreateLogStream`, `PutLogEvents`).
3. **[iam_permission/yt-data-pipeline-sfn-access.json](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/iam_permission/yt-data-pipeline-sfn-access.json):** Grants `lambda:InvokeFunction`, Glue `StartJobRun`/`GetJobRun`/`GetJobRuns`/`BatchStopJobRun`, and `sns:Publish` (configured for `us-east-1` and `YOUR_ACCOUNT_ID`).
4. **[scripts/aws_copy.sh](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/scripts/aws_copy.sh):** 20 `aws s3 cp` commands copying `{REGION}videos.csv` and `{REGION}_category_id.json` into Hive-style `region=xx/` folders. Contains typo `yt-data-pipeline-brozne-ap-south-1-dev`.
5. **[scripts/information.md](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/scripts/information.md):** Records the author's actual `ap-south-1` bucket names (also with `brozne`), SNS ARN (`account 206986907456`), Glue DB names, and CLI job arguments.

---

## 5. AWS Services in Depth: Implemented vs. Related (Parts 2 & 7)

> [!NOTE]
> **Clear Separation:** Services marked **[Implemented]** exist in code/config in this repository. Services marked **[Documented Only]** appear in `README.md` or `YouTube Trending Data Pipeline.png` without IaC/code. Services marked **[Related / Enterprise]** (`Amazon Redshift`, `Amazon EMR`) are **not** in this repository and are covered for interview readiness and insurance architecture design.

| Service | Status in Repo | Architecture / How It Works | Pricing Model | Key Limitations | Alternatives |
|---|---|---|---|---|---|
| **Amazon S3** | **Implemented** | Distributed object store (buckets + keys, 11-9s durability, strong read-after-write consistency). | Per GB stored (~$0.023/GB Std) + API requests + data transfer out. | Not a low-latency transactional DB; no in-place row updates (must rewrite files/partitions). | Google Cloud Storage, Azure Blob/ADLS Gen2, HDFS. |
| **AWS Lambda** | **Implemented** | MicroVM (Firecracker) serverless containers executing handlers on events. | Per invocation + GB-seconds of memory × duration (1M free requests/mo). | **15-min timeout**, 10 GB max RAM, 512 MB–10 GB `/tmp`, cold starts, 250 MB unzipped package limit. | AWS Fargate, ECS, AWS Glue Python Shell, Cloud Functions. |
| **AWS Glue (ETL)** | **Implemented** | Managed serverless Spark cluster running on DPUs (`G.1X` = 4 vCPU / 16 GB RAM; `G.2X` = 8 vCPU / 32 GB RAM). | Per DPU-hour (~$0.44/DPU-hr, 1-min billing minimum in Glue 4.0). | Cold startup delay (~30–60s); less granular OS/JVM tuning than EMR; overkill for tiny files. | Amazon EMR, AWS Glue Python Shell, Databricks, Lambda (for small data). |
| **AWS Glue Data Catalog** | **Implemented** | Central Hive-compatible metadata store (databases, tables, columns, S3 URIs, partition pointers). | First 1M objects & 1M requests/mo free, then $1/100k objects/mo. | Soft limits on partitions/tables; Glue Crawler (documented only) can infer wrong types on messy JSON. | Apache Hive Metastore, Databricks Unity Catalog, Apache Iceberg REST Catalog. |
| **Amazon Athena** | **Implemented** (in `dq_lambda.py`) | Serverless distributed Trino/Presto SQL engine scanning S3 files via Glue Catalog. | **$5 per TB of data scanned** (Parquet + partitioning cuts scan size by 90%+). | Not for sub-second OLTP queries or high-concurrency BI dashboards; query timeout (30 min default). | Amazon Redshift Serverless, Snowflake, BigQuery, Trino on EMR. |
| **AWS Step Functions** | **Implemented** | Managed state machine orchestrating AWS SDK integrations via ASL JSON. | Standard: $0.025 per 1,000 state transitions. Express: duration + request based. | 25,000 state history limit per Standard execution; payload size limit of **256 KB** between states! | Amazon MWAA (Managed Airflow), AWS Glue Workflows, Prefect/Dagster. |
| **Amazon SNS** | **Implemented** | Pub/sub topic routing messages to Email, SMS, Lambda, SQS, HTTP endpoints. | First 1M publishes free (HTTP/Lambda); small per-notification fee for SMS/Email. | Basic filtering; 256 KB max message size; no built-in rich alert UI/incident management. | Amazon SES (rich emails), EventBridge + Slack webhooks, PagerDuty. |
| **AWS IAM** | **Implemented** (templates) | Evaluates identity-based, resource-based, and SCP JSON policies (explicit Deny overrides Allow). | Free. | Policy complexity; easy to over-grant `*` or forget service-specific actions (e.g., `logs:*`). | AWS IAM Identity Center (SSO), GCP IAM, Azure RBAC. |
| **Amazon EventBridge** | **Documented Only** | Serverless event bus matching JSON event rules or cron/rate schedules to targets. | Scheduled rules / AWS service events free (custom events $1/million). | Minimum schedule granularity is **1 minute** (not sub-second); eventual delivery order not guaranteed. | EventBridge Scheduler, CloudWatch Events (legacy), Airflow DAG schedules. |
| **Amazon CloudWatch** | **Implicit Logs Only** | Collects logs (Log Groups/Streams), time-series metrics, and triggers Alarms. | Per GB ingested (~$0.50/GB) + storage + custom metrics/alarms. | Log Insights queries can get costly at high volume; basic dashboarding vs Grafana/Datadog. | Datadog, Grafana + Prometheus, ELK / OpenSearch. |
| **Amazon Redshift** | **Related (Not in Repo)** | Petabyte-scale MPP (Massively Parallel Processing) columnar Cloud Data Warehouse (Provisioned RA3 or Serverless). | Provisioned node-hour or Serverless RPU-hours ($/RPU-hr). | Costs more than S3+Athena when idle (unless Serverless pauses); requires loading (`COPY`) or Spectrum for S3. | Snowflake, Google BigQuery, Azure Synapse, Athena (for lighter lake querying). |
| **Amazon EMR** | **Related (Not in Repo)** | Managed Hadoop/Spark/Presto/Flink cluster running on EC2, EKS, or EMR Serverless. | Underlying EC2/EBS cost + small EMR surcharge (or EMR Serverless vCPU/RAM-hr). | Higher operational overhead than Glue (cluster sizing, Spot interruptions, AMI/bootstrap tuning). | AWS Glue (serverless ETL), Databricks on AWS. |

#### Why Redshift vs. Athena vs. EMR? (Interview Gold)
- **Use Athena** when data sits in S3 Parquet and queries are ad-hoc, periodic, or low-concurrency (like `dq_lambda.py` or analyst exploration)—you pay only per TB scanned.
- **Use Redshift** when a company (like an insurer) has **high-concurrency BI dashboards** (hundreds of business users slicing claims/premium KPIs simultaneously), complex multi-table star-schema joins, materialized views, and strict SLA response times.
- **Use Glue** for standard serverless PySpark batch ETL without managing infrastructure.
- **Use EMR** when you need custom Spark configurations, massive scale (>TB/day) with Spot instances for cost optimization, Scala/Java Spark apps, or specialized frameworks like Apache Flink/Hudi/Spark Streaming.

---

## 6. Data Engineering Fundamentals (Part 4)

Every concept below is explained from first principles and tied directly to concrete lines in this repository.

1. **Data Engineering vs. Data Analytics vs. Data Science**
   - **Data Engineering:** Builds and maintains reliable infrastructure/pipelines that ingest, clean, store, and govern data (e.g., `youtube_api_integstion`, `bronze_to_silver_statistics.py`, `dq_lambda.py`, Step Functions).
   - **Data Analytics:** Queries curated Gold tables (`trending_analytics`, `channel_analytics`) using SQL (Athena) and builds BI dashboards (QuickSight) to answer *"What happened and why?"*
   - **Data Science:** Trains predictive/ML models on clean data (e.g., predicting viral video view trajectories or insurance claim fraud probability).
   - *Takeaway:* Without Data Engineering, Data Analysts and Scientists spend 80% of their time wrestling broken CSVs and dirty JSONs.

2. **ETL vs. ELT**
   - **ETL (Extract → Transform → Load):** Data is transformed *before* loading into the final analytics store. In this repo, raw S3 Bronze data is extracted, transformed by Glue/PySpark (`bronze_to_silver_statistics.py`, `silver_to_gold_analytics.py`), and loaded as curated Parquet into Gold for Athena.
   - **ELT (Extract → Load → Transform):** Raw data is loaded directly into the warehouse/lakehouse (e.g., S3/Snowflake/Redshift) and transformed inside the target engine using SQL/dbt.
   - *Nuance:* Cloud data lakes often blend both—loading raw data to Bronze S3 immediately (**EL**) and then transforming it across Bronze → Silver → Gold (**T**).

3. **Batch Processing vs. Stream Processing**
   - **Batch Processing:** Processes bounded datasets at scheduled intervals (e.g., `rate(6 hours)` via EventBridge/Step Functions in this repo). Lower cost and simpler error recovery, higher latency (minutes–hours).
   - **Stream Processing:** Processes unbounded events continuously in milliseconds/seconds (e.g., Amazon Kinesis Data Streams + Apache Flink / Spark Structured Streaming).
   - *Project Link:* This pipeline is strictly **batch** (`MAX_RESULTS = 50` fetched periodically, Glue batch jobs).

4. **Data Lake vs. Data Warehouse vs. Data Lakehouse**
   - **Data Lake (S3):** Stores raw structured, semi-structured, and unstructured files cheaply (`schema-on-read`). Risk of becoming a "data swamp" without governance.
   - **Data Warehouse (Redshift/Snowflake):** Stores structured, strongly-typed relational tables (`schema-on-write`) optimized for fast SQL BI, ACID transactions, and concurrency—higher storage/compute cost.
   - **Data Lakehouse (S3 + Iceberg/Delta/Hudi + Glue Catalog):** Combines low-cost S3 object storage with warehouse features (ACID transactions, time travel, schema enforcement, UPSERTs).
   - *Project Link:* This project builds a **structured Data Lake (Medallion on S3 + Parquet + Glue Catalog + Athena)**—not a full Lakehouse yet because it uses plain Parquet without ACID table formats like Apache Iceberg or Delta Lake.

5. **Medallion Architecture**
   - A multi-hop data design pattern (**Bronze → Silver → Gold**) that progressively improves data structure, cleanliness, and business value. Allows re-playing transformations from immutable Bronze data if business logic changes.

6. **Bronze, Silver, and Gold Layers**
   - **Bronze (Raw):** Immutable landing zone storing raw API JSON and Kaggle CSV as-is (`s3://.../raw_statistics/`, `raw_statistics_reference_data/`).
   - **Silver (Cleansed/Conformed):** Standardized schema, typed columns (`LongType`, `Date`), deduplicated, null-handled Parquet (`clean_statistics`, `clean_reference_data`).
   - **Gold (Business/Curated):** Denormalized, pre-aggregated KPI tables (`trending_analytics`, `channel_analytics`, `category_analytics`) tailored for BI dashboards.

7. **Structured, Semi-Structured, and Unstructured Data**
   - **Structured:** Tabular rows & fixed columns (`data/USvideos.csv`, Silver/Gold Parquet tables).
   - **Semi-Structured:** Self-describing nested key-value/hierarchical data (`data/US_category_id.json`, YouTube API JSON responses with `snippet.title`, `statistics.viewCount`).
   - **Unstructured:** Video files, thumbnail `.jpg` images, free-text claim PDFs (only thumbnail URLs and text descriptions appear here).

8. **Schema Enforcement and Schema Evolution**
   - **Schema Enforcement:** Rejecting or explicitly casting columns to expected types at read/write time (`bronze_to_silver_statistics.py` lines 133–151 casting `views` to `LongType`, `comments_disabled` to `BooleanType`; `dq_lambda.py` `check_schema()`).
   - **Schema Evolution:** Safely accommodating new/changed columns over time without breaking downstream readers (`lambdas/json_to_parquet/lambda_function.py` line 152 sets `schema_evolution=True` in `wr.s3.to_parquet`).

9. **Data Ingestion**
   - Moving data from external sources into Bronze storage. Done two ways here: **Automated API Pull** (`youtube_api_integstion/lambda_function.py`) and **Bulk Historical Upload** (`scripts/aws_copy.sh`).

10. **Data Transformation**
    - Converting raw formats into analytics-ready records: flattening JSON (`pd.json_normalize`, Spark backtick selection), parsing dates (`F.to_date(..., "yy.dd.MM")`), creating derived metrics (`like_ratio`, `engagement_rate`), and aggregating (`groupBy().agg()`).

11. **Data Validation**
    - Checking structural/contract correctness early (`validate_category_data()` checking empty DataFrame and required columns in `json_to_parquet/lambda_function.py`, plus `check_schema` and `check_value_ranges` in `dq_lambda.py`).

12. **Data Quality**
    - Measuring fitness for use across 6 standard dimensions: **Completeness** (`check_null_percentage`), **Volume** (`check_row_count`), **Validity** (`check_value_ranges`), **Timeliness/Freshness** (`check_freshness`), **Consistency/Schema** (`check_schema`), and **Uniqueness** (deduplication).

13. **Data Deduplication**
    - Removing duplicate records caused by overlapping ingestion runs or videos trending across multiple API polls:
      - Pandas (`json_to_parquet`): `df.drop_duplicates(subset=["id"], keep="last")`.
      - PySpark (`bronze_to_silver_statistics`): `Window.partitionBy("video_id", "region", "trending_date_parsed").orderBy(F.col("_processed_at").desc())` + `row_number() == 1`.

14. **Null Handling**
    - Strategy depends on column semantics:
      - Drop corrupt rows missing primary identifier: `df.filter(F.col("video_id").isNotNull())`.
      - Replace missing numeric counts with `0`: `F.coalesce(F.col(col_name), F.lit(0))`.
      - Replace missing dimension labels with `"Unknown"`: `stats_df.fillna("Unknown", subset=["category_name"])`.

15. **Partitioning**
    - Physically organizing S3 files into subdirectories matching filter columns (Hive partitioning: `region=us/date=2026-04-01/hour=12/`).
    - **Why it matters:** Enables **partition pruning**—`bronze_to_silver_statistics.py` uses `push_down_predicate`, and Athena queries with `WHERE region = 'us'` only scan the `region=us/` folder instead of all 10 regions (faster + 90% cheaper!).
    - *Anti-pattern warning:* Over-partitioning by high-cardinality columns like `video_id` creates millions of tiny files ("small files problem").

16. **File Formats: CSV, JSON, Avro, and Parquet**
    - **CSV:** Row-based plain text. Human-readable, no native types/nesting, large size, slow to scan specific columns. (Used in Kaggle Bronze.)
    - **JSON:** Row-based hierarchical text. Great for APIs/semi-structured data, verbose keys repeated per record. (Used in YouTube API Bronze.)
    - **Avro:** Row-based binary format with compact schema evolution—ideal for write-heavy streaming (Kafka) and row ingestion.
    - **Parquet:** **Columnar** binary format storing values of each column contiguously with min/max statistics per row group. Enables **column pruning** (Athena reading 3 of 19 columns reads ~15% of bytes) and **predicate pushdown** (skipping row groups using min/max metadata). Used in Silver and Gold!

17. **Compression: Snappy and Gzip**
    - **Gzip:** Higher compression ratio (smaller storage), **not splittable** in text/CSV unless inside container blocks, slower CPU decompression. Best for cold archival logs.
    - **Snappy:** Moderate compression, **ultra-fast CPU decompression**, and **splittable** inside Parquet row groups so Spark/Athena parallelize reads across workers. Used in Silver & Gold (`compression="snappy"`).

18. **Data Catalog**
    - Central directory mapping logical table names (`yt_pipeline_silver_dev.clean_statistics`) to physical S3 locations, schemas, SerDes, and partitions so engines query by table name instead of hardcoded S3 paths.

19. **Metadata Management**
    - Two levels:
      - *Technical Metadata:* Glue Catalog schemas, file formats, partition keys.
      - *Operational/Audit Metadata:* Injected directly into rows/objects in this repo—`_pipeline_metadata` (`ingestion_id`, `ingestion_timestamp`), `_processed_at`, `_job_name`, `_source_file`, `_aggregated_at`—enabling data lineage and freshness checks.

20. **Idempotency**
    - Running a pipeline twice with the same input produces the exact same end state without duplicating records.
    - *In this repo:* `json_to_parquet` achieves partition-level idempotency via `mode="overwrite_partitions"`. However, `bronze_to_silver_statistics.py` and `silver_to_gold_analytics.py` use Glue's default append `sink.writeFrame()` without overwriting Silver/Gold partitions—an important gap to discuss in interviews!

21. **Fault Tolerance**
    - Ability to recover gracefully from transient or partial failures:
      - Step Functions `Retry` blocks with exponential backoff (`IntervalSeconds`, `BackoffRate`, `MaxAttempts`).
      - Step Functions `Catch` states routing failures to SNS notifications instead of silent failure.
      - Per-region `try/except` in `youtube_api_integstion` so 1 failed region doesn't crash the other 9.
      - Safe `try/except` fallback to `"Unknown"` in `silver_to_gold_analytics.py` if reference lookup fails.

22. **Scalability**
    - **Horizontal Scaling (Scale Out):** Adding more Spark/Glue workers (`--number-of-workers 2` → `10`) or concurrent Lambda invocations as data grows.
    - **Serverless Elasticity:** S3, Lambda, Athena, and Glue auto-provision resources on demand and scale to zero when idle.

23. **Data Pipeline Orchestration**
    - Automating execution order, parallelism (`ProcessInParallel`), conditional branching (`EvaluateDataQuality`), retries, and alerting across heterogeneous compute services using **AWS Step Functions** (rather than brittle cron jobs).

---

## 7. Python, Pandas, Boto3 & PySpark Mastery (Part 5)

### 7.1 Python & Boto3 Essentials (Tied to Repo)

1. **Functions, Type Hints & Exception Handling**
   - Every Lambda separates business helpers (`fetch_trending_videos(region_code: str) -> dict`, `check_row_count(df: pd.DataFrame, table_name: str) -> dict`) from `lambda_handler(event, context)`.
   - Specific exception catching before generic:
     ```python
     except (HTTPError, URLError) as e:
         logger.error(f"API error: {e}")
     except Exception as e:
         logger.error(f"Unexpected error: {e}")
     ```
     *Rule:* Catch specific exceptions (`HTTPError`, `ClientError`) first so network issues are distinguished from programming bugs.

2. **Dictionaries, Lists & Comprehensions**
   - `dq_lambda.py` lines 221 & 226 use **generator/list comprehensions**:
     ```python
     passed_count = sum(1 for r in all_results if r["passed"])
     failed = [r for r in all_results if not r["passed"]]
     ```
   - `dq_lambda.py` line 96 uses **set difference** for schema validation:
     ```python
     missing = set(expected) - set(df.columns)
     ```

3. **Reading JSON and CSV**
   - `json.loads(resp.read().decode("utf-8"))` converts JSON text → Python `dict`/`list`.
   - `json.dumps(data, ensure_ascii=False, indent=2)` converts Python object → JSON string.
   - Pandas `pd.json_normalize(raw_data["items"])` flattens nested dicts (`snippet.title`) into DataFrame columns.

4. **Boto3 Fundamentals**
   - `boto3.client("s3")` (low-level 1:1 AWS API mapping: `s3_client.put_object(...)`, `s3_client.get_object(...)`) vs `boto3.resource("s3")` (high-level OOP wrapper).
   - `response["Body"].read().decode("utf-8")` reads the `StreamingBody` returned by `s3_client.get_object`.
   - `sns_client.publish(TopicArn=..., Subject=..., Message=...)` sends notifications.

5. **Pandas DataFrames (`json_to_parquet` & `dq_lambda`)**
   - `df.shape` → `(rows, cols)`, `df.empty` → `bool`.
   - `df[col].isna().sum()` → null count; `df.drop_duplicates(subset=["id"], keep="last")`.
   - `pd.to_datetime(df[ts_col]).max()` → latest timestamp for freshness check.
   - *Limitation:* Pandas loads the entire dataset into single-node RAM—fine for 30-row category JSONs or `LIMIT 10000` Athena samples, unsuitable for 500+ MB multi-region video datasets (where PySpark shines!).

---

### 7.2 PySpark Architecture & Core Concepts

#### PySpark Execution Architecture
```text
[ Driver Program ]  (SparkSession, builds DAG / Logical & Physical Plans via Catalyst)
        │
        ▼  (Cluster Manager allocates executors — managed by AWS Glue)
  ┌─────┴──────────┐
  ▼                ▼
[Executor 1]    [Executor 2]
 (Tasks on       (Tasks on
  Partitions)     Partitions)
```
- **Driver:** Runs `bronze_to_silver_statistics.py`, holds `SparkContext`/`SparkSession`, converts Python DataFrame calls into an execution plan (DAG), and schedules tasks.
- **Executors:** Worker JVMs that run tasks in parallel on chunks of data (**partitions**).
- **Catalyst Optimizer & Tungsten:** Spark optimizes DataFrame SQL plans automatically (reordering filters before joins, pruning columns) and executes memory-efficient binary operations.

#### `SparkSession` & `GlueContext`
In `bronze_to_silver_statistics.py` (lines 52–56):
```python
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
```
`SparkSession` is the unified entry point for Spark SQL and DataFrames; `GlueContext` wraps it to add Glue-specific Catalog reads/writes and `DynamicFrame` support.

#### RDD vs. DataFrame vs. DynamicFrame
| Structure | Schema Known? | Catalyst Optimized? | Used In Repo? |
|---|---|---|---|
| **RDD** (Resilient Distributed Dataset) | No (untyped Python/JVM objects) | No | Underlying engine only |
| **Spark DataFrame** | Yes (columns + strict types) | Yes (very fast) | Primary processing in both Glue jobs (`df = datasource.toDF()`) |
| **Glue DynamicFrame** | Flexible (`choice` type for messy JSON) | Limited (converted to DataFrame for heavy work) | Used at Glue Catalog read (`from_catalog`) and write (`getSink`) boundaries |

#### Transformations vs. Actions & Lazy Evaluation
- **Transformations (Lazy):** `select()`, `filter()`, `withColumn()`, `groupBy()`, `join()`, `dropDuplicates()`. Spark **does not compute anything** immediately; it builds a logical plan (DAG).
- **Actions (Eager):** `count()`, `show()`, `collect()`, `writeFrame()`. Trigger Spark to optimize and execute the DAG across executors.
- **Narrow vs. Wide Transformations:**
  - *Narrow* (`filter`, `select`, `withColumn`): Each input partition maps to 1 output partition—no network shuffle!
  - *Wide* (`groupBy`, `join`, `Window.partitionBy`, `repartition`): Requires **Shuffle** (moving data across network between executors).
- *Optimization Tip Found in Repo:* Notice in `bronze_to_silver_statistics.py` lines 85 & 211, calling `df.count()` forces Spark to execute the pipeline *just* to log counts before `sink.writeFrame()` runs it again unless cached (`df.cache()`). In interviews, mention caching `df` before multiple `.count()` + write actions!

#### Essential PySpark Syntax (From This Repo)

1. **`select`, `filter`, `withColumn`**
   ```python
   df = df.filter(F.col("video_id").isNotNull())
   df = df.withColumn("region", F.lower(F.trim(F.col("region"))))
   ```

2. **`groupBy` and `agg` (`silver_to_gold_analytics.py` lines 121–133)**
   ```python
   trending = stats_df.groupBy("region", "trending_date_parsed").agg(
       F.count("video_id").alias("total_videos"),
       F.sum("views").alias("total_views"),
       F.avg("engagement_rate").alias("avg_engagement_rate"),
       F.countDistinct("channel_title").alias("unique_channels"),
   )
   ```

3. **Join Operations & Broadcast Join (`silver_to_gold_analytics.py` lines 101–105)**
   ```python
   stats_df = stats_df.join(F.broadcast(category_lookup), on="category_id", how="left")
   ```
   - `how="left"` keeps all video rows even if a `category_id` is missing in `category_lookup`.
   - `F.broadcast()` prevents shuffling the big `stats_df` table.

4. **`dropDuplicates` vs. Window Deduplication**
   - Simple deduplication (`silver_to_gold_analytics.py` line 80): `category_lookup.dropDuplicates(["category_id"])` (keeps an arbitrary row).
   - Deterministic deduplication (`bronze_to_silver_statistics.py` lines 204–209): `Window.partitionBy(...).orderBy(F.col("_processed_at").desc())` + `F.row_number() == 1` (keeps the latest row deterministically!).

5. **Null Handling (`fillna`, `dropna`, `coalesce`)**
   - `df.dropna(subset=["video_id"])` or `df.filter(F.col("video_id").isNotNull())`
   - `stats_df.fillna("Unknown", subset=["category_name"])`
   - `F.coalesce(F.col("views"), F.lit(0))` (returns first non-null expression).

6. **Casting Data Types & Date Transformations**
   - `F.col("views").cast(LongType())` or `.cast("long")`
   - `F.to_date(F.col("trending_date"), "yy.dd.MM")` (converts `"17.14.11"` → `2017-11-14`).

7. **Window Functions (2 Patterns in Repo)**
   - **Ranking (`silver_to_gold_analytics.py` lines 172–173):**
     ```python
     window_rank = Window.partitionBy("region").orderBy(F.col("total_views").desc())
     channel = channel.withColumn("rank_in_region", F.row_number().over(window_rank))
     ```
   - **Share of Total (`silver_to_gold_analytics.py` lines 206–210):**
     ```python
     window_total = Window.partitionBy("region", "trending_date_parsed")
     category = category.withColumn(
         "view_share_pct",
         F.round(F.col("total_views") / F.sum("total_views").over(window_total) * 100, 2)
     )
     ```

8. **`repartition` vs. `coalesce`**
   - `repartition(n)`: Full network shuffle to increase or decrease partitions evenly. Expensive, use when scaling up parallelism or partitioning by key (`repartition("region")`) before writing.
   - `coalesce(n)`: **No full shuffle**; merges adjacent partitions to *reduce* partition count (e.g., `df.coalesce(1)` before writing small files to avoid the small-files problem). Cannot increase partitions.

9. **Spark Execution & Optimization Checklist**
   - Filter early / push down predicates (`push_down_predicate`).
   - Broadcast small dimension tables (`F.broadcast`).
   - Avoid `SELECT *` when only a few columns are needed (column pruning in Parquet).
   - Avoid Python UDFs where built-in `pyspark.sql.functions` (`F.when`, `F.rlike`) exist (built-in functions run natively in JVM/Tungsten without Python serialization overhead).
   - Cache (`df.cache()`) DataFrames reused across multiple actions (e.g., `stats_df` used for 3 Gold tables in `silver_to_gold_analytics.py`!).
   - Handle data skew (e.g., salting keys if one `region` like `US` is 100× larger than others).

---

## 8. SQL & Data Warehousing Mastery (Part 6)

### 8.1 Core SQL Clauses & Execution Order
SQL is written `SELECT ... FROM ... WHERE ... GROUP BY ... HAVING ... ORDER BY ... LIMIT`, **but executed in this logical order**:
1. `FROM` / `JOIN` → Combine source tables
2. `WHERE` → Filter individual rows *before* grouping
3. `GROUP BY` → Collapse rows into groups
4. `HAVING` → Filter groups *after* aggregation
5. `SELECT` (including Window functions) → Compute expressions/aliases
6. `DISTINCT` → Deduplicate
7. `ORDER BY` → Sort output
8. `LIMIT` → Restrict returned rows

```sql
-- Example on Gold channel_analytics (Athena SQL)
SELECT
    region,
    COUNT(*) AS high_view_channels,
    SUM(total_views) AS combined_views
FROM yt_pipeline_gold_dev.channel_analytics
WHERE total_videos >= 5               -- filters rows before grouping
GROUP BY region
HAVING SUM(total_views) > 10000000    -- filters aggregated groups
ORDER BY combined_views DESC;
```

### 8.2 JOIN Types Explained Visually
Given `clean_statistics (S)` and `clean_reference_data (R)`:
- **`INNER JOIN`**: Only rows where `S.category_id = R.id` matches in both. (Drops videos with unknown category!)
- **`LEFT JOIN`** *(used in `silver_to_gold_analytics.py` line 104)*: All rows from `S` + matching category from `R` (or `NULL` if missing).
- **`RIGHT JOIN`**: All rows from `R` + matching videos from `S` (rare; usually rewritten as `LEFT JOIN`).
- **`FULL OUTER JOIN`**: All rows from both; `NULL` where either side has no match (great for reconciliation audits!).
- **`CROSS JOIN`**: Cartesian product ($M \times N$ rows)—useful for generating date-region spine calendars, dangerous by accident.
- **`SELF JOIN`**: Joining a table to itself (e.g., comparing day-over-day trending rank or employee-manager hierarchies).

### 8.3 Subqueries & CTEs (Common Table Expressions)
CTEs (`WITH ... AS (...)`) make complex multi-step SQL readable and modular:
```sql
WITH ranked_channels AS (
    SELECT
        region,
        channel_title,
        total_views,
        DENSE_RANK() OVER (PARTITION BY region ORDER BY total_views DESC) AS rnk
    FROM yt_pipeline_gold_dev.channel_analytics
)
SELECT region, channel_title, total_views, rnk
FROM ranked_channels
WHERE rnk <= 3;
```

### 8.4 Window Functions: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`/`LEAD`
Suppose two channels in `IN` tie at 1,000,000 views, and the next has 800,000:
- `ROW_NUMBER()`: `1, 2, 3` (always unique; tie broken arbitrarily unless secondary `ORDER BY` given).
- `RANK()`: `1, 1, 3` (leaves gap after tie).
- `DENSE_RANK()`: `1, 1, 2` (no gap after tie — best for *"top N distinct values/salaries/claims"*!).
- `LAG(views, 1) OVER (PARTITION BY video_id ORDER BY trending_date_parsed)`: Previous day's views for calculating daily view growth!

### 8.5 `CASE WHEN`, Aggregates & `NULL` Handling
- **`COUNT(*)` vs `COUNT(col)` vs `COUNT(DISTINCT col)`:** `COUNT(*)` counts all rows (including NULLs); `COUNT(col)` skips NULLs.
- **Null arithmetic trap:** `100 + NULL` evaluates to `NULL`! Always guard with `COALESCE(likes, 0)` or `NULLIF(views, 0)` to prevent division-by-zero:
  ```sql
  SELECT
      video_id,
      COALESCE(likes, 0) * 100.0 / NULLIF(views, 0) AS like_pct,
      CASE
          WHEN views >= 1000000 THEN 'Viral'
          WHEN views >= 100000  THEN 'High'
          ELSE 'Standard'
      END AS view_tier
  FROM yt_pipeline_silver_dev.clean_statistics;
  ```
- **`IS NULL` vs `= NULL`:** Never write `WHERE title = NULL` (always returns Unknown/false); write `WHERE title IS NULL`.

### 8.6 Data Warehousing Concepts
- **Primary Key & Foreign Key:** PK uniquely identifies a row (`video_id + region + trending_date_parsed` in Silver stats; `category_id` in reference). FK references another table's PK (`category_id` in stats → `id` in reference). Note: Data lakes (Athena/Glue) do *not* enforce PK/FK constraints automatically—your ETL (`dropDuplicates`, DQ checks) must enforce them!
- **Indexes:** B-Tree/Hash structures in RDBMS (PostgreSQL/MySQL) for fast point lookups. Columnar stores like Parquet and Redshift use **zone maps / min-max metadata / sort keys** instead of traditional B-Tree indexes.
- **Normalization (1NF, 2NF, 3NF):** Minimizes update anomalies and redundancy for **OLTP** (transactional) systems (e.g., separating `policies`, `customers`, `claims`).
- **Denormalization & Dimensional Modeling (Kimball):** Optimizes **OLAP** (analytics) for fast reads with fewer joins:
  - **Fact Table:** Quantitative measurements/events (`fact_trending_snapshot` or `fact_claims` with `views`, `likes`, `claim_amount`).
  - **Dimension Table:** Descriptive context (`dim_channel`, `dim_category`, `dim_region`, `dim_date`).
  - **Star Schema:** Central Fact table joined directly to denormalized Dimension tables (1 hop, fast BI queries).
  - **Snowflake Schema:** Dimensions further normalized into sub-dimensions (e.g., `dim_hospital → dim_city → dim_state`). Saves storage, adds join complexity.
- **Query Optimization (Athena & Warehouses):**
  1. Store data in **Parquet/ORC** + **Snappy** (columnar pruning).
  2. Filter on **partition columns** (`WHERE region = 'in'`).
  3. Select only needed columns (never `SELECT *` in production Athena!).
  4. Avoid `LIKE '%term%'` or functions on partition keys (`WHERE LOWER(region) = 'in'` can defeat partition pruning if stored uppercase!).
  5. Compact small files into 128 MB–512 MB chunks.

### 8.7 Interview-Level SQL Coding Problems (With Solutions)

**Problem 1: Top 3 Channels per Region by Views (Handling Ties)**
```sql
WITH channel_ranks AS (
    SELECT
        region,
        channel_title,
        total_views,
        DENSE_RANK() OVER (PARTITION BY region ORDER BY total_views DESC) AS rnk
    FROM yt_pipeline_gold_dev.channel_analytics
)
SELECT region, channel_title, total_views, rnk
FROM channel_ranks
WHERE rnk <= 3;
```

**Problem 2: Deduplicate Repeated Video Snapshots Keeping Most Recent `_processed_at`**
```sql
WITH deduped AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY video_id, region, trending_date_parsed
            ORDER BY _processed_at DESC
        ) AS rn
    FROM yt_pipeline_silver_dev.clean_statistics
)
SELECT * FROM deduped WHERE rn = 1;
```

**Problem 3: Day-over-Day View Growth % per Region (`LAG`)**
```sql
WITH daily AS (
    SELECT
        region,
        trending_date_parsed,
        total_views,
        LAG(total_views) OVER (PARTITION BY region ORDER BY trending_date_parsed) AS prev_day_views
    FROM yt_pipeline_gold_dev.trending_analytics
)
SELECT
    region,
    trending_date_parsed,
    total_views,
    prev_day_views,
    ROUND((total_views - prev_day_views) * 100.0 / NULLIF(prev_day_views, 0), 2) AS dod_growth_pct
FROM daily;
```

**Problem 4: Find Videos That Appeared in Trending Across >= 3 Different Regions**
```sql
SELECT
    video_id,
    MAX(title) AS sample_title,
    COUNT(DISTINCT region) AS region_count
FROM yt_pipeline_silver_dev.clean_statistics
GROUP BY video_id
HAVING COUNT(DISTINCT region) >= 3
ORDER BY region_count DESC;
```

**Problem 5: Running Cumulative Views by Category Within Each Region**
```sql
SELECT
    region,
    trending_date_parsed,
    category_name,
    total_views,
    SUM(total_views) OVER (
        PARTITION BY region, category_name
        ORDER BY trending_date_parsed
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_views
FROM yt_pipeline_gold_dev.category_analytics;
```

---

## 9. Project Execution, Deployment & Debugging Guide (Part 8)

> [!WARNING]
> **Do Not Run Blindly Without Reviewing Fixes:** The repository has several configuration mismatches between `README.md`, `iam_permission/`, `scripts/aws_copy.sh`, `step_functions/pipeline_orchestation.json`, and `lambdas/json_to_parquet/lambda_function.py`. Follow the pre-flight checklist below before deploying in an AWS account (which incurs AWS Glue/Athena/S3 usage costs beyond Free Tier).

### Prerequisites Checklist
1. **AWS Account** + IAM User/Role with permissions to provision S3, IAM, Lambda, Glue, Step Functions, EventBridge, SNS, Athena, CloudWatch.
2. **AWS CLI v2** (`aws configure` with target region, e.g., `ap-south-1`).
3. **YouTube Data API v3 Key** from Google Cloud Console (enable *YouTube Data API v3*, restrict key to YouTube Data API v3; default quota is 10,000 units/day—each `videos.list` + `videoCategories.list` costs ~1 unit each, so 10 regions × 4 runs/day ≈ 80 units/day, well within free quota!).
4. **Python 3.9+** & `zip` utility (or PowerShell `Compress-Archive`).

### Step-by-Step Deployment Blueprint (Annotated With Real-World Fixes)

#### Step 1: Create S3 Buckets (Use Consistent Naming!)
`README.md` uses `yt-data-pipeline-<layer>-<region>-<env>`, while `scripts/aws_copy.sh` and `scripts/information.md` accidentally spell **`brozne`**, and `iam_permission/*.json` use **`us-east-1`** and **`scripts`** (plural). Pick ONE consistent pattern (e.g., `ap-south-1` and `bronze` spelled correctly, plus an Athena query-results bucket!):
```bash
aws s3 mb s3://yt-data-pipeline-bronze-ap-south-1-dev
aws s3 mb s3://yt-data-pipeline-silver-ap-south-1-dev
aws s3 mb s3://yt-data-pipeline-gold-ap-south-1-dev
aws s3 mb s3://yt-data-pipeline-script-ap-south-1-dev
aws s3 mb s3://yt-data-pipeline-athena-results-ap-south-1-dev   # Needed by Athena/DQ Lambda!
```

#### Step 2: Create Glue Databases & Bronze Table Metadata (Missing from Repo!)
```bash
aws glue create-database --database-input '{"Name": "yt_pipeline_bronze_dev"}'
aws glue create-database --database-input '{"Name": "yt_pipeline_silver_dev"}'
aws glue create-database --database-input '{"Name": "yt_pipeline_gold_dev"}'
```
- **Crucial Missing Step:** Before `bronze_to_silver_statistics.py` can read `yt_pipeline_bronze_dev.raw_statistics`, you **must** either:
  1. Create and run an **AWS Glue Crawler** pointing at `s3://yt-data-pipeline-bronze-ap-south-1-dev/youtube/raw_statistics/` (with a JSON classifier if ingesting live API JSON, or CSV classifier for Kaggle CSV), **OR**
  2. Create an external Glue table manually via Athena DDL. *(See Section 14 for why live API JSON vs Kaggle CSV in the same Bronze table needs special care!)*

#### Step 3: Create SNS Topic & Subscription
```bash
aws sns create-topic --name yt-data-pipeline-alerts-dev
aws sns subscribe --topic-arn <TOPIC_ARN> --protocol email --notification-endpoint <YOUR_EMAIL>
# Confirm the subscription link in your inbox!
```

#### Step 4: Fix & Create IAM Roles (3 Roles)
Do **not** use `iam_permission/*.json` verbatim without fixing:
1. Replace `YOUR_ACCOUNT_ID` and `us-east-1` with your Account ID and actual region (`ap-south-1`), and match your exact bucket names.
2. **Lambda Role:** Attach `AWSLambdaBasicExecutionRole` (for CloudWatch Logs) + updated `yt-data-pipeline-lambda-access.json` + add `s3:DeleteObject` on Silver bucket (for `overwrite_partitions` in `json_to_parquet`) + add S3 read/write on the Athena query results bucket (for `dq_lambda.py`).
3. **Glue Role:** Attach AWS managed **`AWSGlueServiceRole`** (covers Glue Catalog + CloudWatch Logs + EC2 ENIs) + updated `yt-data-pipeline-glue-access.json`.
4. **Step Functions Role:** Update `yt-data-pipeline-sfn-access.json` region/account ID (and add `logs:*` if enabling SFN logging).

#### Step 5: Package & Deploy the 3 Lambdas
1. **`yt-data-pipeline-youtube-ingestion-dev`** (`lambdas/youtube_api_integstion/lambda_function.py`):
   - Zip only `lambda_function.py`.
   - Set env vars: `YOUTUBE_API_KEY`, `S3_BUCKET_BRONZE`, `YOUTUBE_REGIONS`, `SNS_ALERT_TOPIC_ARN`.
   - Timeout: `300s`, Memory: `256 MB`.
2. **`yt-data-pipeline-json-to-parquet-dev`** (`lambdas/json_to_parquet/lambda_function.py`):
   - **Must attach AWS-managed `AWSSDKPandas` Lambda Layer** (provides `awswrangler` + `pandas`)!
   - Set env vars: `S3_BUCKET_SILVER`, `GLUE_DB_SILVER`, `GLUE_TABLE_REFERENCE`, `SNS_ALERT_TOPIC_ARN`.
   - Configure **S3 Event Notification** on Bronze bucket (`prefix: youtube/raw_statistics_reference_data/`, `suffix: .json`) → triggers this Lambda automatically (since Step Functions passes an incompatible payload).
3. **`yt-data-pipeline-data-quality-dev`** (`data_quality/dq_lambda.py`):
   - **Must attach `AWSSDKPandas` Lambda Layer**!
   - Set env vars: `SNS_ALERT_TOPIC_ARN`, `DQ_MIN_ROW_COUNT=10`, `DQ_MAX_NULL_PERCENT=5.0`.
   - Ensure Athena workgroup (`primary`) has a configured S3 query result location.

#### Step 6: Upload Glue Scripts & Create Glue 4.0 Jobs
- Upload `bronze_to_silver_statistics.py` and `silver_to_gold_analytics.py` to `s3://yt-data-pipeline-script-<region>-<env>/glue_jobs/`.
- Create BOTH Glue jobs (`yt-data-pipeline-bronze-to-silver-dev` and `yt-data-pipeline-silver-to-gold-dev`) with `--glue-version "4.0"`, `--worker-type G.1X`, `--number-of-workers 2`.
- *(Note: `README.md` only prints the `create-job` command for `bronze-to-silver`; you must repeat it for `silver-to-gold`!)*

#### Step 7: Update & Deploy Step Functions + EventBridge
- Replace hardcoded account ID `206986907456`, region `ap-south-1`, and SNS Topic ARN in `step_functions/pipeline_orchestation.json` with your own ARNs.
- Deploy state machine `yt-data-pipeline` and create EventBridge rule (`rate(6 hours)`) targeting it.

#### Step 8: Query Gold Layer in Amazon Athena
- Select database `yt_pipeline_gold_dev` in Athena Query Editor and run:
  ```sql
  SELECT region, channel_title, total_views, rank_in_region
  FROM channel_analytics
  WHERE rank_in_region <= 5
  ORDER BY region, rank_in_region;
  ```

### Top 8 Debugging Pitfalls You Would Hit If Running This Repo As-Is
1. **`NoSuchBucket` in `scripts/aws_copy.sh`:** Uses `brozne` instead of `bronze`.
2. **`ModuleNotFoundError: No module named 'awswrangler'`:** README's `zip -r function.zip lambda_function.py` omits `AWSSDKPandas` Lambda Layer for `json_to_parquet` and `dq_lambda`.
3. **`EntityNotFoundException: Table raw_statistics not found`:** No Bronze Glue Crawler or DDL exists in repo.
4. **Silent no-op in `TransformReferenceData`:** Step Functions passes `{"triggered_by": "step_functions"}` which `json_to_parquet` skips (`records = []`).
5. **Only 4 of 10 regions processed in Silver:** `bronze_to_silver_statistics.py` line 75 hardcodes `predicate = "region in ('ca','gb','us', 'in')"`.
6. **Raw YouTube API JSON vs. Glue Schema Mismatch:** `youtube_api_integstion` writes `{ "kind": ..., "items": [...] }` multi-line JSON; Spark/Glue JSON reader without `multiline` + exploding `items` won't produce `snippet.title` rows directly.
7. **`AccessDenied` on `overwrite_partitions` / Athena / Logs:** `iam_permission/*.json` omit `logs:*`, `s3:DeleteObject`, `AWSGlueServiceRole`, and Athena output bucket permissions.
8. **Duplicate records on re-runs:** Glue `sink.writeFrame()` appends by default unless Job Bookmarks are enabled (`--job-bookmark-option job-bookmark-enable`) or partitions are overwritten.

---

## 10. Insurance Industry Application: Hypothetical CARE Health Insurance Architecture (Part 9)

> [!IMPORTANT]
> **Hypothetical Design Disclaimer:** Everything in this section is a **hypothetical enterprise reference architecture** designed to demonstrate how the Medallion patterns from this YouTube repository translate to health insurance data engineering. It does **not** claim or disclose CARE Health Insurance Limited's actual internal systems.

### 10.1 Why the YouTube Pipeline Pattern Translates Directly to Health Insurance
At first glance, YouTube videos and health insurance seem unrelated. Architecturally, however, both require:
- **Multi-source ingestion** (external APIs + partner batch files + transactional extracts).
- **Schema harmonization & cleansing** (different Third-Party Administrators [TPAs] and hospital portals send different CSV/JSON/XML formats).
- **Reference/Lookup enrichment** (just as YouTube maps `category_id` → `category_name`, health insurance maps `ICD-10` diagnosis codes, `hospital_id`, and `plan_code` → human-readable descriptions).
- **Strict Data Quality Gates** (you cannot calculate regulatory loss ratios or pay commissions on corrupt claim rows).
- **Partitioned Gold marts** for business analysts, actuaries, fraud investigators, and executive dashboards.

### 10.2 Hypothetical Insurance Datasets Mapped to Medallion Layers

| Domain Dataset | Example Source System | Bronze (Raw) | Silver (Cleansed & Conformed) | Gold (Business Analytics Mart) |
|---|---|---|---|---|
| **1. Customer Information** | CRM / KYC Portal / Policy Admin System (PAS) | Raw JSON/CSV extracts with PII | Deduplicated `dim_customer` (masked/tokenized Aadhaar/PAN, standardized DOB, city/state, age band) | Customer 360 & Renewal Cohort tables |
| **2. Insurance Policies** | Core Policy Admin DB (CDC / daily snapshot) | Raw policy issuance & endorsement feeds | `fact_policy_snapshot` (sum insured, waiting period, plan type, policy status, tenure) | Active Policy Portfolio & In-Force Premium Mart |
| **3. Premium Payments** | Payment Gateways (UPI/Razorpay/NEFT) & Billing | Webhook JSONs + bank reconciliation CSVs | `fact_premium_payments` (reconciled status, GST split, net earned premium, payment mode) | Cashflow, Lapse Rate & Grace-Period Alerts |
| **4. Hospital Networks** | Provider Empanelment Portal / PPN API | Provider directory JSONs & tariff PDFs/CSVs | `dim_hospital` (hospital ID, NABH accreditation, tier, city/pin code, negotiated package rates) | Provider Utilization & Cost Benchmarking Mart |
| **5. Medical Claims** | Hospital Cashless Portals & TPA Feeds (JSON/XML/CSV) | Raw claim intimations & pre-auth payloads | `fact_claims` (claim ID, policy ID, hospital ID, ICD-10 diagnosis, billed amount, admission/discharge dates) | Claims Ratio (ICR), TAT & Disease Trend Mart |
| **6. Claim Settlement Records** | Claims Adjudication Engine | Raw settlement & deduction line items | `fact_claim_settlements` (approved amount, disallowed amount, co-pay, deductible, settlement TAT days) | Settlement SLA, Outgo & Reserve (IBNR) Mart |
| **7. Fraud Detection Datasets** | Claims + Hospital + Provider Billing + Anomaly Rules | Combined raw alerts & clinical line items | Feature-engineered `silver_fraud_features` (duplicate bills, upcoding flags, abnormal stay duration, weekend admissions) | `gold_fraud_risk_scores` for SIU (Special Investigation Unit) |
| **8. Customer Retention Analytics** | Policy Renewals + Claims History + NPS/Call Center Logs | Multi-channel interaction & renewal logs | Unified `silver_customer_lifecycle` (claims count, claim-free bonus status, complaint count, renewal lag) | `gold_churn_retention_mart` (renewal propensity segments) |

### 10.3 Hypothetical Enterprise Insurance Architecture Diagram

```mermaid
flowchart LR
    subgraph Sources["Insurance Source Systems"]
        PAS["Policy Admin & CRM<br/>(DMS / CDC Extracts)"]
        PAY["Payment Gateways<br/>(Webhooks / S3)"]
        HOSP["Hospital & TPA Feeds<br/>(SFTP / REST APIs)"]
    end

    subgraph Security["Security & Governance Layer"]
        KMS["AWS KMS<br/>(SSE-KMS Encryption)"]
        IAM["IAM Least-Privilege<br/>+ Lake Formation RBAC"]
        CW["CloudWatch + CloudTrail<br/>(Audit & SLA Alarms)"]
    end

    subgraph Bronze["Bronze Layer (S3 Raw)"]
        ING["EventBridge + Lambda / AppFlow / DMS"]
        S3B[("S3 Bronze<br/>Encrypted Raw JSON/CSV<br/>Partitioned: source/yyyy/mm/dd")]
    end

    subgraph Silver["Silver Layer (Glue PySpark)"]
        GLUE1["AWS Glue PySpark<br/>PII Masking, Schema Cast,<br/>ICD-10 / Hospital Lookup,<br/>Window Deduplication"]
        S3S[("S3 Silver<br/>Snappy Parquet / Iceberg")]
        CAT["Glue Data Catalog"]
    end

    subgraph DQ["Enterprise Data Quality Gate"]
        DQL["Glue Data Quality /<br/>DQ Lambda + Athena"]
        QUAR[("S3 Quarantine Bucket<br/>Rejected / Corrupt Rows")]
        SNS["SNS / PagerDuty Alerts"]
    end

    subgraph Gold["Gold Layer & Warehouse"]
        GLUE2["AWS Glue PySpark<br/>Claims Ratio, TAT, Fraud Features,<br/>Retention Cohorts"]
        S3G[("S3 Gold Parquet")]
        RS["Amazon Redshift<br/>(Star Schema Marts:<br/>Fact Claims, Dim Policy)"]
    end

    subgraph BI["Consumption"]
        ATH["Amazon Athena<br/>(Ad-hoc SIU / Actuarial)"]
        QS["Amazon QuickSight / Power BI<br/>(Executive Dashboards)"]
    end

    PAS & PAY & HOSP --> ING --> S3B
    S3B --> GLUE1 --> S3S --> CAT
    CAT --> DQL
    DQL -- "Invalid Rows" --> QUAR --> SNS
    DQL -- "Pass" --> GLUE2 --> S3G --> RS
    S3G --> ATH
    RS --> QS
```

### 10.4 How This Works in a Real Insurance Enterprise (Step-by-Step)

1. **Ingestion (`Sources → Bronze`):**
   - Core Policy & Claims databases replicate changes via **AWS DMS** (Database Migration Service) or nightly batch extracts into S3 Bronze (`s3://care-datalake-bronze/claims/dt=2026-12-02/`).
   - Payment gateway webhooks arrive via API Gateway → Lambda → Kinesis Firehose/S3.
   - All S3 buckets enforce **SSE-KMS encryption** (`aws:kms`), block public access, and retain raw immutable history for IRDAI audit compliance (moved to S3 Glacier after 90–180 days).

2. **Silver Cleansing, PII Protection & Conformance (`Bronze → Silver` via Glue PySpark):**
   - **PII/PHI Masking:** Customer phone, email, Aadhaar/PAN, and patient names are SHA-256 hashed or tokenized before Silver analysts can query them (replacing raw identifiers with surrogate `customer_sk`).
   - **Deduplication:** Same `claim_id` updated multiple times (Intimation → Pre-Auth → Enhancement → Final Settlement) is deduplicated using `Window.partitionBy("claim_id").orderBy(F.col("updated_at").desc())` + `row_number() == 1`—the exact same pattern as `bronze_to_silver_statistics.py`!
   - **Lookup Enrichment:** Broadcast joins enrich `hospital_id` with `dim_hospital` and `icd_code` with `dim_diagnosis`—just like `F.broadcast(category_lookup)` in `silver_to_gold_analytics.py`.

3. **Enterprise Data Quality Gate (Upgrading `dq_lambda.py`):**
   - Instead of sampling `LIMIT 10000`, enterprise DQ checks run **full-partition reconciliation**:
     - *Completeness:* `policy_number`, `claim_id`, `billed_amount`, `settled_amount` cannot be NULL.
     - *Referential Integrity:* Every `claim.policy_id` must exist in `silver_policies` (0% orphan claims).
     - *Business Rules:* `settled_amount <= billed_amount`, `discharge_date >= admission_date`, `premium_amount > 0`.
     - *Financial Reconciliation:* Sum of Silver `premium_collected` matches Payment Gateway settlement report within `0.01%` tolerance.
   - Instead of halting the entire batch for 5 bad rows, good rows proceed while bad rows route to an **S3 Quarantine table** with an SNS alert to Operations.

4. **Gold Warehousing (`Silver → Gold → Redshift & Athena`):**
   - Glue PySpark builds Gold analytical tables (Incurred Claims Ratio by branch/product, Cashless vs. Reimbursement TAT, Fraud Risk Indicators, Renewal Churn Cohorts) and loads curated **Star Schema** fact/dimension tables into **Amazon Redshift** (using `COPY` from Gold S3 Parquet) for high-concurrency BI dashboards (QuickSight/Power BI), while **Athena** serves ad-hoc actuarial and SIU fraud SQL investigations directly over S3.

5. **Real-World Business KPIs Produced:**
   - **Incurred Claims Ratio (ICR):** `(Total Claims Incurred / Net Earned Premium) * 100` by state, age group, and policy plan.
   - **Cashless Pre-Auth TAT:** Average minutes from hospital submission to insurer approval.
   - **Fraud Red Flags:** Hospitals whose average claim cost for ICD code `X` exceeds peer regional hospitals by `> 2.5` standard deviations, or overlapping admission dates for the same family floater policy.
   - **Retention Rate:** `% of expiring policies renewed within 30-day grace period`, segmented by whether the customer filed a claim and how fast it was settled!

---

## 11. Comprehensive Interview Question Bank — 280 Q&As (Part 10)

### 11.1 Basic Interview Questions (1–50)

1. **What is Data Engineering?**
   Data Engineering is the discipline of designing, building, testing, and maintaining reliable systems that collect raw data from diverse sources, clean and transform it into trustworthy schemas, and deliver it efficiently to downstream analysts, data scientists, and applications. In this project, Data Engineering spans API extraction (`youtube_api_integstion`), Spark ETL (`bronze_to_silver_statistics.py`), quality checks (`dq_lambda.py`), and orchestration (`pipeline_orchestation.json`).

2. **How does Data Engineering differ from Data Analytics and Data Science?**
   Data Engineers build the plumbing and storage layers (pipelines, data lakes, warehouses); Data Analysts query curated tables (e.g., Gold `channel_analytics` in Athena) to produce reports and dashboards; Data Scientists build statistical and ML models on top of clean features. Engineers focus on scalability, latency, data quality, and cost optimization.

3. **What is ETL, and where is it used in this project?**
   ETL stands for Extract, Transform, Load. Data is extracted from external sources (YouTube Data API v3 or Kaggle CSVs), transformed in compute engines (AWS Glue PySpark / Pandas Lambda), and loaded into structured Silver and Gold Parquet layers for analytics.

4. **What is the difference between ETL and ELT?**
   In ETL, heavy transformations happen in a processing engine *before* loading into the target analytics store. In ELT, raw data is loaded straight into the target warehouse/lakehouse (like Snowflake, Redshift, or BigQuery) and transformed inside it using SQL/dbt. Modern AWS lakes often combine both: EL into Bronze S3, then T via Glue/Spark into Silver and Gold.

5. **What is a Data Pipeline?**
   A data pipeline is an automated sequence of steps that moves data from one or more sources to a destination while optionally transforming, validating, and enriching it along the way. Here, Step Functions orchestrates the pipeline from YouTube API → Bronze S3 → Silver Parquet → DQ Gate → Gold Parquet.

6. **What is a Data Lake?**
   A Data Lake is a centralized repository (such as Amazon S3) capable of storing massive volumes of structured (CSV/Parquet), semi-structured (JSON/XML), and unstructured (PDF/images) data at low cost using schema-on-read.

7. **What is a Data Warehouse?**
   A Data Warehouse (such as Amazon Redshift) is a relational, columnar analytical database optimized for fast SQL aggregations, high concurrency, ACID transactions, and BI dashboards using schema-on-write (often modeled as Star/Snowflake schemas).

8. **What is a Data Lakehouse?**
   A Data Lakehouse combines the cheap, open S3 storage of a Data Lake with the ACID transactions, schema enforcement, time travel, and performance indexing of a Data Warehouse using open table formats like Apache Iceberg, Delta Lake, or Apache Hudi.

9. **What is the Medallion Architecture?**
   Medallion Architecture organizes data into three progressive quality tiers: **Bronze** (raw, immutable), **Silver** (cleansed, standardized, deduplicated), and **Gold** (business-level aggregations). It enables easy debugging and reprocessing without re-fetching from external APIs.

10. **What belongs in the Bronze layer?**
    Raw data exactly as received from the source, plus minimal ingestion metadata (`_pipeline_metadata` in `youtube_api_integstion`). In this repo, Bronze holds raw YouTube API JSONs and Kaggle CSVs/JSONs.

11. **What belongs in the Silver layer?**
    Cleansed, filtered, schema-enforced, type-cast, null-handled, and deduplicated datasets stored in efficient columnar formats like Snappy Parquet (`clean_statistics` and `clean_reference_data`).

12. **What belongs in the Gold layer?**
    Curated, domain-specific aggregates and KPIs ready for direct BI consumption (`trending_analytics`, `channel_analytics`, `category_analytics`).

13. **What is structured data? Give an example.**
    Structured data conforms to a fixed tabular schema with rows and defined column types, such as `data/USvideos.csv` or relational SQL tables in Redshift.

14. **What is semi-structured data? Give an example.**
    Semi-structured data does not enforce rigid relational tables but uses self-describing tags or nested keys, such as `data/US_category_id.json` or YouTube API JSON responses (`snippet.title`, `items` array).

15. **What is unstructured data? Give an example.**
    Unstructured data lacks a predefined data model or schema, such as medical claim PDFs, X-ray images, audio call recordings, or raw video files.

16. **What is Batch Processing?**
    Processing a bounded collection of accumulated data at scheduled intervals (e.g., hourly, every 6 hours, or nightly). This project runs in batch mode (`rate(6 hours)`).

17. **What is Stream Processing?**
    Processing unbounded data continuously event-by-event with sub-second to second latency using tools like Amazon Kinesis, Apache Kafka, and Apache Flink.

18. **Why do Data Engineers prefer Parquet over CSV/JSON for analytics?**
   Parquet is a binary **columnar** format. Unlike row-oriented CSV/JSON, Parquet stores each column's values together, compresses much better, preserves strict data types, and allows engines like Athena and Spark to read *only* queried columns (column pruning), cutting scan costs and runtime dramatically.

19. **What is compression, and why is Snappy used in Silver/Gold?**
   Compression shrinks file sizes to lower S3 storage and network I/O. Snappy is preferred over Gzip in Spark/Parquet because it offers very fast CPU decompression and is splittable within Parquet row groups, optimizing query speed rather than chasing maximum disk compression.

20. **What is Data Partitioning in S3?**
   Partitioning organizes S3 objects into hierarchical directories based on filterable column values, such as `region=us/date=2026-04-01/`. Query engines skip unrelated folders (**partition pruning**), speeding up queries and lowering Athena costs.

21. **What is a Schema?**
   A schema defines the structure of a dataset—its column names, data types (`String`, `Long`, `Boolean`, `Date`), and nullability rules.

22. **What is Schema-on-Write vs. Schema-on-Read?**
   Schema-on-Write enforces column types *before* data is stored (traditional databases, Redshift, or Silver Parquet casting). Schema-on-Read stores raw files flexibly (Bronze S3) and applies structure when a reader (Athena/Spark) queries the files.

23. **What is Data Ingestion?**
   The process of collecting and importing data from external sources (APIs, databases, SaaS apps, SFTP) into the storage landing zone (Bronze S3).

24. **What is Data Transformation?**
   Modifying raw data into clean, usable forms—flattening nested JSON, casting strings to numbers/dates, handling nulls, joining lookups, and calculating derived metrics like `engagement_rate`.

25. **What is Data Deduplication?**
   Identifying and removing repeated records so each real-world entity or event is represented accurately once per grain (e.g., 1 row per `video_id + region + trending_date_parsed`).

26. **Why do duplicate records appear in data pipelines?**
   Retries after network timeouts, overlapping API polling windows (same video trends for multiple hours), at-least-once event delivery, or re-running batch scripts without overwriting.

27. **What is Null Handling?**
   Deciding how to treat missing (`NULL`/`NaN`) values: dropping rows missing primary keys (`video_id`), imputing defaults (`0` for views/likes, `"Unknown"` for category names), or flagging records for review.

28. **What is Data Quality?**
   A measure of how accurate, complete, timely, consistent, and valid data is for its intended business purpose. Verified in `dq_lambda.py` before Gold runs.

29. **What is a Data Quality Gate?**
   An automated checkpoint in a pipeline (`RunDataQualityChecks` + `EvaluateDataQuality`) that blocks downstream analytics tables from updating if Silver data fails quality thresholds.

30. **What is a Primary Key?**
   A column (or combination of columns) that uniquely identifies every row in a table and cannot be NULL (e.g., `(video_id, region, trending_date_parsed)` in `clean_statistics`).

31. **What is a Foreign Key?**
   A column in one table referencing the Primary Key of another table to establish a relationship (e.g., `category_id` in `clean_statistics` linking to `id` in `clean_reference_data`).

32. **What is SQL?**
   Structured Query Language—the standard declarative language used to query, filter, join, and aggregate relational and lakehouse tables (used in Athena and Redshift).

33. **What is the difference between `WHERE` and `HAVING` in SQL?**
   `WHERE` filters individual rows *before* `GROUP BY` aggregation; `HAVING` filters entire groups *after* `GROUP BY` and aggregate functions (`SUM`, `COUNT`) have been computed.

34. **What is an `INNER JOIN` vs. a `LEFT JOIN`?**
   `INNER JOIN` returns only rows with matching keys in both tables. `LEFT JOIN` returns all rows from the left table plus matching rows from the right table (or `NULL` if no match exists). `silver_to_gold_analytics.py` uses `LEFT JOIN` so videos without matching category IDs aren't silently dropped!

35. **What is `GROUP BY` in SQL?**
   `GROUP BY` collapses rows sharing identical values in specified columns into summary rows so aggregate functions (`COUNT`, `SUM`, `AVG`, `MAX`) can summarize each group.

36. **What is Python `boto3`?**
   `boto3` is the official AWS SDK for Python. It lets Python scripts programmatically interact with AWS services like S3 (`put_object`, `get_object`), SNS (`publish`), Glue, and Athena.

37. **What is Amazon S3?**
   Amazon Simple Storage Service—scalable object storage storing files ("objects") inside logical containers ("buckets") identified by keys (`youtube/raw_statistics/...`).

38. **What is AWS Lambda?**
   A serverless compute service that executes your Python/Node/Java code automatically in response to triggers (HTTP, S3 events, schedules, Step Functions) with automatic scaling and pay-per-millisecond billing.

39. **What is AWS Glue?**
   A fully managed serverless ETL service providing a unified Data Catalog, automated schema Crawlers, and managed Apache Spark (PySpark) jobs.

40. **What is Amazon Athena?**
   A serverless interactive SQL service that queries files directly in Amazon S3 using schemas defined in the AWS Glue Data Catalog, charging per terabyte scanned.

41. **What is AWS Step Functions?**
   A serverless workflow orchestration service that coordinates Lambdas, Glue jobs, branching logic, retries, and notifications using visual state machines defined in JSON.

42. **What is Amazon SNS?**
   Amazon Simple Notification Service—a managed pub/sub messaging service used here to email/notify engineers on pipeline completion or failure.

43. **What is Amazon EventBridge?**
   A serverless event bus and scheduler used to trigger workflows on cron/rate schedules (`rate(6 hours)`) or in reaction to AWS service events.

44. **What is Amazon CloudWatch?**
   AWS's monitoring and observability platform collecting logs (`CloudWatch Logs`), performance metrics, and triggering threshold alarms.

45. **What is AWS IAM?**
   Identity and Access Management—controls authentication and fine-grained authorization (roles, policies, least privilege) across AWS users and services.

46. **What is a Data Catalog?**
   A searchable metadata inventory mapping table names, column schemas, and partitions to underlying S3 file locations (`yt_pipeline_silver_dev.clean_statistics`).

47. **What is Metadata?**
   "Data about data." Technical metadata includes column types and file formats; operational metadata includes `_processed_at`, `_job_name`, and `_source_file` added by ETL scripts.

48. **What is Orchestration in Data Engineering?**
   Coordinating the execution order, dependencies, parallelism, retries, and error alerts across multiple pipeline tasks rather than running scripts manually.

49. **What is an API, and how does this project use one?**
   An Application Programming Interface lets systems exchange data over HTTP. `youtube_api_integstion` calls YouTube Data API v3 endpoints (`/videos` and `/videoCategories`) to fetch live JSON data.

50. **Why shouldn't raw credentials or API keys be hardcoded in source code?**
   Hardcoding keys risks leaking secrets in Git repositories. `youtube_api_integstion` reads `YOUTUBE_API_KEY` via `os.environ` (better than hardcoding, though AWS Secrets Manager is even safer for production).

---

### 11.2 Intermediate Interview Questions (51–100)

51. **Explain the difference between Row-oriented and Columnar storage formats with an example.**
   In CSV/JSON (row-oriented), all 16 columns of row 1 are stored contiguously before row 2, so querying `SUM(views)` forces the engine to read `description`, `tags`, and `thumbnail_link` too. In Parquet (columnar), all `views` values are stored together—Athena skips the other 15 columns entirely, reducing I/O by 80–95%.

52. **What is Predicate Pushdown, and where is it used in this project?**
   Predicate pushdown moves filter conditions as close to the storage layer as possible so irrelevant partitions or Parquet row groups are never loaded into memory. `bronze_to_silver_statistics.py` line 81 passes `push_down_predicate="region in ('ca','gb','us', 'in')"` to `create_dynamic_frame.from_catalog()` to prune S3 partitions before reading.

53. **What is Column Pruning?**
   Reading only the specific columns referenced by a query/transformation instead of deserializing entire rows. Parquet enables column pruning natively via footer metadata offsets.

54. **What is Schema Evolution, and how can it break pipelines if unmanaged?**
   Schema evolution occurs when upstream sources add, rename, or change column types (e.g., YouTube API returning new fields or omitting `dislikeCount`). Without handling (`schema_evolution=True` in `json_to_parquet`, or explicit column checks in `bronze_to_silver`), jobs fail with `AnalysisException` or silently produce null columns.

55. **What is Idempotency, and why is it critical in batch pipelines?**
   An idempotent pipeline yields the exact same result whether run once or retried five times on the same input. `json_to_parquet` uses `mode="overwrite_partitions"` so retries overwrite only the affected `region` partition without creating duplicate rows.

56. **Where does this project *lack* idempotency, and how would you fix it?**
   Both `bronze_to_silver_statistics.py` and `silver_to_gold_analytics.py` call `sink.writeFrame()` without overwriting existing Silver/Gold partitions and without enabling Glue Job Bookmarks (`--job-bookmark-option job-bookmark-enable`). Re-running the pipeline appends duplicate Parquet files. Fix: enable Glue Job Bookmarks for incremental Bronze→Silver, or use Spark `df.write.mode("overwrite")` with `spark.sql.sources.partitionOverwriteMode=dynamic` / Apache Iceberg `MERGE INTO`.

57. **Explain AWS Glue `DynamicFrame` vs. Spark `DataFrame`. Why does the project convert between them?**
   `DynamicFrame` handles dirty/mixed-type JSON (e.g., `ResolveChoice`) and integrates natively with Glue Catalog sinks (`enableUpdateCatalog=True`) and Job Bookmarks. Spark `DataFrame` supports Catalyst optimization, `Window` functions, and cleaner SQL transforms. Thus, the project reads via `DynamicFrame`, converts `.toDF()` for processing, and converts `DynamicFrame.fromDF()` to write via `glueContext.getSink`.

58. **Why does `bronze_to_silver_statistics.py` use `Window` + `row_number()` instead of `dropDuplicates()`?**
   `dropDuplicates(["video_id", "region", "trending_date_parsed"])` keeps an arbitrary duplicate row. Using `Window.partitionBy(...).orderBy(F.col("_processed_at").desc())` with `row_number() == 1` enforces deterministic ordering to keep the newest snapshot.

59. **What is a Broadcast Join, and why is it used in `silver_to_gold_analytics.py`?**
   Normally, joining two tables shuffles both datasets across the network by join key. Because `category_lookup` is tiny (~30 rows), `F.broadcast(category_lookup)` sends a full copy to every executor so `stats_df` stays in place with zero shuffle of the large table.

60. **What happens if you `F.broadcast()` a huge table (e.g., 10 GB)?**
   The Spark Driver and Executors will crash with `OutOfMemoryError` (`Driver OOM` or `Broadcast timeout`), because the entire table must fit inside driver memory and each executor's RAM simultaneously.

61. **How does `pandas.json_normalize` work, and why did `json_to_parquet` need it?**
   YouTube category JSON nests fields (`{"id": "10", "snippet": {"title": "Music", "assignable": true}}`). `pd.json_normalize(raw_data["items"])` flattens nested dicts using dot notation (`snippet.title`, `snippet.assignable`) into flat table columns suitable for Parquet.

62. **Why did `json_to_parquet` avoid `wr.s3.read_json()`?**
   As noted in `lambdas/json_to_parquet/lambda_function.py` lines 48–52, top-level YouTube JSON mixes scalar strings (`kind`, `etag`) with a nested array (`items`), causing Pandas/Data Wrangler to fail with *"Mixing dicts with non-Series may lead to ambiguous ordering"*. Reading via `boto3` + `json.loads` lets the code extract `raw_data["items"]` cleanly.

63. **Explain the Small Files Problem in Data Lakes and how to prevent it.**
   Writing thousands of tiny KB-sized files to S3 causes huge metadata overhead—S3 `LIST`/open latency slows down Athena/Spark drastically. Prevention: coalesce/repartition before writing (`df.coalesce(n)`), avoid over-partitioning by high-cardinality keys (like `hour` or `video_id` in Gold), and run periodic compaction jobs.

64. **What is Over-Partitioning vs. Under-Partitioning?**
   Over-partitioning (e.g., partitioning by `region/year/month/day/hour/video_id`) produces millions of tiny files. Under-partitioning (no partitions at all) forces full-table scans on every query. Ideal partition size is roughly **128 MB–1 GB** of Parquet per partition.

65. **How does `dq_lambda.py` enforce the Data Quality Gate in Step Functions?**
   `dq_lambda.py` queries Silver tables via `wr.athena.read_sql_query`, runs 5 checks (row count, null %, schema, value range, freshness), and returns `{"quality_passed": True/False}`. Step Functions' `EvaluateDataQuality` `Choice` state inspects `$.dq_result.Payload.quality_passed` and branches to `RunSilverToGoldGlueJob` only if `true`, else `NotifyDQFailure`.

66. **What is the difference between `ctas_approach=True` and `ctas_approach=False` in `awswrangler.athena.read_sql_query`?**
   `ctas_approach=True` runs `CREATE TABLE AS SELECT` storing intermediate Parquet in S3 before reading—great for large result sets, but slower and requires temporary table Glue permissions. `ctas_approach=False` fetches standard Athena CSV results directly—faster and simpler for small samples like `LIMIT 10000`.

67. **What are Narrow vs. Wide Transformations in Spark?**
   Narrow transformations (`filter`, `select`, `withColumn`) compute each output partition from a single input partition without moving data across nodes. Wide transformations (`groupBy`, `join`, `Window.partitionBy`, `repartition`) require a **shuffle** across the network, creating new stage boundaries.

68. **Explain Lazy Evaluation in PySpark.**
   Spark defers execution of transformations (`filter`, `withColumn`, `groupBy`) and builds an optimized DAG via Catalyst until an action (`count`, `writeFrame`) is invoked. This allows Spark to combine filters, prune unused columns, and push predicates down before reading a single byte from S3.

69. **What is Data Skew, and how does it hurt PySpark jobs?**
   Data skew occurs when one partition key (e.g., `region='us'` or `NULL`) has 100× more rows than others. One executor gets overloaded while others sit idle (straggler task), hurting job time or causing Executor OOM. Mitigations: filter nulls early, broadcast small tables, enable Spark 3+ **Adaptive Query Execution (AQE)** (`spark.sql.adaptive.skewJoin.enabled`), or use key salting.

70. **What is the difference between Fact and Dimension tables?**
   Fact tables record measurable business events/metrics at a defined grain (e.g., video trending snapshot metrics: `views`, `likes`, `dislikes` or insurance `claim_amount`). Dimension tables store descriptive attributes used for filtering/grouping (`dim_channel`, `dim_category`, `dim_hospital`, `dim_policy`).

71. **Compare Star Schema vs. Snowflake Schema.**
   Star Schema keeps dimensions denormalized (one join from Fact to Dimension)—faster BI queries and simpler SQL. Snowflake Schema normalizes dimensions into hierarchies (`dim_city` → `dim_state`), saving minor storage at the cost of extra joins.

72. **What are Slowly Changing Dimensions (SCD Type 1 vs. Type 2)?**
   SCD Type 1 overwrites changed attributes in place (no history—e.g., fixing a typo in a channel name). SCD Type 2 keeps full history by inserting a new row with `effective_from`, `effective_to`, and `is_current` flags (critical in insurance when a policyholder's address, sum insured, or hospital tier changes over time!).

73. **What is `NULLIF` and `COALESCE` in SQL?**
   `COALESCE(a, b, 0)` returns the first non-null value. `NULLIF(x, 0)` returns `NULL` if `x == 0`, otherwise `x`—essential to avoid division-by-zero errors in SQL ratios (`likes / NULLIF(views, 0)`).

74. **Why is `DENSE_RANK()` often preferred over `ROW_NUMBER()` and `RANK()` in business analytics?**
   If two channels tie for 2nd place in views, `ROW_NUMBER()` arbitrarily ranks one 2nd and one 3rd; `RANK()` skips 3rd (`1, 2, 2, 4`); `DENSE_RANK()` assigns both 2nd and the next 3rd (`1, 2, 2, 3`), ensuring *"Top 3"* includes all tied winners fairly.

75. **What is a CTE (`WITH` clause), and why use it over nested subqueries?**
   CTEs break complex SQL into named, sequential logical blocks, improving readability, maintainability, and debugging compared to deeply nested subqueries.

76. **Explain how Step Functions Retry with Exponential Backoff works in this repo.**
   In `IngestFromYouTubeAPI`, `IntervalSeconds: 30`, `MaxAttempts: 3`, `BackoffRate: 2` means: failure 1 waits 30s → retry 1; failure 2 waits 60s → retry 2; failure 3 waits 120s → retry 3; if still failing, triggers `Catch` → `NotifyIngestionFailure`. Prevents hammering throttled APIs.

77. **What is the `.sync` integration pattern in Step Functions (`glue:startJobRun.sync`)?**
   Without `.sync`, `glue:startJobRun` is asynchronous ("fire-and-forget"), immediately moving to the next state while Glue is still running! Adding `.sync` tells Step Functions to poll/wait until the Glue job succeeds or fails before advancing to `RunDataQualityChecks`.

78. **What is the difference between `ResultPath` and `Parameters` in Step Functions?**
   `Parameters` constructs the input payload sent *into* a task (using `.$` for dynamic JSONPath references like `$$.Execution.Id`). `ResultPath` specifies *where* in the state JSON to insert the task's output (`"ResultPath": "$.dq_result"`) without overwriting earlier state data!

79. **Why does `EvaluateDataQuality` check `$.dq_result.Payload.quality_passed` instead of `$.dq_result.quality_passed`?**
   Because the optimized `arn:aws:states:::lambda:invoke` integration wraps the Lambda's HTTP response metadata (`StatusCode`, `ExecutedVersion`) around the function's return dict, placing the actual JSON returned by `lambda_handler` inside `.Payload`.

80. **What is an AWS Lambda Cold Start, and how does this repo minimize connection overhead?**
   A cold start occurs when AWS initializes a new microVM, loads the runtime, and imports modules before running `lambda_handler`. Initializing `s3_client = boto3.client("s3")` and `sns_client = boto3.client("sns")` at module scope (outside `lambda_handler`) lets warm invocations reuse existing HTTP connections and clients.

81. **Why does `json_to_parquet` use `urllib.parse.unquote_plus` on S3 object keys?**
   S3 Event Notifications URL-encode object keys (replacing spaces with `+` and `=` with `%3D` in `region%3Dus/...`). Without `unquote_plus(key)`, `s3_client.get_object` would fail with `NoSuchKey`!

82. **What are AWS Glue Job Bookmarks?**
   A state-tracking feature in AWS Glue that records which S3 files/timestamps have already been processed across runs (`transformation_ctx` + `job.commit()`), so subsequent runs only process newly arrived files. *(Note: enabled via `--job-bookmark-option job-bookmark-enable`, missing in this repo's Step Functions config.)*

83. **What is the difference between Glue Worker types `G.1X` and `G.2X`?**
   `G.1X` provides 1 DPU (4 vCPU, 16 GB RAM, 84 GB disk) per worker—recommended in `README.md` (`--number-of-workers 2 --worker-type G.1X`). `G.2X` provides 2 DPU (8 vCPU, 32 GB RAM, 128 GB disk) for memory-intensive joins/aggregations.

84. **How do AWS Glue Crawlers work, and what are their pros/cons?**
   Crawlers scan S3 prefixes, infer file formats/schemas using classifiers, detect Hive partitions, and populate/update Glue Catalog tables. Pros: zero-config setup. Cons: unpredictable schema inference on dirty JSON (`choice` types), adds runtime/cost, and can create split tables if folders have inconsistent schemas.

85. **Why does `bronze_to_silver_statistics.py` parse `trending_date` with `F.to_date(..., "yy.dd.MM")`?**
   Kaggle CSVs store dates as `"17.14.11"` (Year.Day.Month), which is non-standard. Standard `to_date` without a format string returns `NULL`. Checking regex `^\d{2}\.\d{2}\.\d{2}$` safely parses Kaggle dates while falling back to ISO parsing (`YYYY-MM-DD`) for API dates.

86. **What is the purpose of `_processed_at`, `_ingestion_timestamp`, `_source_file`, and `_aggregated_at` columns?**
   They provide **data lineage, auditability, and freshness monitoring**—helping engineers trace which file/job produced a Silver/Gold row, deduplicate latest records, and verify SLA freshness (`check_freshness` in `dq_lambda.py`).

87. **Explain `repartition()` vs `coalesce()` in PySpark.**
   `repartition(n)` triggers a full shuffle to increase or decrease partitions to `n` evenly sized partitions. `coalesce(n)` avoids a full shuffle by combining partitions on the same worker to *reduce* partition count (cannot increase `n`), making it ideal before writing small outputs.

88. **Why is `df.filter(F.col("video_id").isNotNull())` executed early in `bronze_to_silver_statistics.py`?**
   Filtering out invalid/corrupt rows early shrinks the DataFrame *before* expensive regex date parsing, ratio calculations, and the wide Window shuffle for deduplication.

89. **What is the difference between `truncate` + reload vs. incremental (append/upsert) loading?**
   Truncate/reload replaces the entire target table/partition on every run—simple and idempotent, good for small-medium tables. Incremental loading processes only new/changed data (CDC/bookmarks), essential at large scale to save compute cost and time.

90. **How does Amazon Athena charge, and how do you reduce Athena bills?**
   Athena bills **$5 per TB of data scanned** (10 MB minimum per query). Reduce cost by: converting CSV/JSON → **Parquet** (Snappy), **partitioning** on common `WHERE` filters (`region`, `date`), avoiding `SELECT *`, and compacting tiny files.

91. **What is `AWSLambdaBasicExecutionRole` vs. custom S3/Glue policies?**
   `AWSLambdaBasicExecutionRole` grants CloudWatch Logs permissions (`logs:CreateLogGroup`, `CreateLogStream`, `PutLogEvents`). Without it (which is missing in `iam_permission/yt-data-pipeline-lambda-access.json`!), Lambdas cannot write logs to CloudWatch.

92. **Why should `sns_client.publish` truncate subjects (`subject[:100]`)?**
   AWS SNS `Publish` API throws `InvalidParameterException` if `Subject` exceeds 100 characters. `youtube_api_integstion` line 102 defensively slices `subject[:100]`.

93. **What is a Dead-Letter Queue (DLQ) in serverless architectures?**
   An SQS queue or SNS topic configured on asynchronous Lambda/EventBridge invocations to capture failed event payloads after retries are exhausted so no data is silently lost and failed events can be replayed later.

94. **What is Backfilling in Data Engineering?**
   Running a pipeline over historical dates/datasets to populate past partitions (e.g., uploading 2017–2018 Kaggle CSVs via `scripts/aws_copy.sh` into Bronze to test/populate Silver & Gold).

95. **What is Data Lineage?**
   Tracking the full lifecycle of data from origin (`YouTube API v3`) through transformations (`bronze_to_silver` → `silver_to_gold`) to consumption (`Athena`), including which jobs/files generated each record.

96. **What happens in `silver_to_gold_analytics.py` if `clean_reference_data` is empty or missing?**
   Lines 65–114 wrap the reference catalog read in `try/except`, log a warning, and guarantee `category_name` defaults to `"Unknown"`, ensuring Gold analytics tables still build instead of crashing the whole pipeline.

97. **Explain `F.collect_set("category_name")` in `silver_to_gold_analytics.py`.**
   `collect_set` aggregates all *unique* category names a channel appeared in into an array column (`categories`), automatically deduplicating repeated categories for that channel!

98. **What is the difference between `COUNT(*)` and `COUNT(column)` in SQL?**
   `COUNT(*)` counts every row in the group including rows with `NULL` values. `COUNT(column)` counts only rows where `column IS NOT NULL`.

99. **What is a Surrogate Key vs. a Natural Key?**
   A Natural Key comes from business data (`video_id`, `policy_number`). A Surrogate Key is a system-generated meaningless integer/UUID (`customer_sk`) used in warehouses to insulate joins from upstream key format changes, multi-source collisions, or PII exposure.

100. **Why is Infrastructure as Code (IaC) preferred over manual AWS CLI commands in production?**
    Manual CLI scripts (`README.md`) are prone to typos (`brozne`), drift between `dev`/`prod`, and lack version-controlled rollback. Tools like **Terraform**, **AWS CDK**, or **AWS SAM** keep buckets, IAM roles, Lambdas, Glue jobs, and Step Functions reproducible across environments.

---

### 11.3 Advanced Interview Questions (101–130)

101. **How does Apache Spark's Catalyst Optimizer transform your DataFrame code into physical execution?**
     Catalyst applies four phases: (1) *Analysis* (resolves column names/types against the Glue Catalog), (2) *Logical Optimization* (predicate pushdown, constant folding, column pruning), (3) *Physical Planning* (chooses BroadcastHashJoin vs SortMergeJoin using table size stats), and (4) *Code Generation* (Tungsten generates whole-stage Java bytecode to execute vectorized in-memory loops).

102. **Compare Sort-Merge Join vs. Broadcast Hash Join in Spark.**
     Broadcast Hash Join ships the small table (`< spark.sql.autoBroadcastJoinThreshold`, default 10 MB, or forced via `F.broadcast()`) to every executor, building an in-memory hash table and scanning the large table with **zero shuffle**. Sort-Merge Join shuffles *both* tables by join key, sorts partitions, and merges them—scalable for two huge tables, but expensive in network/disk I/O.

103. **Explain Adaptive Query Execution (AQE) in Spark 3+ / AWS Glue 4.0.**
     AQE dynamically re-optimizes the execution plan *at runtime* using actual shuffle stage statistics: (1) coalesces small post-shuffle partitions automatically, (2) converts Sort-Merge Joins to Broadcast Joins if filtered tables turn out small, and (3) splits skewed partitions automatically (`skewJoin`).

104. **Why can calling `df.count()` multiple times inside a Glue job degrade performance, and how do you fix it?**
     Because Spark uses lazy evaluation, each action (`initial_count = df.count()`, `clean_count = df.count()`, `null_count` loop in lines 219–221, plus `sink.writeFrame()`) can re-read S3 and re-compute the entire DAG unless `df.cache()` / `df.persist()` is called before repeated actions (and `df.unpersist()` afterward). Look at `bronze_to_silver_statistics.py` lines 219–229: looping over 4 columns calling `.filter(...).count()` triggers 4 separate scans! Combining them into a single `df.agg(*[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols]).collect()` computes all null counts in **1 pass**!

105. **How would you handle severe data skew in `silver_to_gold_analytics.py` if `region='us'` had 80% of all rows?**
     Since `channel_analytics` partitions `Window.partitionBy("region")` and writes partitioned by `region`, all `'us'` rows land on a single reducer/task! Mitigations: enable AQE skew handling, perform two-stage aggregation (append random salt `0..9` to `region` for initial `groupBy("region", "salt", "channel_title")`, then drop salt in final `groupBy`), or use `repartition(N, "region", "channel_title")` before aggregating.

106. **Why does writing plain Parquet to S3 fail ACID guarantees, and how do Open Table Formats (Iceberg / Delta / Hudi) solve it?**
     Plain S3 Parquet has no multi-file atomic commit log: if a Spark job crashes mid-write, partial Parquet files remain visible to Athena readers, and concurrent writers corrupt partitions. Apache Iceberg / Delta Lake maintain an atomic **metadata manifest log** enabling ACID transactions, `MERGE INTO` upserts, snapshot isolation (readers never see half-written jobs), and Time Travel (`SELECT * FROM tbl FOR VERSION AS OF ...`).

107. **How would you redesign `bronze_to_silver_statistics.py` to perform true incremental upserts across runs?**
     Currently, if a video trends on Day 1 with 100k views and is re-processed or updated later, `sink.writeFrame()` appends duplicate files. Replacing plain Parquet with **Apache Iceberg** in Glue 4.0 (`--datalake-formats iceberg`) lets you run SQL `MERGE INTO silver.clean_statistics t USING staging s ON t.video_id = s.video_id AND t.region = s.region AND t.trending_date_parsed = s.trending_date_parsed WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *`.

108. **Identify the subtle concurrency/consistency risk in `step_functions/pipeline_orchestation.json`'s `WaitForS3Consistency` state.**
     The comment says *"Brief wait to ensure S3 eventual consistency"*. Since December 2020, Amazon S3 provides **strong read-after-write consistency** for all `PUT`, `GET`, `LIST`, and `DELETE` operations—so a 10s wait for S3 consistency is obsolete. However, if a Glue Crawler or S3-triggered Lambda needed to run asynchronously between steps, a 10s blind `Wait` is still an anti-pattern (race condition); instead, orchestrate the Crawler/Lambda synchronously inside Step Functions!

109. **Why does the `dq_lambda.py` `LIMIT 10000` query introduce a subtle statistical flaw on large tables?**
     `SELECT * FROM "clean_statistics" LIMIT 10000` without an `ORDER BY` returns an arbitrary subset of S3 files/rows. If historical Kaggle data (2017–2018) and live 2026 API data coexist, Athena might return 10,000 old rows (causing `check_freshness` to fail falsely) or 10,000 clean rows while missing 5,000 corrupt rows in another region! Fix: run SQL pushdown aggregations directly inside Athena (`SELECT COUNT(*), COUNT_IF(views IS NULL), MIN(views), MAX(views), MAX(_processed_at) FROM clean_statistics WHERE region = ...`)—cheaper, scans metadata/columns cleanly, and checks **100% of rows**!

110. **Explain Spark Memory Management (Execution vs. Storage memory) and why OOM happens.**
     Spark Executor JVM heap splits into Reserved Memory, User Memory, and Unified Spark Memory (shared between **Storage** for cached RDD/DataFrames and **Execution** for shuffles, joins, sorts, and window buffers). Execution can evict Storage blocks, but if a shuffle partition or `collect()` / `broadcast()` exceeds Execution + overhead memory (`spark.executor.memoryOverhead`), the JVM throws `OutOfMemoryError` or YARN/Glue kills the container (Exit Code 137).

111. **What is the difference between `spark.sql.shuffle.partitions` and input partition count?**
     Input partitions are governed by S3 file sizes / `spark.sql.files.maxPartitionBytes` (default 128 MB). After a wide transformation (`groupBy`, `join`, `Window`), Spark outputs `spark.sql.shuffle.partitions` partitions (default **200**). For small datasets (~500 MB), 200 shuffle partitions creates 200 tiny output files; tuning it down (or enabling AQE) avoids the small-files problem!

112. **How does the `youtube_api_integstion` Lambda handle API pagination vs. partial failure, and what breaks at scale?**
     Currently `MAX_RESULTS = 50` fetches only page 1 (top 50 trending videos) per region without looping on `nextPageToken`. Also, sequential `for region in REGIONS:` HTTP calls (20 requests total) risk hitting Lambda timeout if API latency spikes; using `concurrent.futures.ThreadPoolExecutor` speeds up I/O-bound HTTP calls, and raising an exception (or returning an explicit `all_failed` flag checked by Step Functions) prevents silent empty pipeline runs.

113. **Explain Parquet Row Groups, Pages, and Footer Metadata.**
     A Parquet file splits rows into **Row Groups** (e.g., 128 MB), each divided into **Column Chunks**, which contain compressed **Pages**. The **Footer** stores the schema and min/max/null-count statistics for every column chunk in every row group. Engines read the footer first via HTTP Range GETs to skip entire row groups that cannot match `WHERE views > 1000000`!

114. **Compare Avro, ORC, and Parquet for Data Engineering workloads.**
     - **Avro:** Row-based, compact binary, fastest for write-heavy streaming/Kafka with Schema Registry and forward/backward schema evolution.
     - **Parquet:** Columnar, best ecosystem support across Spark, AWS Glue, Athena, Pandas/PyArrow, Snowflake, and Redshift Spectrum.
     - **ORC:** Columnar with slightly tighter compression and ACID support in Hive/Presto, less universal in Python/Pandas ecosystems than Parquet.

115. **How do you implement Change Data Capture (CDC) into a Bronze → Silver pipeline?**
     Capture binlog/WAL changes (`INSERT`, `UPDATE`, `DELETE` + `op_timestamp`) via AWS DMS or Debezium/Kafka into Bronze. In Silver, apply `Window.partitionBy(pk).orderBy(op_timestamp.desc())` + `row_number() == 1`, then `MERGE` into Iceberg/Delta, removing or soft-deleting rows where `op == 'D'`.

116. **How would you implement PII / PHI Governance in an AWS Data Lake (e.g., for Healthcare)?**
     Encrypt S3 with customer-managed **AWS KMS** keys; tokenize/hash direct identifiers (`aadhaar`, `phone`, `email`) in Silver using deterministic HMAC-SHA256 (secret salt stored in AWS Secrets Manager); enforce column-level and row-level security via **AWS Lake Formation**; enable **CloudTrail** data events for audit compliance.

117. **What is Data Contracts, and how would you add one to this repository?**
     A Data Contract is a formal schema + SLA agreement (JSON Schema / Pydantic / Great Expectations / Glue Schema Registry) between producers and consumers. Adding a contract test before Silver ensures upstream API/CSV changes fail fast with actionable alerts rather than silently producing `NULL` columns.

118. **Compare Step Functions Standard vs. Express Workflows for ETL.**
     - **Standard:** Exactly-once execution, runs up to **1 year**, full visual execution history, supports `.sync` integrations (`glue:startJobRun.sync`), billed per state transition. **Required** for long-running Glue ETL pipelines like this one!
     - **Express:** At-least-once (sync/async), max **5 minutes** duration, high-throughput event streaming, does *not* support `.sync` service integrations.

119. **What is the 256 KB payload limit in Step Functions, and how do you bypass it?**
     Step Functions restricts state input/output JSON to **256 KB**. Never pass raw dataset rows between Step Functions states! Pass **metadata/pointers** (S3 URIs, `database`/`table` names, `quality_passed` booleans, small summaries)—which this repo does correctly in `RunDataQualityChecks` and `RunSilverToGoldGlueJob`.

120. **How do you unit test PySpark Glue jobs and Boto3 Lambdas locally in CI/CD without hitting real AWS?**
     - Lambdas: Use `pytest` + `moto` (mocks S3, SNS, Glue, Athena locally) or `unittest.mock.patch`.
     - PySpark: Run local `SparkSession.builder.master("local[2]")` in `pytest` testing pure transformation functions decoupled from `GlueContext`! (Refactoring `bronze_to_silver_statistics.py` into testable pure functions taking/returning Spark DataFrames makes CI testing clean.)

121. **Explain Event-Driven vs. Schedule-Driven Orchestration—which fits this pipeline better?**
     Schedule-driven (`rate(6 hours)` via EventBridge → Step Functions) fits API polling since YouTube doesn't push webhooks when trending lists update. Event-driven (`S3 PutObject` → EventBridge → Step Functions) fits partner file drops (like hospital/TPA claims landing asynchronously in Bronze).

122. **Why can `glueContext.create_dynamic_frame.from_catalog` fail with `HIVE_CANNOT_OPEN_SPLIT` or schema mismatch when JSON and CSV coexist in `raw_statistics`?**
     One Glue table has one SerDe (either `LazySimpleSerDe`/`OpenCSVSerde` for CSV or `JsonSerDe` for JSON). Mixing Kaggle `.csv` files and YouTube API `.json` files under the *same* `s3://.../youtube/raw_statistics/` table breaks Athena/Glue table scans! In production, keep separate Bronze prefixes (`raw_statistics_csv/` vs `raw_statistics_api_json/`) and union them in Silver!

123. **Explain the CAP Theorem / Consistency implications in S3 + Glue + Athena.**
     S3 now guarantees strong read-after-write consistency for object bytes/listings. However, the **Glue Data Catalog** is a separate metadata service—new partitions written directly to S3 without `enableUpdateCatalog=True`, `MSCK REPAIR TABLE`, or `BATCH_CREATE_PARTITION` are invisible to Athena until Catalog metadata catches up.

124. **What is Backpressure, and where could it appear in an extended version of this pipeline?**
     Backpressure occurs when downstream consumers (e.g., an RDS/Redshift loader or API rate limit) process slower than upstream producers. Mitigations: SQS buffering, Kinesis shards, Step Functions `MaxConcurrency` on `Map` states, and exponential backoff retries.

125. **How do you handle Timezones reliably across global multi-region pipelines?**
     Always ingest, store, and compare timestamps in **UTC** (`datetime.now(timezone.utc)` in `youtube_api_integstion` and `dq_lambda`), converting to local timezones (`Asia/Kolkata` IST or `America/New_York`) only in Gold presentation views or BI dashboards.

126. **What is Z-Ordering / Data Skipping, and when does it outperform standard partitioning?**
     Standard Hive partitioning only scales on 1–2 low-cardinality columns (`region`, `date`). Z-Ordering (available in Iceberg/Delta) co-locates multi-dimensional columns (`channel_title`, `category_id`) within files so min/max stats skip 90%+ of files even on high-cardinality filters without creating tiny partitions.

127. **Why does `silver_to_gold_analytics.py` risk creating duplicate rows in Gold across repeated runs?**
     `sink1`, `sink2`, `sink3` write new Snappy Parquet files into Gold S3 paths without deleting prior snapshots. Because `trending_analytics` and `channel_analytics` are full aggregations over `clean_statistics`, each Glue run appends a *new copy* of the entire aggregated table! Fix: use `spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")` with `.write.mode("overwrite").partitionBy("region")` or Iceberg `CREATE OR REPLACE` / `MERGE`.

128. **Explain FinOps (Cost Optimization) for an AWS Serverless Data Pipeline.**
     (1) S3 Lifecycle rules moving Bronze raw files > 90 days to S3 Glacier Instant/Flexible Retrieval; (2) Glue `G.1X` with Auto Scaling + right-sized worker counts + Flex Execution for non-urgent batch jobs (34% cheaper); (3) Parquet + Snappy + partitioning to slash Athena scan costs; (4) S3 Gateway VPC Endpoint to eliminate NAT Gateway transfer fees!

129. **What is a S3 VPC Gateway Endpoint, and why do enterprise data teams mandate it?**
     If Glue or Lambda runs inside a private VPC subnet, traffic to S3 would otherwise route through a NAT Gateway (\$0.045/GB processed!). Adding a free **S3 Gateway VPC Endpoint** routes S3 traffic privately inside AWS's backbone at zero per-GB NAT cost and zero internet exposure.

130. **How would you monitor SLA compliance and pipeline observability end-to-end?**
     Emit custom CloudWatch metrics (`RowsProcessed`, `DQFailureCount`), configure CloudWatch Alarms on Step Functions `ExecutionsFailed` and `ExecutionTime` > SLA threshold, enable AWS X-Ray tracing on Step Functions/Lambdas, and route alerts via SNS to Slack/PagerDuty.

---

### 11.4 AWS-Specific Questions (131–160)

131. **What is the maximum execution timeout and memory of AWS Lambda?**
     Max timeout is **15 minutes (900 seconds)**; memory is configurable from **128 MB to 10,240 MB (10 GB)** (CPU scales proportionally with memory—at 1,769 MB you get 1 full vCPU).

132. **Why do Pandas and AWS Data Wrangler (`awswrangler`) require a Lambda Layer in Python 3.9?**
     The base AWS Lambda Python runtime only includes the Python stdlib and `boto3`/`botocore`. Compiled C-extension libraries like `pandas`, `numpy`, and `pyarrow` (`awswrangler`) exceed easy manual zipping and must be attached via the AWS-managed **`AWSSDKPandas`** Lambda Layer (or deployed as a Lambda Container Image up to 10 GB).

133. **How does S3 Event Notification work, and what are its limits?**
     S3 can trigger Lambda, SQS, SNS, or EventBridge whenever `s3:ObjectCreated:*` occurs under a prefix/suffix filter (e.g., `youtube/raw_statistics_reference_data/*.json`). Note: two S3 notifications cannot have overlapping prefix/suffix rules on the same bucket, and S3 guarantees *at-least-once* delivery (so target Lambdas must be idempotent!).

134. **What are S3 Storage Classes, and how do Lifecycle Policies save money?**
     - *S3 Standard:* Frequent access (Silver, Gold).
     - *S3 Intelligent-Tiering:* Auto-moves objects across access tiers with no retrieval fees.
     - *S3 Standard-IA / Glacier Instant / Deep Archive:* Cheaper cold storage for immutable Bronze backups and regulatory compliance archives.

135. **Explain S3 Versioning and Bucket Encryption.**
     S3 Versioning keeps every historical version of overwritten/deleted objects (protecting against accidental deletion or corrupt overwrites). Server-Side Encryption (`SSE-S3` AES-256 default, or `SSE-KMS` with audit keys) encrypts all objects at rest automatically.

136. **What is an AWS Glue DPU (Data Processing Unit)?**
     1 DPU = 4 vCPUs and 16 GB RAM (`G.1X` worker = 1 DPU; `G.2X` worker = 2 DPU). Minimum `G.1X` Glue 4.0 job uses 2 workers (1 driver + 1 executor) billed per second with a 1-minute minimum.

137. **Compare AWS Glue Python Shell vs. AWS Glue Spark (PySpark) ETL.**
     Glue Python Shell runs single-node Python (0.0625 or 1 DPU = 16 GB RAM) without Spark—cheaper for medium Pandas/API scripts exceeding Lambda's 15-min limit. Glue Spark distributes work across multiple workers for multi-GB datasets.

138. **What happens when `enableUpdateCatalog=True` and `updateBehavior="UPDATE_IN_DATABASE"` are set on a Glue Sink?**
     When `sink.writeFrame()` writes Parquet files to S3, Glue automatically creates the table in the Catalog if missing, adds newly discovered columns, and registers new partitions (`region=us`, `region=in`) immediately so Athena can query them without running a separate Crawler!

139. **How does Amazon Athena know where S3 data lives and how to parse it?**
     Athena queries the **AWS Glue Data Catalog**, which stores the S3 `Location` URI, `InputFormat`/`OutputFormat` (Parquet), `SerDe` library, column schema, and `PartitionKeys`.

140. **Why does Athena require a Query Result Location in S3?**
     Every Athena query persists its raw output (`.csv` and `.metadata` files) to a designated S3 staging bucket/prefix (`s3://.../athena-results/`). If the IAM role running `dq_lambda.py` lacks `s3:PutObject` and `s3:GetObject` on that result bucket, `wr.athena.read_sql_query()` fails!

141. **Explain `MSCK REPAIR TABLE` vs. `ALTER TABLE ADD PARTITION` vs. Partition Projection in Athena.**
     `MSCK REPAIR TABLE` scans S3 directories to register new partitions (slow on thousands of folders). `ALTER TABLE ADD PARTITION` adds specific folders instantly. **Partition Projection** configures pattern rules in Glue table properties (`projection.region.type=enum`), letting Athena compute S3 paths in memory with zero Catalog API calls!

142. **What is the difference between an IAM Role, an IAM User, and an IAM Policy?**
     An **IAM User** is a permanent identity for a human/tool (avoid long-term keys where possible). An **IAM Role** is a temporary-credential identity assumed by AWS services (Lambda, Glue, Step Functions) via STS. An **IAM Policy** is a JSON document attached to users/roles defining `Effect`, `Action`, and `Resource`.

143. **What is an IAM Trust Policy vs. a Permissions Policy?**
     A **Permissions Policy** (`iam_permission/*.json`) states *what AWS actions the role can do* (`s3:GetObject`). A **Trust Policy** states *who is allowed to assume the role* (`Service: glue.amazonaws.com` or `lambda.amazonaws.com`). Both are required!

144. **What does `iam:PassRole` do in AWS Data Pipelines?**
     When Step Functions, Glue, or an engineer attaches an execution role to a service (e.g., creating a Glue job with `--role <glue-role-arn>`), the caller needs `iam:PassRole` permission to prevent privilege escalation.

145. **How does AWS Step Functions handle `States.ALL` vs. specific error names?**
     Best practice (used in `IngestFromYouTubeAPI` lines 17–28): list transient service errors (`Lambda.ServiceException`, `Lambda.TooManyRequestsException`) in `Retry` first, and use `"ErrorEquals": ["States.ALL"]` in `Catch` as a safety net to route unexpected failures to SNS notification states.

146. **What is Step Functions `$$` Context Object?**
     `$$` accesses execution metadata outside the state JSON payload—for example `$$.Execution.Id` used in `IngestFromYouTubeAPI` (`"execution_id.$": "$$.Execution.Id"`) and `NotifySuccess` (`States.Format(...)`).

147. **Compare Amazon EventBridge Rules vs. Amazon EventBridge Scheduler.**
     EventBridge Rules route both event patterns (e.g., `S3 Object Created`, `Glue Job State Change`) and basic schedules (`rate(6 hours)`). EventBridge Scheduler is newer for schedules, supporting timezones (e.g., `Asia/Kolkata` IST), one-time schedules, built-in DLQs, and millions of schedules.

148. **How does AWS CloudWatch Logs organize logs for Lambda vs. Glue?**
     Lambda writes automatically to `/aws/lambda/<function-name>`. Glue writes driver/executor/error logs separately to `/aws-glue/jobs/output`, `/aws-glue/jobs/error`, and `/aws-glue/jobs/logs-v2`.

149. **How do you secure `YOUTUBE_API_KEY` properly in AWS instead of plaintext Lambda environment variables?**
     Store the API key in **AWS Secrets Manager** (with KMS encryption and rotation) or **SSM Parameter Store (`SecureString`)**, grant the Lambda role `secretsmanager:GetSecretValue`, and cache the fetched secret in memory across warm invocations.

150. **What is Amazon Redshift, and how does it load data from S3 Gold Parquet?**
     Redshift is an MPP columnar data warehouse. Instead of slow row-by-row `INSERT`s, Redshift loads millions of rows in parallel directly from S3 Parquet using the **`COPY`** command (or queries S3 in-place using **Redshift Spectrum** via the Glue Data Catalog).

151. **Explain Redshift Distribution Styles (`KEY`, `ALL`, `EVEN`, `AUTO`) and Sort Keys.**
     - `KEY`: Co-locates joined tables on the same compute node slice (e.g., `DISTKEY(policy_id)` on claims and policies) to prevent network redistribution.
     - `ALL`: Replicates small dimensions (`dim_hospital`) on every node.
     - `EVEN`: Round-robin distribution when no common join key exists.
     - **Sort Keys:** Physically sort rows on disk (e.g., `claim_date`) so Redshift skips irrelevant 1 MB data blocks via zone maps.

152. **When would you choose Amazon EMR over AWS Glue?**
     Choose **EMR** for continuous/massive workloads (>TBs/day) needing Spot instance fleets for 60–70% savings, custom Spark/Hadoop libraries, Apache Flink/HBase/Trino, or fine-grained cluster/JVM tuning. Choose **Glue** for serverless, zero-ops batch ETL with quick auto-scaling.

153. **What is AWS Lake Formation, and how does it enhance S3 + Glue?**
     Lake Formation sits on top of S3 and Glue Data Catalog to provide centralized **table, column, and row-level RBAC permissions** (e.g., hiding PII columns `pan_number` from Marketing analysts while granting full access to Compliance) without managing complex S3 bucket policies.

154. **What is Amazon QuickSight, and how does SPICE work?**
     QuickSight is AWS's serverless BI visualization tool (shown in `YouTube Trending Data Pipeline.png`). **SPICE** is its super-fast, parallel, in-memory calculation engine that caches Gold datasets from Athena/Redshift for sub-second dashboard filtering without re-scanning Athena on every click.

155. **What is AWS CloudTrail vs. Amazon CloudWatch?**
     **CloudWatch** monitors *operational performance* (logs, CPU, Lambda errors, duration). **CloudTrail** audits *API & governance security* (who called `PutObject`, `DeleteBucket`, `AssumeRole`, when, and from what IP)—mandatory in regulated industries like health insurance.

156. **How can AWS Glue `Flex` Execution reduce batch costs?**
     Glue Flex (`--execution-class FLEX`) runs non-time-critical ETL jobs on spare AWS compute capacity at roughly **34% lower cost** (~$0.29/DPU-hr instead of $0.44/DPU-hr), ideal for historical backfills or overnight non-SLA pipelines.

157. **What happens if a Lambda function runs out of `/tmp` ephemeral storage?**
     Lambda `/tmp` defaults to 512 MB (expandable up to 10 GB). Streaming large objects into `/tmp` without deleting them across warm invocations triggers `OSError: [Errno 28] No space left on device`. (`json_to_parquet` reads in-memory via `boto3`, avoiding `/tmp` completely.)

158. **Why does `yt-data-pipeline-glue-access.json` list both `arn:aws:s3:::bucket` AND `arn:aws:s3:::bucket/*`?**
     Bucket-level actions (`s3:ListBucket`, `s3:GetBucketLocation`) operate on the bucket ARN itself (`bucket`), whereas object-level actions (`s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`) operate on objects inside the bucket (`bucket/*`). Omitting either causes `AccessDenied`!

159. **How do you prevent accidental deletion of Bronze/Silver data in Amazon S3?**
     Enable **S3 Versioning**, **S3 Object Lock** (WORM for compliance), restrict `s3:DeleteObject` in IAM (never grant `s3:*` on Bronze), and configure MFA Delete on production buckets.

160. **What is AWS Glue DataBrew / AWS Glue Data Quality?**
     AWS Glue DataBrew is a no-code visual data preparation tool. AWS Glue Data Quality (built on open-source Deequ) lets you write declarative **DQDL** rules (`RowCount > 10`, `IsComplete "video_id"`) natively inside Glue jobs/Catalog—a managed enterprise upgrade to `dq_lambda.py`.

---

### 11.5 SQL Coding Questions (161–190)

161. **Write SQL to find the top 5 most-viewed videos per region (`clean_statistics`).**
     ```sql
     WITH ranked AS (
         SELECT region, video_id, title, views,
                ROW_NUMBER() OVER (PARTITION BY region ORDER BY views DESC) AS rn
         FROM yt_pipeline_silver_dev.clean_statistics
     )
     SELECT region, video_id, title, views FROM ranked WHERE rn <= 5;
     ```

162. **Write SQL to find the 2nd highest `total_views` channel in each region (handling ties properly).**
     ```sql
     WITH ranked AS (
         SELECT region, channel_title, total_views,
                DENSE_RANK() OVER (PARTITION BY region ORDER BY total_views DESC) AS dr
         FROM yt_pipeline_gold_dev.channel_analytics
     )
     SELECT region, channel_title, total_views FROM ranked WHERE dr = 2;
     ```

163. **Find duplicate `(video_id, region, trending_date_parsed)` records in a table.**
     ```sql
     SELECT video_id, region, trending_date_parsed, COUNT(*) AS cnt
     FROM yt_pipeline_silver_dev.clean_statistics
     GROUP BY video_id, region, trending_date_parsed
     HAVING COUNT(*) > 1;
     ```

164. **Delete/select only the latest row per duplicate group using a CTE + `ROW_NUMBER()`.**
     ```sql
     WITH cte AS (
         SELECT *, ROW_NUMBER() OVER (
             PARTITION BY video_id, region, trending_date_parsed
             ORDER BY _processed_at DESC
         ) AS rn
         FROM yt_pipeline_silver_dev.clean_statistics
     )
     SELECT * FROM cte WHERE rn = 1;
     ```

165. **Calculate each category's percentage share of total views per region on a given date.**
     ```sql
     SELECT region, trending_date_parsed, category_name, total_views,
            ROUND(total_views * 100.0 / NULLIF(SUM(total_views) OVER (
                PARTITION BY region, trending_date_parsed
            ), 0), 2) AS view_share_pct
     FROM yt_pipeline_gold_dev.category_analytics;
     ```

166. **Compute a 7-day moving average of `total_views` per region.**
     ```sql
     SELECT region, trending_date_parsed, total_views,
            AVG(total_views) OVER (
                PARTITION BY region
                ORDER BY trending_date_parsed
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            ) AS moving_avg_7d
     FROM yt_pipeline_gold_dev.trending_analytics;
     ```

167. **Find channels that trended in `us` AND `in` (Set intersection / `INTERSECT` or conditional aggregation).**
     ```sql
     SELECT channel_title
     FROM yt_pipeline_gold_dev.channel_analytics
     WHERE region IN ('us', 'in')
     GROUP BY channel_title
     HAVING COUNT(DISTINCT region) = 2;
     ```

168. **Find categories in `clean_reference_data` that had ZERO trending videos in `clean_statistics`.**
     ```sql
     SELECT r.id AS category_id, r."snippet.title" AS category_name
     FROM yt_pipeline_silver_dev.clean_reference_data r
     LEFT JOIN yt_pipeline_silver_dev.clean_statistics s
       ON CAST(r.id AS BIGINT) = s.category_id AND r.region = s.region
     WHERE s.video_id IS NULL;
     ```

169. **Count null vs. non-null values across multiple columns in a single Athena query.**
     ```sql
     SELECT
         COUNT(*) AS total_rows,
         COUNT_IF(video_id IS NULL) AS null_video_id,
         COUNT_IF(title IS NULL) AS null_title,
         COUNT_IF(views IS NULL OR views < 0) AS invalid_views
     FROM yt_pipeline_silver_dev.clean_statistics;
     ```

170. **Find the first and latest date each video trended, plus how many consecutive/total days it trended.**
     ```sql
     SELECT video_id, region,
            MIN(trending_date_parsed) AS first_date,
            MAX(trending_date_parsed) AS last_date,
            COUNT(DISTINCT trending_date_parsed) AS days_trending
     FROM yt_pipeline_silver_dev.clean_statistics
     GROUP BY video_id, region;
     ```

171. **Identify videos whose view count *decreased* compared to the previous snapshot (`LAG`).**
     ```sql
     WITH ordered AS (
         SELECT video_id, region, trending_date_parsed, views,
                LAG(views) OVER (PARTITION BY video_id, region ORDER BY trending_date_parsed) AS prev_views
         FROM yt_pipeline_silver_dev.clean_statistics
     )
     SELECT * FROM ordered WHERE views < prev_views;
     ```

172. **Pivot region-wise total views into columns (`US`, `IN`, `GB`) using `CASE WHEN`.**
     ```sql
     SELECT trending_date_parsed,
            SUM(CASE WHEN region = 'us' THEN total_views ELSE 0 END) AS us_views,
            SUM(CASE WHEN region = 'in' THEN total_views ELSE 0 END) AS in_views,
            SUM(CASE WHEN region = 'gb' THEN total_views ELSE 0 END) AS gb_views
     FROM yt_pipeline_gold_dev.trending_analytics
     GROUP BY trending_date_parsed;
     ```

173. **Insurance SQL: Find policyholders who renewed within 30 days of policy expiry.**
     ```sql
     SELECT p1.policy_id AS old_policy, p2.policy_id AS new_policy, p1.customer_id
     FROM policies p1
     JOIN policies p2
       ON p1.customer_id = p2.customer_id
      AND p2.start_date BETWEEN p1.end_date AND DATE_ADD('day', 30, p1.end_date)
      AND p1.policy_id <> p2.policy_id;
     ```

174. **Insurance SQL: Calculate Incurred Claims Ratio (ICR) per state and flag states > 85%.**
     ```sql
     SELECT state,
            SUM(claim_settled_amt) AS total_claims,
            SUM(net_earned_premium) AS total_premium,
            ROUND(SUM(claim_settled_amt) * 100.0 / NULLIF(SUM(net_earned_premium), 0), 2) AS icr_pct,
            CASE WHEN SUM(claim_settled_amt) * 1.0 / NULLIF(SUM(net_earned_premium), 0) > 0.85
                 THEN 'HIGH_RISK' ELSE 'HEALTHY' END AS status
     FROM gold_state_financials
     GROUP BY state;
     ```

175. **Insurance SQL: Detect potential duplicate hospital claims (same patient, same hospital, within 2 days, identical amount).**
     ```sql
     WITH claims_lag AS (
         SELECT claim_id, patient_id, hospital_id, admission_date, billed_amount,
                LAG(admission_date) OVER (
                    PARTITION BY patient_id, hospital_id, billed_amount
                    ORDER BY admission_date
                ) AS prev_adm
         FROM silver_claims
     )
     SELECT * FROM claims_lag
     WHERE prev_adm IS NOT NULL AND DATE_DIFF('day', prev_adm, admission_date) <= 2;
     ```

176. **Find customers who have an active policy but have NEVER filed a claim (`NOT EXISTS`).**
     ```sql
     SELECT c.customer_id, c.full_name
     FROM dim_customers c
     JOIN fact_policies p ON c.customer_id = p.customer_id AND p.status = 'ACTIVE'
     WHERE NOT EXISTS (
         SELECT 1 FROM fact_claims cl WHERE cl.policy_id = p.policy_id
     );
     ```
     *Note:* `NOT EXISTS` is safer than `NOT IN` when subqueries may return `NULL`!

177. **Why does `WHERE col NOT IN (SELECT x FROM t)` return 0 rows if `t.x` contains a single `NULL`?**
     Because `val NOT IN (1, 2, NULL)` evaluates to `val <> 1 AND val <> 2 AND val <> NULL` → `UNKNOWN`, which filters out every row! Always filter `WHERE x IS NOT NULL` or use `NOT EXISTS` / `LEFT JOIN ... IS NULL`.

178. **Find hospitals whose average claim amount is higher than the overall city average (Correlated CTE).**
     ```sql
     WITH city_avg AS (
         SELECT city, AVG(billed_amount) AS avg_city_amt FROM silver_claims GROUP BY city
     ),
     hosp_avg AS (
         SELECT hospital_id, city, AVG(billed_amount) AS avg_hosp_amt FROM silver_claims GROUP BY hospital_id, city
     )
     SELECT h.hospital_id, h.city, h.avg_hosp_amt, c.avg_city_amt
     FROM hosp_avg h JOIN city_avg c ON h.city = c.city
     WHERE h.avg_hosp_amt > c.avg_city_amt;
     ```

179. **Explain `ROWS BETWEEN` vs. `RANGE BETWEEN` in Window Frames.**
     `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` counts exactly 2 physical rows before the current row. `RANGE BETWEEN` includes all peer rows with the same `ORDER BY` value (or interval range like `INTERVAL '7' DAY PRECEDING`), which affects results when timestamps/dates have ties!

180. **Write SQL to compute cumulative views (`SUM() OVER`) and month-over-month percentage change.**
     ```sql
     WITH monthly AS (
         SELECT region, DATE_TRUNC('month', trending_date_parsed) AS mth, SUM(total_views) AS m_views
         FROM yt_pipeline_gold_dev.trending_analytics GROUP BY 1, 2
     )
     SELECT region, mth, m_views,
            SUM(m_views) OVER (PARTITION BY region ORDER BY mth) AS running_total,
            ROUND((m_views - LAG(m_views) OVER (PARTITION BY region ORDER BY mth)) * 100.0
                  / NULLIF(LAG(m_views) OVER (PARTITION BY region ORDER BY mth), 0), 2) AS mom_pct
     FROM monthly;
     ```

181. **How do you find gaps in consecutive daily snapshots (Missing Dates)?**
     ```sql
     WITH ordered AS (
         SELECT region, trending_date_parsed,
                LAG(trending_date_parsed) OVER (PARTITION BY region ORDER BY trending_date_parsed) AS prev_dt
         FROM yt_pipeline_gold_dev.trending_analytics
     )
     SELECT region, prev_dt, trending_date_parsed,
            DATE_DIFF('day', prev_dt, trending_date_parsed) AS gap_days
     FROM ordered
     WHERE DATE_DIFF('day', prev_dt, trending_date_parsed) > 1;
     ```

182. **Explain the difference between `UNION` and `UNION ALL`.**
     `UNION` deduplicates rows across combined result sets (requiring an expensive sort/hash step); `UNION ALL` simply concatenates results without deduplication—always prefer `UNION ALL` when duplicates are impossible or unwanted to remove.

183. **Find the median views per region in Athena/Presto SQL.**
     ```sql
     SELECT region, APPROX_PERCENTILE(views, 0.5) AS median_views
     FROM yt_pipeline_silver_dev.clean_statistics
     GROUP BY region;
     ```

184. **Compare `RANK()`, `DENSE_RANK()`, `ROW_NUMBER()`, and `NTILE(4)`.**
     `ROW_NUMBER`: unique sequential (`1,2,3,4`); `RANK`: gaps on ties (`1,2,2,4`); `DENSE_RANK`: no gaps on ties (`1,2,2,3`); `NTILE(4)`: divides ordered rows into 4 roughly equal quartiles (`1,2,3,4`) for segmentation (e.g., top 25% claim cost hospitals).

185. **How do you flatten an array column like `categories` (`array<string>`) in Athena SQL?**
     Use `CROSS JOIN UNNEST`:
     ```sql
     SELECT channel_title, region, cat
     FROM yt_pipeline_gold_dev.channel_analytics
     CROSS JOIN UNNEST(categories) AS t(cat);
     ```

186. **Write SQL to find channels whose videos appear in more than 1 category.**
     ```sql
     SELECT channel_title, region, CARDINALITY(categories) AS num_categories
     FROM yt_pipeline_gold_dev.channel_analytics
     WHERE CARDINALITY(categories) > 1;
     ```

187. **Explain `COALESCE` vs. `NVL` vs. `IFNULL`.**
     `COALESCE(a, b, c)` is ANSI-standard SQL (supported in Athena, Redshift, Postgres, Spark SQL) returning the first non-null among N arguments. `NVL` (Oracle/Redshift, 2 args) and `IFNULL` (MySQL/SQLite, 2 args) are dialect-specific. Always prefer `COALESCE`.

188. **How do you reconcile row counts and sum totals between Silver and Gold in SQL?**
     ```sql
     SELECT 'silver' AS layer, region, SUM(views) AS total_views
     FROM yt_pipeline_silver_dev.clean_statistics GROUP BY region
     UNION ALL
     SELECT 'gold' AS layer, region, SUM(total_views) AS total_views
     FROM yt_pipeline_gold_dev.trending_analytics GROUP BY region;
     ```

189. **What is a Self-Join, and give an insurance example?**
     Joining a table to itself—e.g., matching a family floater primary insured member to their dependent members in `dim_customers` via `dependent.primary_member_id = primary.customer_id`.

190. **Why should you avoid `SELECT *` and functions on indexed/partitioned columns in `WHERE`?**
     `SELECT *` disables Parquet column pruning (scanning unnecessary wide strings like `description`). Applying functions on partition columns (`WHERE UPPER(region) = 'US'`) can prevent partition pruning in query planners, forcing full scans of all partitions.

---

### 11.6 Python & Pandas Questions (191–210)

191. **What is the difference between `os.environ["KEY"]` and `os.environ.get("KEY", default)`?**
     `os.environ["KEY"]` raises `KeyError` immediately if missing (used for required `YOUTUBE_API_KEY`, `S3_BUCKET_BRONZE` in `youtube_api_integstion`), failing fast. `os.environ.get("KEY", default)` returns the fallback if unset (used for optional `YOUTUBE_REGIONS`, `DQ_MIN_ROW_COUNT`).

192. **Why does `youtube_api_integstion` use `with urlopen(req, timeout=30) as resp:`?**
     Two reasons: (1) The `with` context manager guarantees the HTTP socket closes cleanly even if an exception occurs; (2) `timeout=30` prevents a hanging Google API connection from stalling the Lambda until the 300s Lambda timeout expires.

193. **What is the difference between `json.loads()` and `json.load()` (and `dumps()` vs. `dump()`)?**
     `loads`/`dumps` operate on in-memory strings (`s` = string), ideal for S3 `StreamingBody` bytes (`json.loads(content)`) and `put_object` (`json.dumps(data)`). `load`/`dump` read/write directly to open local file handles (`open("file.json")`).

194. **Why does `dq_lambda.py` use `json.loads(json.dumps(all_results, default=str))` in its return statement?**
     Pandas/NumPy types (`np.int64`, `np.bool_`, `pd.Timestamp`) and Python `datetime` objects are **not** natively JSON-serializable by AWS Lambda's response encoder. `default=str` converts non-JSON types (like `Timestamp`) to strings cleanly so Step Functions receives valid JSON.

195. **Explain `pd.json_normalize()` with an example.**
     Given `[{"id": "10", "snippet": {"title": "Music"}}]`, `pd.DataFrame(...)` leaves `"snippet"` as a Python `dict` column, whereas `pd.json_normalize(...)` recursively flattens nested dicts into columns `id` and `snippet.title` (used in `json_to_parquet` line 119).

196. **How do you compute null percentages per column in Pandas?**
     As in `dq_lambda.py` line 77: `(df[col].isna().sum() / len(df)) * 100 if len(df) > 0 else 0`. Guarding `len(df) > 0` prevents `ZeroDivisionError` on empty DataFrames!

197. **What is the difference between `df.drop_duplicates(keep="first")` and `keep="last"` in Pandas?**
     `keep="first"` retains the earliest occurrence; `keep="last"` retains the final occurrence (`json_to_parquet` line 76 uses `keep="last"`). `keep=False` drops all duplicates entirely.

198. **Why should you avoid iterating over Pandas DataFrames with `df.iterrows()`?**
     `iterrows()` converts every row into a Series in Python loops—orders of magnitude slower than vectorized C/NumPy operations (`df["views"] < 0`, `df["col"].isna().sum()`).

199. **What is `boto3.client` vs `boto3.resource`?**
     `boto3.client("s3")` provides low-level 1:1 mappings to all AWS API calls and supports every service (S3, SNS, Athena, Glue). `boto3.resource("s3")` is a higher-level OOP wrapper (available only for a few legacy services like S3/DynamoDB/EC2 and no longer receiving new AWS features). Production code standardizes on `boto3.client`.

200. **Why does `json_to_parquet` use `logger.error(..., exc_info=True)`?**
     Passing `exc_info=True` tells Python's `logging` module to attach the full stack traceback into CloudWatch Logs alongside the error message—crucial for diagnosing production bugs!

201. **How does `datetime.now(timezone.utc)` differ from `datetime.utcnow()`?**
     `datetime.utcnow()` (used in `bronze_to_silver_statistics.py` line 102) returns a **timezone-naive** `datetime` and is deprecated in Python 3.12+. `datetime.now(timezone.utc)` (used in `youtube_api_integstion` and `dq_lambda`) returns a **timezone-aware** UTC `datetime`, preventing subtle naive-vs-aware comparison `TypeError`s (`dq_lambda.py` lines 146–147 explicitly patch naive timestamps).

202. **What is a Python list comprehension vs. generator expression?**
     `[r for r in all_results if not r["passed"]]` builds a full `list` in memory. `sum(1 for r in all_results if r["passed"])` uses a lazy **generator expression** yielding one item at a time with O(1) memory (`dq_lambda.py` lines 221 & 226).

203. **Explain `try / except / else / finally` in Python.**
     `try` runs risky code; `except` catches specified errors; `else` runs *only* if `try` succeeded without exceptions; `finally` *always* runs (for cleanup like closing DB connections).

204. **When does Pandas break down in Data Engineering, and when should you switch to PySpark/Polars?**
     Pandas holds data in single-process RAM (typically needing 3–5× dataset size in RAM). Once datasets exceed ~1–2 GB (or exceed Lambda's 10 GB RAM / 15-min timeout), switch to distributed PySpark on AWS Glue/EMR.

205. **How does `awswrangler` (`aws-sdk-pandas`) simplify AWS data engineering in Python?**
     `awswrangler` bridges Pandas directly to AWS services in 1–2 lines: `wr.s3.to_parquet(..., dataset=True, database=..., table=..., mode="overwrite_partitions")` automatically writes partitioned Parquet to S3 **and** registers/updates Glue Data Catalog metadata, while `wr.athena.read_sql_query()` handles Athena execution, polling, and loading into a Pandas DataFrame.

206. **What is the difference between `==` and `is` in Python (e.g., `if category_lookup is not None:`)?**
     `==` compares value equality; `is` checks object identity in memory. Always use `is None` / `is not None` (`silver_to_gold_analytics.py` line 94) because custom objects (like Spark/Pandas objects) can override `==` unpredictably.

207. **How does `pd.to_datetime()` handle invalid date strings?**
     By default `errors="raise"` throws `ParserError`; `errors="coerce"` converts unparseable dates to `NaT` (Not a Time), allowing clean null filtering without crashing batch jobs.

208. **What does `"key" in dir()` check in `json_to_parquet` line 160, and is there a cleaner Python pattern?**
     `key if "key" in dir() else "unknown"` checks if local variable `key` was defined before an exception occurred. Cleaner Python initializes `key = "unknown"` at the top of the `try` block instead of inspecting `dir()`.

209. **How do you safely handle CSV files with embedded newlines and quotes (like `USvideos.csv` descriptions) in Python/Spark?**
     `USvideos.csv` has multi-line `description` strings enclosed in `"..."`. In Pandas: `pd.read_csv(..., quotechar='"')`. In Spark: `.option("multiLine", "true").option("escape", '"')`—otherwise Spark splits one video description across multiple broken rows!

210. **What is Python type hinting (`def check_row_count(df: pd.DataFrame, table_name: str) -> dict:`), and does Python enforce it at runtime?**
     Type hints document expected parameter and return types for IDE autocomplete and static checkers (`mypy`/`ruff`). Python does **not** enforce them at runtime unless paired with validation libraries like `pydantic`.

---

### 11.7 PySpark Questions (211–230)

211. **What is the role of `SparkContext`, `GlueContext`, and `SparkSession`?**
     `SparkContext` (`sc`) connects to the Spark cluster; `GlueContext` wraps `sc` to provide AWS Glue `DynamicFrame`, Catalog integration, and job bookmarks; `spark = glueContext.spark_session` provides the standard Spark SQL/DataFrame engine.

212. **Explain the difference between `select()` and `withColumn()` in PySpark.**
     `select()` projects and transforms a chosen subset of columns (dropping unmentioned columns unless `*` is included). `withColumn("col", expr)` keeps all existing columns and adds or replaces one column. *Performance note:* chaining 20 `withColumn` calls creates deep Catalyst projections; for many columns at once, prefer one `.select()` or `.withColumns({})`.

213. **Why does `bronze_to_silver_statistics.py` wrap column names in backticks like ``F.col("`snippet.title`")``?**
     In Spark SQL, a dot `.` normally means accessing a field inside a nested `StructType` (`snippet -> title`). Backticks tell Spark that `snippet.title` is a literal flat column name containing a dot character!

214. **How do `F.when(...).otherwise(...)` expressions work in PySpark?**
     They are Spark's vectorized SQL `CASE WHEN ... ELSE ... END` equivalent (used in `bronze_to_silver_statistics.py` lines 166–191 for date parsing and division-by-zero-safe `like_ratio` / `engagement_rate`).

215. **Explain `F.coalesce(F.col("views"), F.lit(0))` vs. `df.fillna(0, subset=["views"])`.**
     Both replace `NULL` values with `0`. `F.coalesce` works per-expression inside `withColumn`/`select` chains and can fall back across multiple columns (`F.coalesce(colA, colB, F.lit(0))`), whereas `df.fillna()` applies uniform static replacements across a list of columns.

216. **Why does `bronze_to_silver_statistics.py` call `.filter(F.col("video_id").isNotNull())` instead of `== None`?**
     In SQL/Spark three-valued logic, `col == None` always evaluates to `NULL` (falsy). You must use `.isNull()` / `.isNotNull()` (`IS NULL` / `IS NOT NULL`).

217. **Explain how `Window.partitionBy(...).orderBy(...)` works internally in Spark.**
     `Window.partitionBy("region")` triggers a **hash shuffle** placing all rows of the same `region` onto the same executor partition, sorts them by `orderBy` inside memory/disk, and evaluates ranking (`row_number()`) or rolling aggregates (`sum().over(window)`) without collapsing rows like `groupBy` does.

218. **Compare `df.groupBy(...).agg(...)` vs. Window functions.**
     `groupBy` **reduces** N rows per group into 1 summary row (`trending_analytics`, `channel_analytics`). Window functions **preserve** all N rows while attaching group-level context (`view_share_pct` in `category_analytics` or `rank_in_region`).

219. **What is the difference between `F.count("video_id")`, `F.count("*")` and `F.countDistinct("video_id")`?**
     `count("*")` counts all rows; `count("video_id")` counts non-null `video_id`s; `countDistinct("video_id")` performs a two-stage shuffle/distinct aggregation to count unique video IDs (used in `channel_analytics` line 158 because a video can trend across multiple dates!).

220. **How does `F.collect_set()` differ from `F.collect_list()`?**
     `collect_list` returns all values in an array including duplicates; `collect_set` (`silver_to_gold_analytics.py` line 168) returns only **distinct** values as an array. (Note: both pull all distinct elements per group into memory, so only use on low-cardinality fields like `category_name`!)

221. **What is `DynamicFrame.fromDF()` and `.toDF()`?**
     `.toDF()` converts an AWS Glue `DynamicFrame` into a Spark `DataFrame` (allowing Window functions, Catalyst SQL, and standard PySpark syntax). `DynamicFrame.fromDF(df, glueContext, "name")` converts it back so `glueContext.getSink()` can write Parquet and update the Glue Data Catalog atomically.

222. **Why should you avoid Python UDFs (`@udf`) in PySpark when built-in `F.*` functions work?**
     Built-in functions (`F.lower`, `F.trim`, `F.rlike`, `F.to_date`) execute natively inside the JVM/Tungsten engine. Python UDFs force Spark to serialize every row from JVM → Python worker process → back to JVM, causing massive serialization overhead and disabling Catalyst optimization!

223. **How do you cache a DataFrame in PySpark, and when should you avoid it?**
     `df.cache()` (alias for `persist(StorageLevel.MEMORY_AND_DISK)`) saves computed partitions across multiple actions (like `stats_df` used for 3 Gold tables in `silver_to_gold_analytics.py`). Avoid caching huge DataFrames used only once—it wastes memory and adds overhead. Always call `df.unpersist()` when done.

224. **What happens if a Spark DataFrame schema mismatch occurs during `cast(LongType())` (e.g., `"abc"` cast to `LongType`)?**
     Spark does **not** throw an error by default—it silently turns `"abc"` into `NULL`! That is why post-cast null checks (`dq_lambda.py` `check_null_percentage`) are vital to detect upstream corruption.

225. **Explain `repartition("region")` before writing partitioned Parquet to S3.**
     Without `repartition("region")`, each of 200 Spark tasks might contain rows for all 10 regions, writing $200 \times 10 = 2,000$ small Parquet files! Calling `df.repartition("region")` (or `coalesce`) groups each region onto fewer tasks, drastically reducing output file counts.

226. **What is `F.lit()` used for in PySpark?**
     `F.lit(value)` wraps a constant Python literal (`0`, `"Unknown"`, `False`, `args["JOB_NAME"]`) into a Spark `Column` expression so it can be passed to `select()`, `withColumn()`, or `coalesce()`.

227. **How does `F.to_date(F.col("trending_date"), "yy.dd.MM")` handle `17.14.11` vs `17.25.13`?**
     `"17.14.11"` parses cleanly to `2017-11-14`. `"17.25.13"` (invalid month `13`) returns `NULL` in Spark 3+ (unless `spark.sql.ansi.enabled=true`, which raises `SparkUpgradeException`/`DateTimeException`).

228. **Explain `how="left"` vs `how="left_anti"` vs `how="left_semi"` joins in PySpark.**
     - `left`: Keeps all left rows + matched right columns (`silver_to_gold_analytics.py` line 104).
     - `left_semi`: Keeps left rows that *have* a match in right (without bringing right columns—like `WHERE EXISTS`).
     - `left_anti`: Keeps left rows that have *NO* match in right (ideal for finding orphan claims or new incremental records!).

229. **What is `spark.sql.sources.partitionOverwriteMode="dynamic"`?**
     By default, Spark `.mode("overwrite")` deletes the **entire** target table S3 directory! Setting `dynamic` makes Spark overwrite *only* the partition folders (`region=us/`) present in the current DataFrame, preserving all other partitions safely.

230. **Why is `job.commit()` placed at the very end of Glue scripts?**
     `job.commit()` updates the Glue Job Bookmark state in AWS Glue, marking the current batch's input files as successfully processed. Placing it *before* writes finish would cause data loss on crash; placing it at the end guarantees bookmarks only advance after Silver/Gold writes succeed.

---

### 11.8 Project-Based Questions (231–250)

231. **Walk me through the end-to-end flow of this YouTube Trending Data Pipeline.**
     EventBridge (scheduled) triggers Step Functions (`pipeline_orchestation.json`), which invokes `youtube_api_integstion` Lambda to pull trending videos & categories across 10 regions into S3 Bronze JSON. After a 10s Wait, Step Functions runs two branches in parallel: `json_to_parquet` Lambda (reference categories) and `bronze_to_silver_statistics` Glue PySpark job (video stats), writing Snappy Parquet to Silver and updating Glue Data Catalog. Next, `dq_lambda` validates Silver via Athena (`quality_passed`). If true, `silver_to_gold_analytics` Glue PySpark builds 3 Gold tables (`trending_analytics`, `channel_analytics`, `category_analytics`) for Athena/QuickSight and triggers SNS success notifications.

232. **Why did this project use BOTH AWS Lambda and AWS Glue instead of doing everything in Lambda or everything in Glue?**
     Right tool for the right job (cost & limits): Lightweight I/O tasks—calling YouTube REST APIs (`youtube_api_integstion`), normalizing 8 KB category JSONs (`json_to_parquet`), and running a fast Athena SQL DQ check (`dq_lambda`)—finish in seconds on Lambda for fractions of a cent. Heavy multi-hundred-MB CSV/JSON schema harmonization, Window deduplication, and multi-table Gold aggregations need distributed Spark memory/compute in AWS Glue.

233. **How does `bronze_to_silver_statistics.py` handle two completely different Bronze schemas (Kaggle CSV vs. Live API JSON)?**
     It inspects `set(df.columns)` (lines 95–97): if `"snippet.title"` or `"snippet__title"` exists, it executes the YouTube API projection mapping nested/flattened fields (`id` → `video_id`, `statistics.viewCount` → `views`) and sets defaults for deprecated/absent fields (`dislikes` = 0); otherwise, it executes the Kaggle CSV projection casting all 16 flat columns into the identical target schema before cleansing.

234. **What derived business metrics are engineered in Silver, and why guard `views > 0`?**
     `like_ratio = round(likes / views * 100, 4)` and `engagement_rate = round((likes + dislikes + comment_count) / views * 100, 4)`. Guarding `F.col("views") > 0` prevents division-by-zero (`Infinity`/`NaN`/`NULL`) on freshly uploaded or zero-view records.

235. **What are the three Gold layer tables, and what questions does each answer?**
     1. `trending_analytics` (grain: `region, trending_date_parsed`): Macro daily trends—how many videos trended, total views, and average engagement per country per day.
     2. `channel_analytics` (grain: `channel_title, region`): Creator leaderboard—which channels dominate each country (`rank_in_region`), peak views, and cross-category reach (`categories`).
     3. `category_analytics` (grain: `category_name, category_id, region, trending_date_parsed`): Content mix—which genres (Music, Gaming, Entertainment) capture the highest `view_share_pct` per region over time.

236. **Why are `clean_statistics` and Gold tables partitioned only by `region` in code even though `README`/`bronze_to_silver` docstring mention `date`?**
     While `bronze_to_silver_statistics.py`'s docstring mentions `region AND date`, line 243 actually specifies `partitionKeys=["region"]`, and `silver_to_gold_analytics.py` also partitions by `["region"]`. Partitioning only by `region` (10 countries) keeps Silver/Gold files well-sized instead of creating thousands of tiny daily files—though for multi-year production scale, adding `year`/`month` partitioning would make sense.

237. **What happens if `TransformReferenceData` (`json_to_parquet`) is triggered by Step Functions right now?**
     **It silently processes zero files!** `pipeline_orchestation.json` sends `{"triggered_by": "step_functions"}`, while `json_to_parquet/lambda_function.py` lines 93–96 expect `event["Records"][i]["s3"]` (an S3 Event Notification). Fix: either pass the list of S3 keys written by `youtube_api_integstion` via Step Functions state payload, or let `json_to_parquet` list/process the latest `date=` prefix from S3 when `triggered_by == "step_functions"`.

238. **Why does `bronze_to_silver_statistics.py` only process 4 regions (`ca, gb, us, in`) instead of all 10?**
     Line 75 hardcodes `predicate = "region in ('ca','gb','us', 'in')"`. Even though `youtube_api_integstion` and `aws_copy.sh` ingest 10 regions (`us, gb, ca, de, fr, in, jp, kr, mx, ru`), Glue prunes out the other 6! Fix: pass `--regions` as a Glue job parameter or remove the hardcoded filter.

239. **Why does `dq_lambda.py` return `{"quality_passed": False}` instead of raising an Exception when DQ checks fail?**
     Returning a structured boolean payload lets Step Functions' `EvaluateDataQuality` `Choice` state cleanly branch to `NotifyDQFailure` and attach full check details (`$.dq_result`), distinguishing a *business data quality failure* from an *infrastructure crash* (which triggers `Retry`!). However, notice both `dq_lambda.py` and `NotifyDQFailure` publish SNS alerts—deduplicating that alerting is a good cleanup.

240. **How did `silver_to_gold_analytics.py` make the category join resilient to missing reference data?**
     It wraps the `clean_reference_data` Catalog read in `try/except`, checks for both `snippet.title` and `snippet_title` column naming variants, uses a `left` broadcast join so videos aren't dropped if a `category_id` is absent, and guarantees `category_name` defaults to `"Unknown"` via `.fillna("Unknown")`.

241. **What IAM permissions are missing from `iam_permission/*.json` if you tried deploying them directly?**
     (1) Region/account placeholders (`us-east-1`, `YOUR_ACCOUNT_ID`) don't match `ap-south-1` / `206986907456`; (2) `glue-access.json` lacks Glue Catalog and CloudWatch Logs permissions (`AWSGlueServiceRole`); (3) `lambda-access.json` lacks CloudWatch Logs (`logs:*`), `s3:DeleteObject` (needed by `wr.s3.to_parquet(mode="overwrite_partitions")`), and Athena query-results S3 bucket permissions.

242. **Why is there no Bronze Glue table creation script in the repository?**
     The architecture diagram (`YouTube Trending Data Pipeline.png`) shows an **AWS Glue Crawler** scanning S3 Bronze, but no Crawler CLI/Terraform script is included in the repo. Without creating `yt_pipeline_bronze_dev.raw_statistics` first, `bronze_to_silver_statistics.py` will fail immediately on `from_catalog()`.

243. **Why did `youtube_api_integstion` inject `_pipeline_metadata` into every raw JSON file?**
     To attach operational lineage (`ingestion_id`, `region`, `ingestion_timestamp`, `video_count`, `source`) inside the immutable Bronze payload so engineers can audit when and how raw data arrived even if S3 metadata isn't queried.

244. **What happens if the YouTube API returns 0 items or fails for all 10 regions in `youtube_api_integstion`?**
     The Lambda catches exceptions per region, sends an SNS partial-failure alert, and still returns `statusCode: 200`! Step Functions does not treat it as an error and proceeds to Wait → Silver → DQ → Gold. In production, if `len(results["success"]) == 0`, the Lambda should raise an exception (or Step Functions should check `$.ingestion_result.Payload.results.success` with a `Choice` state).

245. **How does `youtube_api_integstion` handle multi-language titles (Hindi, Japanese, Korean, Russian)?**
     `json.dumps(data, ensure_ascii=False, indent=2)` + `.encode("utf-8")` preserves UTF-8 characters natively rather than escaping them to `\uXXXX`, keeping raw JSON human-readable and clean for Spark/Athena UTF-8 readers.

246. **Notice the discrepancy in `README.md` vs. `silver_to_gold_analytics.py` for `category_analytics`—what is it?**
     `README.md` lists column `category`, whereas `silver_to_gold_analytics.py` line 196 writes `category_name` and `category_id` (plus `total_likes`, `total_comments`, `unique_channels`, `_aggregated_at`). Always verify table schemas against code/Catalog, not README!

247. **How is the `dq_lambda` freshness check designed to avoid breaking on historical Kaggle backfill data?**
     Look at `dq_lambda.py` lines 133–139: if neither `_processed_at` nor `_ingestion_timestamp` exists on a table, `check_freshness()` skips and returns `passed: True` (*"skipping freshness check (backfill data)"*). However, because `bronze_to_silver_statistics.py` always adds `_processed_at = current_timestamp()`, any newly processed Kaggle data actually gets today's timestamp!

248. **What happens in `Step Functions` if `RunBronzeToSilverGlueJob` fails after 10 minutes?**
     `Retry` triggers up to `MaxAttempts: 2` (`60s` then `120s` backoff). If it still fails, `ProcessInParallel`'s `Catch` block (`ErrorEquals: ["States.ALL"]`) catches the error into `$.error` and transitions to `NotifyTransformFailure`, publishing the error JSON to SNS and ending cleanly without running DQ or Gold.

249. **Why does `README.md` mention QuickSight, and how would QuickSight connect to this pipeline?**
     QuickSight is shown as a BI consumer (not deployed via repo code). It connects directly to **Amazon Athena** using the `yt_pipeline_gold_dev` Glue Data Catalog database (optionally ingesting Gold tables into QuickSight **SPICE** memory on a refresh schedule after each pipeline run).

250. **If you had 1 week to harden this open-source project for production, what top 4 fixes would you prioritize?**
     (1) Fix the Step Functions → `json_to_parquet` payload contract & parameterize all 10 regions in `bronze_to_silver_statistics.py`; (2) Separate Kaggle CSV vs. API JSON Bronze prefixes + add a Glue Crawler/IaC definition (Terraform/SAM); (3) Move `YOUTUBE_API_KEY` to Secrets Manager and fix IAM policies with least-privilege + CloudWatch Logs; (4) Add idempotent partition overwrites / Apache Iceberg + pushdown Athena SQL DQ checks + `pytest`/`moto` CI tests.

---

### 11.9 Scenario-Based Data Engineering Questions (251–265)

251. **Scenario: Your morning Glue job failed with `OutOfMemoryError` on `G.1X` workers after data volume tripled. How do you diagnose and fix it?**
     Check CloudWatch Glue driver/executor logs and Spark UI to identify *whether* OOM happened on the Driver (e.g., large `broadcast()` or `collect()`) or Executors (skewed shuffle partition / massive `groupBy`). Fixes: remove unnecessary `collect()`, disable/adjust broadcast threshold if a dimension grew large, enable Spark AQE skew join, scale worker type to `G.2X` (32 GB RAM) or increase `--number-of-workers`, and ensure Parquet predicate pushdown / early filtering is working.

252. **Scenario: An upstream API silently changed `views` from integer to string `"1,234,567"` (with commas) or added a new column. What happens in this pipeline, and how do you handle it?**
     In `bronze_to_silver_statistics.py`, `.cast(LongType())` on `"1,234,567"` silently produces `NULL`! Then `F.coalesce(..., 0)` turns them into `0`, hiding the bug—and `dq_lambda` only checks `views` nulls/negatives, not sudden zero spikes! Fix: strip commas (`F.regexp_replace(..., ",", "")`) before casting, add a DQ anomaly check (`% of rows with views == 0 <= 1%`), and enforce a schema/data contract in Bronze→Silver.

253. **Scenario: Athena queries against Silver take 45 seconds and cost too much even though data is only 5 GB. What do you investigate?**
     Check S3 file count and sizes! Most likely the **small files problem** (thousands of tiny 10 KB Parquet files written across many runs/partitions) or queries using `SELECT *` without partition filters (`WHERE region = ...`). Fix: compact small Parquet files into 128–256 MB files, ensure Snappy Parquet, enforce `WHERE region = ...`, and drop unused columns from `SELECT`.

254. **Scenario: Step Functions executed `RunDataQualityChecks` and sent TWO identical failure emails for the same run. Why, and how do you fix it?**
     Looking at the code: `dq_lambda.py` lines 225–231 publish to SNS when `not overall_passed`, and then Step Functions `EvaluateDataQuality` routes to `NotifyDQFailure`, which publishes to the *same* SNS topic! Fix: let Step Functions own all pipeline-level alerting (`NotifyDQFailure`) and remove duplicate `sns_client.publish` from `dq_lambda.py` (or use a dedicated `dq-details` topic vs ops alert).

255. **Scenario: A health insurance TPA drops 500 hospital claim CSV files into S3 every midnight, sometimes arriving late at 2:30 AM instead of 1:00 AM. How do you orchestrate reliably?**
     Instead of a rigid 1:05 AM cron trigger (which runs on empty/partial files if TPA is late), use an **event-driven manifest pattern**: wait for a `_SUCCESS` / manifest file via S3 EventBridge rule → Step Functions, OR trigger Step Functions on a polling schedule with a `Choice` + `Wait` loop checking if today's expected partner files exist in S3 (with an SLA timeout alert at 3:00 AM via SNS if still missing).

256. **Scenario: Business users report duplicate policy/claim amounts in Gold dashboards after a failed Glue job was manually re-run.**
     The pipeline lacked **idempotency** (appending files instead of replacing partitions/using `MERGE`). Immediate fix: delete duplicate Gold/Silver partitions for that batch date and re-run cleanly. Long-term fix: switch Silver/Gold tables to **Apache Iceberg** (`MERGE INTO`) or `spark.sql.sources.partitionOverwriteMode=dynamic` overwrite per batch date partition.

257. **Scenario: In CARE Health Insurance (hypothetical), a claim record arrives with `claim_status='PENDING'`, and 3 days later updates to `'SETTLED'`. How do you model Silver so analysts see the current status AND audit history?**
     Maintain **Bronze** as immutable append-only event history (preserving `'PENDING'` and `'SETTLED'` timestamps), use **SCD Type 2** or Iceberg snapshots in **Silver** (`valid_from`, `valid_to`, `is_current`), or keep `fact_claim_lifecycle` (every status event) alongside `fact_claims_current` (deduplicated latest state via `Window` + `row_number()`).

258. **Scenario: Your YouTube API key quota (10,000 units/day) starts getting exhausted because someone scheduled EventBridge every 5 minutes instead of every 6 hours.**
     `youtube_api_integstion` gets `HTTP 403 quotaExceeded`. Immediate fix: fix EventBridge schedule back to `rate(6 hours)`, check CloudWatch metrics on Lambda invocations, and attach CloudWatch Alarm on Lambda invocations/errors. Also implement API quota budgeting and raise an alert if `HTTP 403 quotaExceeded` occurs.

259. **Scenario: A developer accidentally commits AWS Access Keys or `YOUTUBE_API_KEY` into GitHub.**
     Treat the key as immediately compromised: (1) Revoke/rotate the key in Google Cloud / AWS IAM immediately; (2) Audit CloudTrail / API usage logs for unauthorized activity; (3) Rewrite Git history (`git filter-repo`) if needed; (4) Move secrets exclusively into **AWS Secrets Manager** and enable Git secret-scanning hooks.

260. **Scenario: A Lambda function processing a sudden spike of 2,000 S3 reference files hits `TooManyRequestsException` (throttling) and exhausts retries.**
     Configure an **SQS queue** between S3 Event Notifications and Lambda (`S3 → SQS → Lambda` with `batch_size` and `ReservedConcurrency`), buffering bursts cleanly and routing poison-pill messages to an SQS **Dead-Letter Queue (DLQ)** after 3 attempts instead of dropping events.

261. **Scenario: Queries on `clean_statistics` suddenly return `HIVE_BAD_DATA` or missing newly ingested regions in Athena.**
     Likely either: (a) a newly arrived file has an incompatible column type (e.g., `double` vs `bigint` in Parquet), or (b) partitions exist in S3 without being registered in Glue Data Catalog. Run `SHOW PARTITIONS`, inspect Glue table schema versions, and check `enableUpdateCatalog=True` logs in Glue.

262. **Scenario: Business wants near-real-time fraud alerts within 30 seconds of a suspicious cashless claim submission, whereas your current pipeline is 6-hour batch.**
     Keep the batch Medallion pipeline for historical analytics/actuarial Gold tables (Lambda Architecture), and add a **streaming fast path**: API/Event → **Amazon Kinesis Data Streams** → **AWS Lambda** or **Managed Service for Apache Flink** running lightweight rules (e.g., blacklisted hospital, duplicate claim check against DynamoDB state) → instant SNS/fraud-queue alert in <5 seconds.

263. **Scenario: In PySpark, `silver_to_gold_analytics.py` takes 18 minutes even on 2 GB of data.**
     Inspect the Spark DAG: notice `silver_to_gold_analytics.py` computes `stats_df` and then runs 3 aggregations (`trending`, `channel`, `category`) plus `logger.info(... count())` calls (6+ actions re-reading Silver from S3!). Caching `stats_df.cache()` right after the broadcast join cuts S3 reads from 6× down to 1×! Also check `spark.sql.shuffle.partitions` (200 is high for 2 GB; try 16–32 or AQE).

264. **Scenario: Analysts complain they can see raw customer phone numbers and Aadhaar IDs in Athena.**
     Immediately revoke Athena/S3 permissions to Bronze for analysts via IAM & **AWS Lake Formation**; ensure Bronze is accessible only to restricted ETL roles; apply deterministic SHA-256 tokenization or masking (`XXXX-XXXX-1234`) inside Silver Glue ETL; audit access history via **AWS CloudTrail**.

265. **Scenario: Your Glue job succeeded, DQ Lambda passed, and Gold updated—but QuickSight still shows yesterday's numbers.**
     Check whether QuickSight uses **Direct Query** vs. **SPICE**! If using SPICE, QuickSight only refreshes on its own schedule unless Step Functions triggers `quicksight:CreateIngestion` right after `RunSilverToGoldGlueJob` finishes!

---

### 11.10 HR & Behavioral Questions for CARE Health Insurance Trainee Role (266–280)

266. **Tell me about yourself.**
     *Framework (Past → Present → Future):* "I'm a B.Tech Computer Science student with a strong foundation in Python, SQL, and data analysis using Pandas and NumPy. Over my projects, I've built cloud-deployed applications on AWS and dove deep into AWS Data Engineering—specifically studying and reverse-engineering production-style serverless ETL pipelines using S3, Lambda, Glue PySpark, Step Functions, and Athena. I'm excited about CARE Health Insurance's Trainee role because healthcare and insurance rely heavily on clean, trustworthy data for claims accuracy, fraud prevention, and customer care, and I want to grow my cloud data engineering skills in an enterprise environment."

267. **Why do you want to join CARE Health Insurance Limited?**
     Health insurance sits at a meaningful intersection of large-scale data and real human impact—helping policyholders during medical emergencies through faster cashless approvals while protecting sustainability via fraud detection and actuarial precision. Joining CARE Health Insurance as an AWS Data Engineer Trainee gives me the chance to learn enterprise-grade data governance, compliance, and cloud pipelines from experienced engineers.

268. **Why Data Engineering instead of Software Development or pure Data Science?**
     While I enjoy coding in Python/Java and analyzing data with Pandas, I discovered I love the systems side of data most: making sure messy, multi-format data reliably flows from APIs and databases into clean, fast, well-governed datasets that analysts and ML teams can actually trust. Good Data Engineering is what makes analytics and AI possible.

269. **You mentioned studying an open-source YouTube Data Pipeline—what was YOUR specific contribution vs. the original creator's?**
     *(Honest, confident framing):* "The original pipeline was created by Darshil Parmar on GitHub. I cloned and reverse-engineered every Python, PySpark, IAM, and Step Functions file from first principles to understand Medallion architecture, and I performed a full technical audit—identifying real bugs like a Step Functions-to-Lambda payload mismatch, hardcoded 4-region partition filters, missing Glue Crawler/IAM permissions, and non-idempotent Gold appends, and mapping how those patterns adapt to health insurance datasets."

270. **What was the hardest technical concept you learned while studying this project, and how did you master it?**
     "Understanding Spark's lazy evaluation, shuffles, and why `DynamicFrame` vs. `DataFrame` matters in AWS Glue. Initially I thought PySpark worked just like Pandas in memory. Tracing `bronze_to_silver_statistics.py` and `silver_to_gold_analytics.py` taught me how transformations build a DAG, why `F.broadcast()` avoids shuffling small lookup tables, and how Window functions deduplicate deterministically."

271. **How do you handle being assigned a task using an AWS service you haven't worked with deeply yet (e.g., Redshift or Lake Formation)?**
     "I break it into three steps: first, read official AWS documentation and architecture mental models (how it stores/executes vs. tools I already know like Athena/S3); second, trace small hands-on examples or existing team templates carefully; third, ask targeted, well-researched questions to seniors instead of staying blocked."

272. **Describe a time you found a bug or flaw by reading code carefully rather than trusting documentation.**
     Cite your audit of this repo: "While comparing `README.md` against the code, I caught that `step_functions/pipeline_orchestation.json` invokes `json_to_parquet` without an `s3` key (making it a silent no-op), `bronze_to_silver_statistics.py` filters only 4 of 10 regions, and `scripts/aws_copy.sh` had a bucket typo (`brozne`). It taught me to always verify docs against actual implementation."

273. **How do you prioritize tasks when multiple urgent bugs or deadlines hit at once?**
     Assess impact and blast radius first: in data pipelines, silent data corruption or security/PII leaks take highest priority (halt/quarantine), followed by broken SLA pipelines blocking downstream teams, and then optimization/tech debt—while communicating transparently with stakeholders.

274. **How would you explain "Data Quality" to a non-technical Claims Operations manager?**
     "Imagine processing 10,000 hospital bills where 500 bills are missing patient IDs or show negative rupee amounts. If those enter reports automatically, management makes wrong financial decisions. A Data Quality Gate is an automated inspector that checks completeness and sanity before any report updates—and alerts us immediately if something looks off."

275. **Are you comfortable working with strict data privacy and regulatory compliance (like health records / PII)?**
     Yes—handling customer and medical data is a major responsibility. That means strictly following least-privilege IAM, never downloading production PII onto personal machines, masking/tokenizing identifiers in Silver layers, and keeping encryption and audit trails enabled.

276. **What are your biggest strengths as a fresher/trainee candidate?**
     Strong programming fundamentals across Python and SQL, genuine curiosity (reverse-engineering entire architectures down to IAM JSONs rather than memorizing buzzwords), and clear communication—able to translate technical tradeoffs into business impact.

277. **What is an area where you are currently improving?**
     "Since I'm transitioning from academic projects to enterprise Data Engineering, my hands-on production experience with large-scale Spark cluster tuning, Redshift distribution keys, and Terraform IaC is still growing—which is why I've focused deeply on understanding the internals and why a structured Trainee role is ideal for me."

278. **How do you respond to critical code review feedback from a senior engineer?**
     Welcome it objectively—code reviews catch edge cases early and accelerate learning. I ask clarifying questions if I don't understand the 'why' behind a suggestion, document the takeaway, and apply the pattern consistently afterward.

279. **Where do you see yourself in 2–3 years at CARE Health Insurance?**
     Growing from an AWS Data Engineer Trainee mastering SQL, PySpark, Glue, and Redshift/Athena pipelines into a reliable Data Engineer who owns end-to-end claims/policy data marts, automates Data Quality & CI/CD, and mentors newer trainees.

280. **Do you have any questions for the interviewer?**
     Good questions to ask:
     1. *"What does the data stack look like at CARE Health Insurance today—do teams primarily use Glue/Athena, Redshift, or a mix of batch and streaming?"*
     2. *"What are the biggest data engineering challenges the team is tackling right now—data quality from hospital/TPA feeds, scaling claims analytics, or migrating legacy pipelines?"*
     3. *"What does success look like for an AWS Data Engineer Trainee in the first 3 to 6 months?"*

---

---

## 12. Project Presentation Scripts & Interview Defense (Part 11)

> [!IMPORTANT]
> **Attribution Rule:** Never claim or imply that you built this open-source repository independently. Frame it transparently: you cloned and reverse-engineered Darshil Parmar's open-source AWS YouTube Data Pipeline to master production serverless ETL patterns, and audited the code line-by-line.

### 12.1 30-Second Project Introduction
> "To prepare for cloud data engineering roles, I cloned and thoroughly reverse-engineered an open-source AWS Medallion Data Pipeline—Darshil Parmar's YouTube Trending Data Pipeline. It automates ingesting live YouTube Data API v3 trending video and category feeds across 10 countries into Amazon S3 Bronze, cleanses and deduplicates them in parallel using AWS Glue PySpark and AWS Lambda into Snappy Parquet Silver tables, enforces a Data Quality Gate via Amazon Athena before building three Gold analytics marts, and orchestrates the entire workflow with retries and SNS alerting using AWS Step Functions."

### 12.2 1-Minute Project Explanation
> "The project replaces manual Kaggle CSV downloads with an automated, serverless Medallion architecture on AWS.
>
> First, **AWS Step Functions** triggers an ingestion **Lambda** that fetches the top 50 trending videos and category mappings from **YouTube Data API v3** and lands raw JSON in an **Amazon S3 Bronze** bucket partitioned by `region`, `date`, and `hour`.
>
> Next, Step Functions runs two transformations in parallel into the **Silver** layer: an **AWS Glue PySpark** job that harmonizes both Kaggle CSV and API JSON schemas, cleans nulls, computes `like_ratio` and `engagement_rate`, and deduplicates with Spark Window functions; and a second **Lambda** using **Pandas and AWS Data Wrangler** to flatten category JSONs into Parquet.
>
> Before building analytics, a **Data Quality Lambda** queries Silver via **Amazon Athena** to validate row counts, null percentages, schema, view ranges, and freshness. If checks pass, a second **Glue PySpark** job performs a broadcast join and writes three **Gold** Parquet tables—`trending_analytics`, `channel_analytics`, and `category_analytics`—cataloged in **AWS Glue Data Catalog** for Athena querying, with **SNS** alerts on success or failure."

### 12.3 3-Minute Technical Explanation
> "Let me walk through the technical design layer by layer—along with a few engineering findings I discovered while auditing the code.
>
> **1. Ingestion (Bronze):** `lambdas/youtube_api_integstion/lambda_function.py` uses Python's standard `urllib` and `boto3`—avoiding external dependencies—to pull `/videos` and `/videoCategories` across 10 regions, injects `_pipeline_metadata` for lineage, preserves UTF-8 characters (`ensure_ascii=False`), and writes Hive-partitioned JSON (`region=.../date=.../hour=.../`) to S3 Bronze. Historical Kaggle CSVs can also be backfilled via `scripts/aws_copy.sh`.
>
> **2. Transformation (Silver):** In `step_functions/pipeline_orchestation.json`, a `Parallel` state triggers two workloads:
> - First, `glue_jobs/bronze_to_silver_statistics.py` reads the Bronze Glue Catalog table via `GlueContext` using partition predicate pushdown, converts the `DynamicFrame` to a Spark `DataFrame`, detects whether input came from flat Kaggle CSV or flattened API JSON, casts metrics to `LongType`, parses `yy.dd.MM` dates using `F.to_date`, coalesces nulls to `0`, computes division-by-zero-safe engagement metrics, deduplicates via `Window.partitionBy('video_id', 'region', 'trending_date_parsed').orderBy(_processed_at.desc())`, and writes Snappy Parquet partitioned by `region` while updating the Silver Glue Catalog.
> - Second, `lambdas/json_to_parquet/lambda_function.py` parses nested category JSON with `boto3` and `pd.json_normalize`, deduplicates on `id`, and writes Parquet via `awswrangler` using `mode='overwrite_partitions'` for partition-level idempotency.
>
> **3. Quality Gate & Gold Layer:** `data_quality/dq_lambda.py` runs `awswrangler.athena.read_sql_query(..., ctas_approach=False)` against Silver tables, checking 5 rules (row count >= 10, null % <= 5%, required columns, views <= 50B, freshness < 48h). Step Functions' `Choice` state checks `$.dq_result.Payload.quality_passed`. Only if `true` does `glue_jobs/silver_to_gold_analytics.py` execute via `glue:startJobRun.sync`, applying `F.broadcast()` on the small category lookup table and outputting `trending_analytics`, `channel_analytics` (with `row_number()` regional ranking), and `category_analytics` (with window-based `view_share_pct`).
>
> **4. Code Audit Takeaways:** Reverse-engineering the actual code taught me to verify docs against implementation. For example, I caught that Step Functions invokes `json_to_parquet` without an `s3` event key—making that branch a silent no-op unless triggered by S3 events—that `bronze_to_silver_statistics.py` hardcodes a 4-region predicate filter instead of all 10 regions, and that the IAM JSON templates omit CloudWatch Logs and `s3:DeleteObject` for partition overwrites. Understanding *why* those gaps matter gave me practical production engineering intuition."

### 12.4 Complete Architecture Walkthrough Checklist (Whiteboard Order)
When asked to draw/walk through on a whiteboard, follow this strict left-to-right flow:
1. **Trigger:** EventBridge (`rate(6 hours)`) → Step Functions.
2. **Ingest:** Ingestion Lambda → YouTube API v3 → Bronze S3 (`JSON`) + optional Kaggle CSV backfill.
3. **Cataloging:** Glue Crawler *(missing in repo, needed for Bronze)* → Glue Data Catalog.
4. **Silver Parallel:** Glue PySpark (`clean_statistics`) + Pandas/Wrangler Lambda (`clean_reference_data`) → Snappy Parquet partitioned by `region`.
5. **Gate:** DQ Lambda → Athena SQL → `Choice` state (`true` → Gold, `false` → SNS Alert).
6. **Gold & BI:** Glue PySpark (Broadcast Join + Aggregations) → Gold S3 Parquet → Athena / QuickSight (or Redshift in enterprise).
7. **Cross-Cutting:** IAM Roles, CloudWatch Logs, SNS Alerts.

### 12.5 Concise Pitch for Every AWS Service
- **S3:** Scalable, cheap Medallion storage decoupling storage from compute.
- **Lambda:** Fast, zero-server compute for short I/O tasks (API calls, small JSON flattening, triggering Athena DQ).
- **Glue (PySpark):** Serverless distributed Spark for heavy CSV/JSON schema harmonization, Window dedup, and Gold aggregations.
- **Glue Data Catalog:** Central Hive Metastore mapping S3 Parquet files to queryable schemas/partitions.
- **Athena:** Serverless pay-per-TB SQL over S3 used both by the DQ Lambda and downstream analysts.
- **Step Functions:** Visual state machine handling parallelism, `.sync` Glue waiting, retries with backoff, and Choice gating.
- **EventBridge:** Cron/event trigger automating the state machine.
- **SNS:** Pub/sub failure & completion alerting.
- **CloudWatch & IAM:** Centralized logging/observability and least-privilege security boundaries.

### 12.6 Likely Post-Presentation Interviewer Questions & Strong Answers
1. *"Why didn't you just use Lambda for the Bronze-to-Silver statistics transformation too?"*  
   Kaggle CSVs total ~540 MB across 10 regions (~385k rows) and grow over time. Loading and shuffling multi-hundred-MB datasets across Window deduplication and multi-table Gold aggregations risks hitting Lambda's 15-minute timeout and 10 GB RAM ceiling. Distributed Spark in AWS Glue handles growth horizontally without rewriting code.
2. *"Why Athena for Data Quality instead of checking inside the Glue job itself?"*  
   `bronze_to_silver_statistics.py` *does* log inline null warnings, while `dq_lambda.py` acts as an independent post-write validation across *both* Silver tables (`clean_statistics` AND `clean_reference_data`) via Athena—decoupling quality governance from ETL code and acting as a Step Functions circuit breaker before Gold.
3. *"What would you change first if deploying this for CARE Health Insurance?"*  
   Add SSE-KMS encryption and Silver PII masking/tokenization, fix the `json_to_parquet` payload and full-partition SQL DQ checks (no `LIMIT 10000`), use Apache Iceberg or dynamic partition overwrites for true idempotency, replace plaintext env keys with Secrets Manager, and load Gold marts into Redshift for high-concurrency BI.

### 12.7 Honest Answers for Theoretical vs. Practical Knowledge
- **If asked "Have you deployed and run this exact pipeline on your personal AWS account?"**  
  *"No—I studied and reverse-engineered this open-source codebase locally to avoid spinning up paid Glue/Athena clusters blindly, though I have deployed applications on AWS before and audited every IAM policy, Lambda layer requirement, and Glue parameter in this repo so I know exactly what needs fixing before deployment."*
- **If asked "How much hands-on Redshift or EMR tuning have you done?"**  
  *"At this stage my knowledge of Redshift distribution/sort keys and EMR cluster sizing is conceptual from studying AWS architectures rather than production tuning—but I've mastered the core SQL, Parquet partitioning, and Spark shuffle principles behind them and am eager to get hands-on mentorship as a Trainee."*

---

## 13. Important Revision Notes

- **3 Layers:** Bronze (raw JSON/CSV) → Silver (cleansed Snappy Parquet + derived ratios + dedup) → Gold (`trending_analytics`, `channel_analytics`, `category_analytics`).
- **3 Lambdas:** `youtube_api_integstion` (stdlib `urllib` + `boto3`), `json_to_parquet` (`boto3` + `pd.json_normalize` + `awswrangler`), `dq_lambda` (`awswrangler` + Athena + `pandas`).
- **2 Glue 4.0 PySpark Jobs:** `bronze_to_silver_statistics.py` (schema unification + Window dedup) and `silver_to_gold_analytics.py` (Broadcast Left Join + 3 aggregations).
- **Remember the 5 DQ Checks:** Row count (`>= 10`), Null % (`<= 5.0%`), Schema columns, Value ranges (`0 <= views <= 50B`), Freshness (`< 48h`).
- **Remember PySpark Gold Patterns:** `F.broadcast()`, `Window.partitionBy().orderBy()`, `F.row_number()`, `F.collect_set()`, `F.coalesce()`, `F.to_date(..., "yy.dd.MM")`, `F.when().otherwise()`.
- **Remember Parquet + Snappy:** Columnar storage + column pruning + min/max row-group skipping + fast splittable compression = ~80–95% lower Athena scan cost!

---

## 14. Technical Gaps, Bugs & Production Improvements

Every item below was verified directly in the repository files:

| # | Severity | File & Location | Observed Issue | Concrete Fix |
|---|---|---|---|---|
| 1 | **Critical** | `step_functions/pipeline_orchestation.json` (L53–55) vs `lambdas/json_to_parquet/lambda_function.py` (L93–105) | Step Functions sends `{"triggered_by": "step_functions"}`, but Lambda expects `Records[].s3` or `event["s3"]`—so `TransformReferenceData` silently skips all files (`records = []`). | Pass S3 keys from Ingestion output via Step Functions `Map` state, OR have Lambda list latest Bronze prefix when `triggered_by == "step_functions"`. |
| 2 | **High** | `glue_jobs/bronze_to_silver_statistics.py` (L75) | Hardcodes `predicate = "region in ('ca','gb','us', 'in')"`, dropping `de, fr, jp, kr, mx, ru` (6 of 10 regions!). | Pass `--regions` parameter or remove hardcoded predicate filter. |
| 3 | **High** | Missing from repo (`YouTube Trending Data Pipeline.png` only) | Bronze Glue table `yt_pipeline_bronze_dev.raw_statistics` has no Crawler config or DDL in repo; mixing CSV and multi-line API JSON in one Glue table also conflicts SerDes. | Separate Bronze S3 prefixes (`raw_statistics_csv/` vs `raw_statistics_api/`), add Glue Crawler/DDL IaC, and explode API `items[]`. |
| 4 | **High** | `glue_jobs/bronze_to_silver_statistics.py` (L238–247) & `silver_to_gold_analytics.py` (L140–225) | `sink.writeFrame()` appends Parquet on re-runs without job bookmarks enabled or dynamic partition overwrite—creating duplicate rows in Silver/Gold! | Enable `--job-bookmark-option job-bookmark-enable` for Bronze→Silver, and use `partitionOverwriteMode=dynamic` or **Apache Iceberg** `MERGE`. |
| 5 | **High** | `iam_permission/*.json` | Hardcodes `us-east-1` and `YOUR_ACCOUNT_ID` (Step Functions uses `ap-south-1` & `206986907456`). Missing CloudWatch Logs (`logs:*`), Glue `AWSGlueServiceRole`, Lambda `s3:DeleteObject`, and Athena S3 query results bucket permissions. | Parameterize region/account ID via Terraform/SAM and add missing least-privilege permissions. |
| 6 | **Medium** | `README.md` (L320–331) | Deployment `zip -r function.zip lambda_function.py` lacks `AWSSDKPandas` Lambda Layer instructions—`json_to_parquet` and `dq_lambda` will fail with `ModuleNotFoundError: awswrangler`. | Attach AWS-managed `AWSSDKPandas-Python39` layer in deployment docs/IaC. |
| 7 | **Medium** | `scripts/aws_copy.sh` & `scripts/information.md` | Bucket typo `yt-data-pipeline-brozne-ap-south-1-dev` (`brozne` vs `bronze`), plus `scripts` vs `script` mismatch across `README` and `iam_permission`. | Standardize bucket naming across all scripts, docs, and IAM policies. |
| 8 | **Medium** | `data_quality/dq_lambda.py` (L188, L225–231) | `LIMIT 10000` without `ORDER BY` samples arbitrary rows (unreliable freshness/null checks at scale); also sends duplicate SNS alert alongside Step Functions `NotifyDQFailure`. | Replace `LIMIT 10000` with pushdown SQL aggregate (`COUNT(*)`, `COUNT_IF`, `MAX(_processed_at)`) over 100% of rows; keep SNS alerting in Step Functions only. |
| 9 | **Medium** | `lambdas/youtube_api_integstion/lambda_function.py` (L37, L198–202) | Stores `YOUTUBE_API_KEY` in plaintext env var; returns `statusCode: 200` even if all 10 regions fail (Step Functions doesn't catch total failure). | Fetch API key from AWS Secrets Manager; raise exception or add Step Functions `Choice` check when `len(results["success"]) == 0`. |
| 10 | **Low** | `README.md` (L219) vs `silver_to_gold_analytics.py` (L196); `bronze_to_silver_statistics.py` (L13, L24) | README documents `category` column in `category_analytics` (code writes `category_name` + `category_id`); `bronze_to_silver` docstring claims `region AND date` partitioning and `--silver_path` arg (code partitions by `region` only and ignores `--silver_path`). | Sync README/docstrings with actual schema and code behavior. |
| 11 | **Low** | Repository-wide | No IaC (Terraform/CDK/SAM), no `pytest`/`moto`/PySpark unit tests, no CI/CD workflow, and no QuickSight/EventBridge/Glacier config files. | Add Terraform/SAM templates, `pytest` unit tests, and GitHub Actions CI. |
