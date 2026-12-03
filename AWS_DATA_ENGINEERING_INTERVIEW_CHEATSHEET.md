# AWS Data Engineering Interview Cheatsheet (Last-Minute Revision)

**Target Role:** AWS Data Engineer Trainee — CARE Health Insurance Limited  
**Reference Project:** YouTube Trending Data Pipeline (by Darshil Parmar — reverse-engineered & audited)  
**Companion Full Guide:** [AWS_DATA_ENGINEERING_COMPLETE_STUDY_GUIDE.md](file:///C:/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction/AWS_DATA_ENGINEERING_COMPLETE_STUDY_GUIDE.md)

---

## 1. 30-Second Elevator Pitch (Memorize This Flow)
> *"I reverse-engineered Darshil Parmar's open-source AWS YouTube Trending Data Pipeline—a serverless Medallion (Bronze → Silver → Gold) batch ETL architecture. AWS Step Functions orchestrates a YouTube Data API v3 ingestion Lambda into S3 Bronze, parallel Silver transformations via AWS Glue PySpark and a Pandas/AWS Wrangler Lambda into Snappy Parquet, an Athena-backed Data Quality Gate Lambda, and a second Glue PySpark job producing three Gold analytics tables queried via Athena, with SNS failure/success alerting."*

*(Always attribute the original open-source project to Darshil Parmar; highlight your code audit and insurance domain mapping as your own engineering work!)*

---

## 2. Project Architecture at a Glance

```text
YouTube API v3 / Kaggle CSV ──► S3 Bronze (Raw JSON/CSV, region/date/hour)
                                     │
         ┌───────────────────────────┴───────────────────────────┐ (Step Functions Parallel)
         ▼                                                       ▼
  Glue PySpark (bronze_to_silver_statistics)           Lambda (json_to_parquet)
  • CSV + API schema unification                       • pd.json_normalize(items)
  • yy.dd.MM date parse, coalesce nulls                • drop_duplicates(id)
  • like_ratio, engagement_rate                        • wr.s3.to_parquet
  • Window row_number dedup                              (overwrite_partitions)
         │                                                       │
         └───────────────────────────┬───────────────────────────┘
                                     ▼
                           S3 Silver (Snappy Parquet, region=xx)
                           + Glue Data Catalog (yt_pipeline_silver_dev)
                                     │
                                     ▼
                    Lambda DQ Gate (dq_lambda via Athena)
                    5 Checks: RowCount >= 10 | Null% <= 5% | Schema | Views <= 50B | Freshness < 48h
                                     │
                     ┌───────────────┴───────────────┐
              [quality_passed=true]          [quality_passed=false]
                     ▼                               ▼
     Glue PySpark (silver_to_gold_analytics)     SNS Alert (Halt)
     • Broadcast Left Join (category_lookup)
     • trending_analytics / channel_analytics / category_analytics
                     │
                     ▼
          S3 Gold (Snappy Parquet) + Glue Catalog ──► Amazon Athena / QuickSight
```

---

## 3. File Cheat Table (Know Exact Names & Roles)

| File | Tech | Key Function / Mechanism |
|---|---|---|
| `lambdas/youtube_api_integstion/lambda_function.py` | Python, `urllib`, `boto3` | `fetch_trending_videos`, `fetch_video_categories`, writes raw UTF-8 JSON + `_pipeline_metadata` to Bronze S3. |
| `lambdas/json_to_parquet/lambda_function.py` | `boto3`, `pandas`, `awswrangler` | `pd.json_normalize`, `validate_category_data`, writes `clean_reference_data` via `wr.s3.to_parquet(mode="overwrite_partitions")`. |
| `glue_jobs/bronze_to_silver_statistics.py` | PySpark, `GlueContext` | `push_down_predicate`, dual-schema select, `F.to_date("yy.dd.MM")`, `Window` + `row_number() == 1` dedup, Snappy Parquet. |
| `data_quality/dq_lambda.py` | `awswrangler`, `pandas`, `boto3` | Queries Athena (`ctas_approach=False`, `LIMIT 10000`), runs 5 DQ checks, returns `quality_passed` boolean. |
| `glue_jobs/silver_to_gold_analytics.py` | PySpark, `GlueContext` | `F.broadcast(category_lookup)` left join, `trending_analytics`, `channel_analytics` (`rank_in_region`), `category_analytics` (`view_share_pct`). |
| `step_functions/pipeline_orchestation.json` | ASL JSON | `Ingest` → `Wait(10s)` → `Parallel` → `DQ` → `Choice` → `Gold` (`glue:startJobRun.sync`) → `SNS`. |
| `iam_permission/*.json` | IAM JSON | Template policies for Glue, Lambda, Step Functions (`us-east-1` placeholders). |
| `scripts/aws_copy.sh` | Bash CLI | Uploads 10 Kaggle CSVs + 10 category JSONs to Bronze S3. |

---

## 4. High-Impact Audit Findings (Shows Senior-Level Code Reading!)
Mention 2–3 of these when asked *"What would you improve in this pipeline?"*:
1. **Broken Step Functions → `json_to_parquet` Payload:** Step Functions passes `{"triggered_by": "step_functions"}`, but `json_to_parquet` expects `Records[].s3` or `event["s3"]`—so that branch silently does 0 work unless triggered by S3 events.
2. **Hardcoded 4-Region Filter:** `bronze_to_silver_statistics.py` line 75 sets `predicate = "region in ('ca','gb','us', 'in')"`, dropping 6 of the 10 ingested regions!
3. **Missing Bronze Catalog Setup & IaC:** No Glue Crawler/DDL script exists in the repo to create `yt_pipeline_bronze_dev.raw_statistics`, and mixing CSV + multi-line API JSON in one Glue table causes SerDe conflicts.
4. **IAM & Packaging Gaps:** `iam_permission/*.json` use `us-east-1` / `YOUR_ACCOUNT_ID` instead of `ap-south-1`, omit CloudWatch `logs:*`, `AWSGlueServiceRole`, `s3:DeleteObject` (needed for `overwrite_partitions`), and Athena results bucket permissions; `README` omits the `AWSSDKPandas` Lambda Layer needed by `awswrangler`.
5. **Non-Idempotent Glue Writes & Plaintext Secret:** Glue jobs append Parquet on re-runs without job bookmarks or Iceberg/dynamic overwrite; `YOUTUBE_API_KEY` is in plaintext env vars instead of Secrets Manager.
6. **Bucket Typo & Minor Doc Drift:** `aws_copy.sh` & `information.md` spell `brozne`; `README` lists `category` while Gold code writes `category_name`.

---

## 5. AWS Services Rapid-Fire Summary

| Service | One-Line Purpose | Billing / Key Limit |
|---|---|---|
| **Amazon S3** | Durable (11-9s) object data lake (Bronze/Silver/Gold) | Per GB stored + requests; strong read-after-write consistency |
| **AWS Lambda** | Serverless micro-compute for APIs, small JSON, DQ trigger | **15 min max**, 10 GB RAM, cold starts, `AWSSDKPandas` layer for Pandas |
| **AWS Glue (ETL)** | Serverless PySpark (`G.1X` = 4 vCPU/16 GB, `G.2X` = 8 vCPU/32 GB) | Per DPU-hour (1-min min); `enableUpdateCatalog=True` updates Catalog |
| **Glue Data Catalog** | Hive-compatible metadata store (DBs, tables, S3 locations, partitions) | First 1M objects/requests free |
| **Amazon Athena** | Serverless Trino/Presto SQL directly on S3 via Glue Catalog | **$5 / TB scanned** → Parquet + Snappy + partitioning cuts cost 80–95% |
| **AWS Step Functions** | ASL state machine (`Parallel`, `Choice`, `Retry`, `Catch`, `.sync`) | Per state transition (Standard); **256 KB** payload limit |
| **Amazon EventBridge** | Cron/rate scheduler (`rate(6 hours)`) & event router | Min schedule interval 1 minute |
| **Amazon SNS** | Pub/sub alerts (Email/SMS/Slack webhook) | 100-char Subject limit |
| **Amazon CloudWatch** | Logs (`/aws/lambda/...`, `/aws-glue/...`), metrics, alarms | Per GB ingested |
| **AWS IAM** | Roles (Trust + Permissions policies), least privilege | Free; remember both `bucket` and `bucket/*` ARNs! |
| **Amazon Redshift** *(Related)* | MPP columnar warehouse for high-concurrency BI dashboards | Node/RPU-hr; `COPY` from Gold S3, `DISTKEY` / `SORTKEY` |
| **Amazon EMR** *(Related)* | Managed Spark/Flink/Trino on EC2/Spot/Serverless | Best for >TB scale, Spot savings, custom frameworks |

---

## 6. PySpark & SQL Must-Know Snippets

### PySpark Patterns
- **Lazy Evaluation:** `select`, `filter`, `withColumn`, `groupBy`, `join` build a DAG; `count()`, `writeFrame()` trigger execution.
- **Broadcast Join:** `stats_df.join(F.broadcast(small_df), on="category_id", how="left")` — avoids shuffling the big table.
- **Deterministic Dedup:**
  ```python
  w = Window.partitionBy("video_id", "region", "trending_date_parsed").orderBy(F.col("_processed_at").desc())
  df = df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
  ```
- **Share of Total Window:** `F.col("total_views") / F.sum("total_views").over(Window.partitionBy("region", "trending_date_parsed")) * 100`
- **Null-safe & Zero-safe:** `F.coalesce(F.col("views"), F.lit(0))` and `F.when(F.col("views") > 0, ...).otherwise(0.0)`
- **`repartition(n)` vs `coalesce(n)`:** `repartition` = full shuffle (scale up/down evenly); `coalesce` = merge without full shuffle (reduce files only).

### SQL Execution Order & Traps
- **Order:** `FROM/JOIN` → `WHERE` → `GROUP BY` → `HAVING` → `SELECT` / `WINDOW` → `DISTINCT` → `ORDER BY` → `LIMIT`.
- **Ranking Tie-Breaker:** `ROW_NUMBER` (`1,2,3`), `RANK` (`1,1,3`), `DENSE_RANK` (`1,1,2`).
- **Null Traps:** Never `= NULL` (use `IS NULL`); never `NOT IN` on nullable subquery (use `NOT EXISTS`); guard division with `NULLIF(denom, 0)`.

---

## 7. CARE Health Insurance Mapping (Hypothetical Interview Bridge)

When asked *"How would you apply this at CARE Health Insurance?"* (clearly state it is a **hypothetical** design):
- **Bronze (S3 + SSE-KMS):** Raw Policy Admin extracts, Payment Gateway webhooks, Hospital Cashless & TPA Claim feeds (`CSV/JSON/XML`), Provider Directories.
- **Silver (Glue PySpark + Lake Formation):** Mask/tokenize PII/PHI (`Aadhaar`, `PAN`, `phone`), harmonize multi-TPA schemas, broadcast-join `ICD-10` & `dim_hospital`, Window-deduplicate claim status updates (`Pre-Auth → Settled`).
- **DQ Gate (Full-Partition SQL + Quarantine):** Check 0% null `claim_id`/`policy_id`, `settled_amount <= billed_amount`, `discharge >= admission`, premium reconciliation within 0.01%—quarantine invalid rows + alert via SNS.
- **Gold + BI (`S3 → Redshift / Athena → QuickSight/Power BI`):** Star Schema marts (`fact_claims`, `dim_policy`, `dim_hospital`) tracking **Incurred Claims Ratio (ICR)**, **Cashless Settlement TAT**, **Fraud Risk Flags** (upcoding/duplicate bills), and **Policyholder Renewal Retention Cohorts**.

---

## 8. Top 10 Rapid-Fire Answers

1. **Parquet vs. CSV?** Columnar binary vs row text; Parquet enables column pruning + min/max skipping + Snappy compression = massive Athena speed & cost savings.
2. **ETL vs. ELT?** Transform before load (ETL) vs load raw first then transform in warehouse (ELT). Medallion lakes blend both.
3. **DynamicFrame vs. DataFrame?** `DynamicFrame` handles messy JSON & Glue Catalog sinks/bookmarks; `DataFrame` enables Catalyst optimization & Window functions.
4. **Small Files Problem?** Too many KB files hurt S3 `LIST`/open latency. Fix via `coalesce`, dynamic partition sizing, or Iceberg compaction.
5. **Idempotency?** Re-running yields identical state with no duplicates (`overwrite_partitions` / `MERGE INTO` / Job Bookmarks).
6. **SCD Type 1 vs. Type 2?** Type 1 overwrites; Type 2 keeps full historical versions (`effective_from/to`, `is_current`)—essential for policy & hospital tariff history.
7. **Star vs. Snowflake Schema?** Star = denormalized dimensions (1 join, fast BI); Snowflake = normalized sub-dimensions (less storage, more joins).
8. **Athena vs. Redshift?** Athena = serverless pay-per-TB SQL over S3 (ad-hoc, DQ, variable traffic); Redshift = MPP warehouse for high-concurrency enterprise BI dashboards.
9. **How to avoid Spark OOM?** Remove `collect()`/`broadcast()` on big tables, filter/prune early, enable AQE skew handling, scale `G.1X` → `G.2X`.
10. **Honest Gaps Answer?** *"I haven't tuned production Redshift or EMR clusters yet, so those parts are conceptual—but I've studied the underlying columnar storage, distribution, and Spark shuffle internals and audited real AWS IAM/Glue/Step Functions code end-to-end."*
