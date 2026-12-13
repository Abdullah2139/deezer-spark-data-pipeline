# Deezer Spark Data Pipeline (AWS Glue, PySpark & Snowflake)

An end-to-end, event-driven data engineering pipeline that extracts daily music playlist and chart data from the **Deezer API**, transforms nested JSON at scale using **Apache Spark (PySpark) on AWS Glue**, and auto-ingests structured data into **Snowflake** via **Snowpipe** for **Power BI** analytics.

---

## Architecture

![Deezer Spark ETL Architecture](project_architecture.jpeg)

### Pipeline Workflow (`Extract → Transform → Load`)

1. **Extract (Serverless Ingestion)**
   * **Amazon CloudWatch** triggers an **AWS Lambda** function on a daily schedule.
   * **AWS Lambda (Python)** queries the **Deezer API**, retrieves playlist/track payloads, and stores raw JSON files in **Amazon S3** (`raw_data/to_processed/`).
2. **Transform (Distributed Processing)**
   * An **S3 Object Put Trigger** detects newly landed raw JSON files and invokes an **AWS Glue** job.
   * **AWS Glue (PySpark)** flattens and normalizes the nested JSON structure in parallel into three relational tables (`albums`, `artists`, and `songs`), deduplicates records, and writes clean CSV outputs to **Amazon S3** (`transformed_data/`).
3. **Load & Analytics (Continuous Warehousing)**
   * **Snowpipe** (`AUTO_INGEST = TRUE`) automatically detects new CSV files in S3 via event notifications and loads them into **Snowflake** tables.
   * **Power BI** connects directly to Snowflake to power interactive reporting dashboards.

---

## Tech Stack

* **Data Source:** Deezer Public REST API
* **Cloud & Orchestration:** AWS Lambda, Amazon S3, Amazon CloudWatch, AWS Event/S3 Triggers
* **Big Data Processing:** AWS Glue, Apache Spark (PySpark)
* **Data Warehouse & Ingestion:** Snowflake, Snowpipe
* **BI & Visualization:** Power BI
* **Languages:** Python 3, SQL

---

## Data Model

The PySpark transformation splits raw nested Deezer API responses into three analytics-ready entities:

| Table | Key Attributes | Description |
| :--- | :--- | :--- |
| **`albums`** | `album_id`, `album_name`, `release_date`, `total_tracks`, `cover_url` | Deduplicated album metadata extracted from track objects |
| **`artists`** | `artist_id`, `artist_name`, `artist_url`, `picture_url` | Deduplicated artist details associated with each track |
| **`songs`** | `song_id`, `song_name`, `duration_sec`, `rank`, `song_added`, `album_id`, `artist_id` | Fact table linking tracks to their respective albums and primary artists |

---

## Project Structure

```text
deezer-spark-data-pipeline/
├── lambda_extract/
│   └── deezer_extract_lambda.py      # AWS Lambda script to fetch Deezer API JSON to S3
├── glue_transform/
│   └── deezer_spark_transform.py     # AWS Glue PySpark job to flatten JSON & output CSVs
├── snowflake/
│   └── snowpipe_setup.sql            # Storage integration, stages, tables, and Snowpipe DDL
├── project_architecture.jpeg         # End-to-end architecture diagram
└── README.md
```

---

## Pipeline Stages in Detail

### 1. Extraction (`AWS Lambda + CloudWatch`)
* Uses Python `requests` to call the Deezer API (`https://api.deezer.com/playlist/{playlist_id}`) without requiring complex OAuth handshakes.
* Writes timestamped raw payloads (`deezer_raw_YYYY-MM-DD.json`) into `s3://<bucket-name>/raw_data/to_processed/`.
* Scheduled via **Amazon CloudWatch Events / EventBridge** to run automatically every 24 hours.

### 2. Transformation (`AWS Glue + PySpark`)
* Reads raw JSON files from S3 into a Glue `DynamicFrame` / Spark `DataFrame`.
* Uses PySpark SQL functions (`explode`, `col`, `to_date`, `drop_duplicates`) to parse nested track arrays into normalized `album_df`, `artist_df`, and `song_df` DataFrames.
* Writes partitioned, timestamped CSV outputs to:
  * `s3://<bucket-name>/transformed_data/album/`
  * `s3://<bucket-name>/transformed_data/artist/`
  * `s3://<bucket-name>/transformed_data/songs/`

### 3. Automated Loading (`Snowpipe + Snowflake`)
* Configures an AWS IAM Role and Snowflake `STORAGE INTEGRATION` for secure S3 read access.
* Defines external stages pointing to each `transformed_data/` prefix and CSV `FILE FORMAT` objects.
* Uses `Snowpipe` with S3 event notifications so new transformed files appear in Snowflake within seconds of Glue job completion.

---

## Why Spark on AWS Glue?

While lightweight Python scripts on AWS Lambda work well for small payloads, running **PySpark on AWS Glue** provides:
* **Horizontal Scalability:** Distributes JSON explosion and deduplication across worker nodes when ingesting large playlists, multi-region charts, or historical backfills.
* **No Memory Bottlenecks:** Eliminates AWS Lambda's 10 GB memory and 15-minute execution ceiling.
* **Production Readiness:** Seamless schema handling and native integration with S3 and Snowflake.

---

## Setup & Deployment

1. **S3 Bucket Setup:** Create an S3 bucket with `raw_data/to_processed/` and `transformed_data/{album,artist,songs}/` prefixes.
2. **Deploy Extraction Lambda:** Package `deezer_extract_lambda.py` with the `requests` layer, attach an IAM role with `s3:PutObject` permissions, and add a daily CloudWatch schedule trigger.
3. **Configure AWS Glue Job:** Upload `deezer_spark_transform.py` to AWS Glue (Glue 4.0 / Spark 3.3+), assign S3 read/write IAM permissions, and configure an S3 event trigger on `raw_data/to_processed/`.
4. **Initialize Snowflake & Snowpipe:** Execute `snowflake/snowpipe_setup.sql` to create target tables, stages, and pipes, then copy the Snowpipe SQS ARN into your S3 bucket's event notifications.
5. **Connect Power BI:** Connect Power BI Desktop to your Snowflake warehouse to visualize top artists, track popularity rankings, and release trends.
