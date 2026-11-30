DATA ENGINEERING PORTFOLIO PROJECT REPORT

**AWS MEDALLION ARCHITECTURE FOR HEALTHCARE ENTERPRISE**

An end-to-end cloud data pipeline leveraging Amazon S3, AWS Glue PySpark, Delta Lake ACID transactions, Amazon Redshift Serverless Star-Schema Upserts, AWS Lambda, and Amazon EventBridge.

<img width="1376" height="768" alt="AWS Medallion Architecture for a Healthcare Enterprise" src="https://github.com/user-attachments/assets/c10ec944-b757-4c09-b5b0-290eeb672dad" />


**Executive Summary & Domain Architecture**

This project implements a robust, production-ready Medallion Architecture (Bronze → Silver → Gold) on the AWS Platform for a global healthcare organization operating multiple branches worldwide. The pipeline ingests eight operational datasets from source system CSV files, converts them into ACID-compliant Delta Lake tables in the Bronze layer, applies rigorous cleansing, transformation, and idempotent MERGE upserts into Amazon Redshift Serverless in the Silver layer, and automates daily stakeholder business report exports to Amazon S3 in the Gold layer using lambda event bridge schedule.

**Core Technical Terminology & Concepts**

**Medallion Architecture:** A data lakehouse design pattern organizing data into progressive refinement layers—Bronze ACID Delta storage (raw/ingested with technical metadata), Silver- structured relational loading (cleansed, conformed, deduplicated, Null handling, upserted), and Gold (aggregated business-ready automated deliverables).
	
**ACID & Delta Lake:** Atomicity, Consistency, Isolation, and Durability guarantees backed by a transaction log (_delta_log), enabling safe append operations, schema evolution (mergeSchema), and reliable incremental watermarking on object storage.

**Incremental Load & Watermarking:** Processing only new or modified records since the last successful execution using AWS Glue Job Bookmarks (transformation_ctx + job-bookmark-enable) alongside an explicit Delta watermark table (s3://jobwatermark/) tracking ingested_at timestamps.

**Robust Data Quality Tagging (isnullcol):** Implements multi-tiered data validation in Spark. Categorizes rows into 'NoNull' (clean), 'KeyColumnNull' (critical business key missing), and 'NullCol' (non-key attribute missing), providing complete visibility into landing data health without rejecting records abruptly.

**Star Schema (Logical Dimensional Model):** Organizes analytical tables into operational Fact tables (appointments, billings—capturing healthcare events and revenue metrics) connected to Dimension / Entity tables (branches, doctors, labreports, patients, prescriptions, surgeries). Primary and foreign keys are logically defined and enforced via ETL merge keys without DDL enforcement penalties.

**Staging + MERGE INTO (Upsert Pattern):** Bypasses slow row-by-row JDBC inserts by writing DynamicFrames into temporary Redshift tables (stg_*) via S3 (redshift_tmp_dir / COPY), triggering Redshift's high-speed parallel COPY command into staging tables (stg_*) and performing set-based MERGE INTO atomic operations (WHEN MATCHED THEN UPDATE) and insert new ones (WHEN NOT MATCHED THEN INSERT).
	
**Private VPC Networking:** Routing AWS Glue connections and Lambda execution inside a private Amazon Virtual Private Cloud (VPC) across private subnets and Security Groups, ensuring database and internal data lake traffic remains isolated on AWS's private network.
	
**Decoupled Parameterization & Orchestration:** Fully decouples environment variables, S3 bucket names, and database connection strings using AWS SAM templates and Glue Job parameters across 36 workflow properties.

**Pipeline Architecture & Execution Flow**

The end-to-end execution flow moves data across four main operational stages:

**1. Source Landing (S3):** 8 department CSV folders placed under s3://clientsourcedata/ (appointments, billing, branches, doctors, labreports, patients, prescriptions, surgeries).

**2. Bronze Layer Execution (Bronze.py):** AWS Glue reads CSV feeds using Glue DynamicFrames with recurse=True and attachFilename='full_path'. Generates technical metadata (Source_file_name, ingested_at=current_timestamp()), standardizes column headers using regex, appends records to Delta Lake tables at s3://extractjobbronzebucket/<dept>bronze/ with mergeSchema=true.

**3. Workflow Orchestration (daily_report_pipeline):** AWS Glue Workflow triggers daily_run -> executes Bronze job -> checks silver_layer_run condition (ALL succeeded) -> executes silver job. Centralizes 36 job execution parameters across source, bronze, watermark, temp, and Delta configurations.


<img width="932" height="209" alt="image" src="https://github.com/user-attachments/assets/7596380f-7717-473b-b400-a1544596378f" />



**4. Silver Layer Load (silver.py & db_table.sql):** AWS Glue reads Bronze Delta files incrementally (ingested_at >= entity_watermark_ts), deduplicates on entity business keys, standardizes text casing (upper, initcap), parses dates (try_to_date M/d/yyyy), casts data types, and normalizes sentinel null strings ('NULL', 'N/A', '-', ''). Tags records in isnullcol ('NoNull', 'KeyColumnNull', 'NullCol'). Writes via DynamicFrames JDBC staging (redshift_tmp_dir) into dbschema.stg_* tables, executes atomic SQL MERGE INTO statements into Redshift main tables, and updates Silver watermarks.

**5. Gold Layer Daily Reporting (lambda_function.py):** Amazon EventBridge triggers AWS Lambda (Python 3.12, 512 MB RAM, VPC subnets/Security Group) daily at 09:00 UTC (cron(09 * ? *)). Lambda executes a Redshift SQL query over appointments and billings for yesterday's business (CURRENT_DATE - 1) calculating total patient visits, top common diagnosis via RANK(), and total revenue. Generates a single CSV exported to s3://businessdailyreports/ via awswrangler.

<img width="975" height="437" alt="image" src="https://github.com/user-attachments/assets/d8939724-ee42-4504-8f60-0dc72b23b85c" />

**S3 Folder Structure & IAM Role Configuration**

**1. Amazon S3 Folder Structure**

The pipeline organizes data across five Amazon S3 buckets covering raw CSV landing feeds, Bronze Delta tables, incremental watermark tracking, Redshift temporary staging buffers, and Gold business reports.


s3://clientsourcedata/                       #Source CSV landing bucket (8 department folders)
├── appointments/
│   └── year=2026/
│       └── month=11/
│           ├── day=dd/
│           └── day=dd/
├── billing/
├── branches/
├── doctors/
├── labreports/
├── patients/
├── prescriptions/
└── surgeries/

s3://extractjobbronzebucket/                    #Bronze Delta Lake bucket (8 entity folders)
├── appointmentsbronze/
├── billingbronze/
├── branchesbronze/
├── doctorsbronze/
├── labreportsbronze/
├── patientsbronze/
├── prescriptionsbronze/
└── surgeriesbronze/

s3://jobwatermark/                        #Bronze & Silver incremental watermark (Delta table)
├── _delta_log/
└── part-00000-...-.snappy.parquet

s3://s3tempdir/                  #Temporary S3 staging folders for Redshift JDBC/COPY writes
├── apptempdir/
├── billtempdir/
├── branchtempdir/
├── docttempdir/
├── labtempdir/
├── pattempdir/
├── presctempdir/
└── surtempdir/

s3://businessdailyreports/                          # Gold reporting output bucket
└── daily_report_yyyy-mm-dd hh:mm:ss.000000.csv


**Bucket & Partition Summary**

Each S3 bucket serves a distinct operational stage in the medallion pipeline:

•	clientsourcedata: Holds 8 department prefixes (appointments/, billing/, branches/, doctors/, labreports/, patients/, prescriptions/, surgeries/), including partitioned date folders such as appointments/year=2026/month=11/day=dd and day=dd/.

•	extractjobbronzebucket: Stores the 8 Bronze Delta destinations (appointmentsbronze/, billingbronze/, branchesbronze/, doctorsbronze/, labreportsbronze/, patientsbronze/, prescriptionsbronze/, surgeriesbronze/).

•	jobwatermark: Stores the Delta Lake watermark table (_delta_log/ and Parquet data files) tracking incremental timestamps across the pipeline.

•	s3tempdir: Contains 8 temporary staging folders (apptempdir/, billtempdir/, branchtempdir/, docttempdir/, labtempdir/, pattempdir/, presctempdir/, surtempdir/) used during Redshift writes.

•	businessdailyreports: Stores generated daily report CSV exports such as daily_report_2026-MM-dd hh:mm:ss.000000.csv.

