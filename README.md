 Project: Real-Time and Batch Data Pipeline for E-Commerce Analytics

 Overview
This project simulates a scalable, production-grade data engineering solution built for a fast-growing e-commerce company handling millions of transactions and user events daily. It combines batch processing, real-time streaming, and cloud-based data lake architecture using Spark, Hive, Kafka, Airflow, and AWS services.

 Objectives

- Handle both real-time (user behavior) and batch (sales) datasets
- Ensure highly available, fault-tolerant, and performance-optimized pipelines
- Provide a reporting-ready data lake structure for BI/analytics teams
- Optimize compute, storage, and pipeline latency using proven techniques

 Tools & Technologies

- Ingestion: MySQL, Kafka, Sqoop
- Processing: Apache Spark (Scala), Spark Streaming
- Storage: Hive (ORC, Parquet), AWS S3
- Orchestration: Apache Airflow
- Querying: AWS Athena
- Formats: JSON, AVRO, ORC, Parquet
- Languages: Scala, Python, SQL

 Architecture

        [MySQL]                          [Kafka (User Logs)]
           |                                    |
    [Sqoop Incremental Load]          [Spark Streaming Job]
           |                                    |
     [Hive (Staging Layer)]       [Hive (Realtime Layer - Clicks)]
           |                                    |
           +----------> [Spark Transformations & Aggregations] <---------+
                                        |
                                [Hive (Processed Layer)]
                                        |
                                   [S3 Data Lake]
                                        |
                                 [Athena Reporting]


Key Features
- Hybrid pipeline: Batch jobs run every 6 hours; streaming latency is under 10 seconds.
- Data cleansing & enrichment: Standardized product categories, fixed nulls, deduplication.
- Custom UDFs: For price normalization, user agent parsing, and conversion rate calculations.
- Schema evolution: Enabled AVRO for Hive managed tables.

Optimization Techniques

| Component     | Technique                                                         | Result                            |
|---------------|-------------------------------------------------------------------|-----------------------------------|
| Spark         | Broadcast joins, filter pushdown, repartitioning, caching        | 45% improvement in ETL time       |
| Hive          | Partition pruning, bucketing, vectorized queries                 | 60% faster data access            |
| Storage       | Parquet + Snappy compression, S3 tiering                         | 50% cost reduction on storage     |
| Airflow       | Retry policies, alerting, dependency sensors                     | 90% fewer manual interventions    |
| Kafka/Spark   | Checkpointing, watermarking, stateful aggregations               | Stream stability under load       |

 Real-World Challenges & Solutions

| Problem Faced                                                     | Solution Implemented                                              |
|------------------------------------------------------------------|------------------------------------------------------------------|
| Sqoop failure due to schema mismatch                             | Used AVRO + schema evolution in Hive                              |
| Spark job crashing on large joins                                | Used broadcast joins + partitioned inputs                         |
| Athena queries too slow on S3 logs                               | Applied partitioning + converted to Parquet                       |
| DAGs skipped due to misconfigured task dependencies              | Refactored DAGs and added sensor-based task wait conditions       |
| Kafka message loss in peak hours                                 | Increased Kafka partition count and tuned Spark streaming batch   |

Sample Query (Athena)

SQL

 Top 5 products with highest cart abandonment rate last 30 days

SELECT product_id,
       COUNT(DISTINCT session_id) AS views,
       SUM(CASE WHEN action = 'checkout' THEN 1 ELSE 0 END) AS checkouts,
       (1 - SUM(CASE WHEN action = 'checkout' THEN 1 ELSE 0 END) / COUNT(*)) AS abandonment_rate
FROM user_events
WHERE event_date BETWEEN date_sub(current_date, 30) AND current_date
GROUP BY product_id
ORDER BY abandonment_rate DESC
LIMIT 5;

Daily active users (DAU) in the past 14 days

SELECT event_date,
       COUNT(DISTINCT user_id) AS active_users
FROM user_events
WHERE event_date BETWEEN date_sub(current_date, 14) AND current_date
GROUP BY event_date
ORDER BY event_date;

Conversion rate by traffic source in the last 30 days

SELECT traffic_source,
       COUNT(DISTINCT session_id) AS sessions,
       SUM(CASE WHEN action = 'purchase' THEN 1 ELSE 0 END) AS purchases,
       (SUM(CASE WHEN action = 'purchase' THEN 1 ELSE 0 END) * 1.0) / COUNT(DISTINCT session_id) AS conversion_rate
FROM user_events
WHERE event_date BETWEEN date_sub(current_date, 30) AND current_date
GROUP BY traffic_source
ORDER BY conversion_rate DESC;


Outcomes & Impact 

- Enabled near real-time dashboards for marketing and sales
- Reduced batch ETL job run time from 50 min to 25 min with Spark optimization
- Replaced manual monitoring with automated alerts and retries
- Built a fully queryable data lake used by BI team for campaign and churn analysis
 