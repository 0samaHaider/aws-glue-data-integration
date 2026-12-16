# AWS Glue Data Integration Project
## Technical Documentation

**Project:** Data Integration as a Managed Service: The Case of AWS Glue  
**Cloud Provider:** Amazon Web Services (AWS)  
**AWS Region:** Europe (Stockholm) — `eu-north-1`  
**ETL Technology:** AWS Glue with PySpark  
**Storage:** Amazon S3  
**Metadata Management:** AWS Glue Data Catalog  
**Query Engine:** Amazon Athena  
**Output Format:** Apache Parquet

---

## 1. Project Overview

This project demonstrates a managed data integration pipeline using Amazon Web Services (AWS), with a particular focus on AWS Glue.

The objective is to integrate heterogeneous datasets, perform data cleaning and transformation, enforce data-quality rules, and produce structured outputs suitable for analytical queries.

The implementation uses an e-commerce scenario containing customer, product, and transaction data.

## 2. Dataset Description

Three source datasets were prepared:

| Dataset | Format | Description |
|---|---|---|
| Customers | CSV | Customer identifiers, names, email addresses and countries |
| Products | CSV | Product identifiers, names, categories and prices |
| Transactions | JSON Lines | Transaction identifiers, customer and product references, quantities, dates and amounts |

The datasets intentionally contain data-quality issues, including duplicate customer records, missing values, invalid quantities and references to nonexistent customers or products.

## 3. AWS Architecture and Services

The solution uses the following AWS services:

- **Amazon S3:** Stores raw input datasets and transformed Parquet outputs.
- **AWS Glue Crawlers:** Discover source and curated datasets and infer their schemas.
- **AWS Glue Data Catalog:** Maintains centralized metadata about the datasets.
- **AWS Glue ETL:** Executes PySpark transformations and validation rules.
- **Amazon Athena:** Executes SQL queries against the catalogued Parquet data.
- **Amazon CloudWatch:** Provides job execution logs and monitoring.

## 4. Data Integration Workflow

The implementation follows these stages:

1. Upload CSV and JSON source files into the Amazon S3 raw zone.
2. Run an AWS Glue crawler to discover the source datasets.
3. Register source metadata in the Glue Data Catalog.
4. Execute the PySpark ETL job.
5. Clean and transform customer, product and transaction records.
6. Validate transaction references and business constraints.
7. Separate valid and rejected records.
8. Write both outputs in Apache Parquet format to Amazon S3.
9. Run a second crawler to discover the curated output.
10. Query the registered data using Amazon Athena.

## 5. Data Quality and Transformation Rules

The ETL pipeline implements the following rules:

| Rule | Transformation |
|---|---|
| Customer header handling | Remove the CSV header interpreted as a data row |
| Duplicate customers | Retain one record per customer ID |
| Missing customer email | Normalize empty values to NULL |
| Missing product category | Replace with `Unknown` |
| Duplicate transactions | Remove duplicate transaction IDs |
| Data type conversion | Convert quantity, amount and transaction date |
| Invalid quantity | Reject null or non-positive quantities |
| Invalid amount | Reject null or negative amounts |
| Unknown customer | Reject transactions referencing missing customers |
| Unknown product | Reject transactions referencing missing products |
| Data enrichment | Join transactions with customer and product information |

The pipeline also calculates the expected transaction amount using product price multiplied by quantity. It compares this value with the supplied transaction amount and records the difference.

## 6. Output Data Structure

The ETL pipeline produces two logical outputs:

**Valid transactions:** Enriched transaction records containing customer information, product information and calculated business metrics.

**Rejected transactions:** Records that fail validation, together with a rejection reason explaining the detected issue.

Both outputs are stored as Parquet files under the S3 curated zone:

- `curated/transactions/`
- `curated/rejected/`

A Glue crawler discovers the curated data. The resulting catalog table uses the `partition_0` partition key to distinguish the `transactions` and `rejected` datasets.

## 7. Experimental Results

The ETL job was executed successfully using AWS Glue.

| Metric | Result |
|---|---:|
| Input transactions | 10 |
| Valid transactions | 7 |
| Rejected transactions | 3 |
| Curated records | 7 |
| Valid record percentage | 70% |
| Rejected record percentage | 30% |

The rejected records were:

| Transaction ID | Rejection reason |
|---|---|
| T008 | Unknown customer |
| T009 | Invalid quantity and invalid amount |
| T010 | Unknown product |

The seven valid records were successfully enriched using customer and product information. The calculated amounts matched the supplied transaction amounts for all seven valid records.

## 8. Querying and Validation

Amazon Athena was used to query the curated data through the AWS Glue Data Catalog.

The two logical datasets were queried separately using the partition key:

```sql
SELECT *
FROM ecommerce_data_lake.your_table_name
WHERE partition_0 = 'transactions';
```

```sql
SELECT *
FROM ecommerce_data_lake.your_table_name
WHERE partition_0 = 'rejected';
```

The queries returned seven valid transactions and three rejected transactions, confirming that the output was available for analytical access.

## 9. Conclusion

The practical implementation demonstrates how AWS Glue can support managed data integration through automated metadata discovery, centralized cataloguing, serverless ETL execution and integration with analytical query services.

The experiment successfully integrated heterogeneous CSV and JSON datasets, applied data-quality checks, enriched valid transactions and preserved rejected records for further inspection.

The results illustrate the role of managed data integration services in building a structured and queryable data lake architecture.

## 10. Limitations and Future Improvements

The demonstration uses small, static datasets and a single ETL job. It does not evaluate large-scale performance or production-level concurrency.

Future improvements could include:

- Incremental ingestion and job bookmarks.
- Automated workflow orchestration.
- Schema evolution handling.
- More extensive data-quality metrics.
- Partitioning by transaction date.
- Automated monitoring and alerting.
- Cost and performance benchmarking at larger data volumes.
