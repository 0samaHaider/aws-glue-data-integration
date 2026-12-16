# Data Integration as a Managed Service: The Case of AWS Glue

## Project Overview

This project demonstrates a cloud-based data integration pipeline using Amazon Web Services (AWS), focusing on AWS Glue as a managed ETL service.

An e-commerce scenario is used to integrate heterogeneous CSV and JSON datasets, apply data cleaning and validation, enrich transaction records, and generate analytical outputs stored in Apache Parquet format.

The resulting datasets are queryable through Amazon Athena.

## Objectives

- Demonstrate managed data integration using AWS Glue.
- Explore automated schema discovery using Glue Crawlers.
- Use AWS Glue Data Catalog for centralized metadata management.
- Implement ETL transformations using PySpark.
- Apply data-quality and referential-integrity checks.
- Separate valid and rejected records.
- Store analytical outputs in Parquet format.
- Validate the results using Amazon Athena.

## Architecture

The project follows this workflow:

1. Source datasets are uploaded to Amazon S3.
2. AWS Glue Crawler discovers the source schemas.
3. AWS Glue Data Catalog stores the metadata.
4. AWS Glue ETL executes the PySpark transformation pipeline.
5. Data-quality rules separate valid and rejected transactions.
6. Both outputs are stored in Amazon S3 as Parquet files.
7. A second Glue Crawler discovers the curated outputs.
8. Amazon Athena queries the registered datasets.

See [architecture/architecture_diagram.md](architecture/architecture_diagram.md) for the architecture diagram.

## Technologies and AWS Services

| Technology / Service | Purpose |
|---|---|
| Amazon S3 | Raw and curated data storage |
| AWS Glue | Managed ETL execution |
| AWS Glue Crawlers | Schema discovery |
| AWS Glue Data Catalog | Metadata management |
| PySpark | Data transformation |
| Apache Parquet | Columnar output format |
| Amazon Athena | SQL querying |
| Amazon CloudWatch | Execution monitoring |

**AWS Region:** Europe (Stockholm) — `eu-north-1`

## Dataset Description

The project uses three source datasets:

| Dataset | Format | Description |
|---|---|---|
| Customers | CSV | Customer details |
| Products | CSV | Product information and prices |
| Transactions | JSON Lines | E-commerce transaction records |

The sample data intentionally includes data-quality issues to demonstrate the ETL validation process.

## Project Structure

```text
aws-glue-data-integration/
│
├── data/
│   ├── raw/
│   │   ├── customers.csv
│   │   ├── products.csv
│   │   └── transactions.json
│   │
│   └── curated/
│       ├── transactions/
│       └── rejected/
│
├── scripts/
│   └── glue_etl_job.py
│
├── architecture/
│   └── architecture_diagram.md
│
├── documentation/
│   └── technical_documentation.md
│
├── screenshots/
│   └── AWS implementation screenshots
│
└── README.md
```

## ETL Implementation

The PySpark ETL pipeline performs the following operations:

1. Reads customer, product and transaction datasets from the AWS Glue Data Catalog.
2. Removes duplicate customer and transaction records.
3. Handles missing values.
4. Converts data into appropriate types.
5. Checks customer and product references.
6. Validates transaction quantities and amounts.
7. Separates valid and rejected transactions.
8. Enriches valid transactions with customer and product details.
9. Calculates expected transaction amounts and differences.
10. Writes both outputs to Amazon S3 in Parquet format.

### Data Quality Rules

| Validation | Expected behaviour |
|---|---|
| Duplicate customer IDs | Remove duplicates |
| Missing customer email | Preserve as NULL |
| Missing product category | Replace with `Unknown` |
| Invalid quantity | Reject transaction |
| Negative amount | Reject transaction |
| Unknown customer | Reject transaction |
| Unknown product | Reject transaction |

## Output Datasets

The pipeline generates two logical outputs:

- **Transactions:** Valid and enriched transaction records.
- **Rejected:** Records that fail validation, with rejection reasons.

Both are stored in Amazon S3:

```text
curated/
├── transactions/
└── rejected/
```

The curated datasets are stored in Parquet format and registered in the Glue Data Catalog.

## Experimental Results

The ETL pipeline was successfully executed using AWS Glue.

| Metric | Result |
|---|---:|
| Input transactions | 10 |
| Valid transactions | 7 |
| Rejected transactions | 3 |
| Valid percentage | 70% |
| Rejected percentage | 30% |

### Rejected Transactions

| Transaction ID | Reason |
|---|---|
| T008 | Unknown customer |
| T009 | Invalid quantity and amount |
| T010 | Unknown product |

All seven valid transactions were enriched successfully. The calculated amounts matched the supplied transaction amounts.

## Athena SQL Queries

The curated table can be queried through Amazon Athena.

**Retrieve valid transactions:**

```sql
SELECT *
FROM ecommerce_data_lake.curated
WHERE partition_0 = 'transactions';
```

**Retrieve rejected transactions:**

```sql
SELECT *
FROM ecommerce_data_lake.curated
WHERE partition_0 = 'rejected';
```

Replace `curated` with the actual table name registered in the Glue Data Catalog.

## Documentation and Evidence

Additional project materials are available in:

- `architecture/` — Architecture diagram.
- `documentation/` — Detailed technical documentation.
- `screenshots/` — Evidence of AWS configuration, ETL execution and Athena validation.

## Limitations and Future Improvements

The current implementation uses a small static dataset for demonstration purposes.

Potential improvements include:

- Incremental data processing.
- Automated workflow orchestration.
- Schema evolution management.
- Additional data-quality checks.
- Date-based partitioning.
- Large-scale performance benchmarking.
- Cost optimisation and monitoring.

## Conclusion

This project demonstrates the capabilities of AWS Glue as a managed data integration service.

It combines metadata discovery, centralized cataloguing, PySpark-based ETL processing, data-quality validation, Parquet storage and SQL analytics into a practical e-commerce data integration pipeline.
