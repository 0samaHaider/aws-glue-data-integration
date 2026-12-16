
import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType


# ==================================================
# 1. CONFIGURATION
# ==================================================

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

DATABASE = "ecommerce_data_lake"

BUCKET = "aws-glue-data-integration-2026-xxxx"

CURATED_PATH = f"s3://{BUCKET}/curated/transactions/"
REJECTED_PATH = f"s3://{BUCKET}/curated/rejected/"


# ==================================================
# 2. INITIALISE GLUE JOB
# ==================================================

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

logger = glueContext.get_logger()

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger.info("Starting e-commerce ETL pipeline.")


# ==================================================
# 3. EXTRACT FROM DATA CATALOG
# ==================================================

customers = (
    glueContext.create_dynamic_frame.from_catalog(
        database=DATABASE,
        table_name="customers_customers"
    ).toDF()
)

products = (
    glueContext.create_dynamic_frame.from_catalog(
        database=DATABASE,
        table_name="customers_products"
    ).toDF()
)

transactions = (
    glueContext.create_dynamic_frame.from_catalog(
        database=DATABASE,
        table_name="customers_transactions"
    ).toDF()
)

input_count = transactions.count()


# ==================================================
# 4. CLEAN CUSTOMERS
# ==================================================

customers = customers.toDF(
    "customer_id",
    "customer_name",
    "email",
    "country"
)

# Remove CSV header interpreted as a data row.
customers = customers.filter(
    F.col("customer_id") != "customer_id"
)

for column in [
    "customer_id",
    "customer_name",
    "email",
    "country"
]:
    customers = customers.withColumn(
        column,
        F.trim(F.col(column))
    )

customers = customers.withColumn(
    "email",
    F.when(
        (F.col("email").isNull()) |
        (F.col("email") == ""),
        None
    ).otherwise(F.col("email"))
)

customers = customers.dropDuplicates(["customer_id"])


# ==================================================
# 5. CLEAN PRODUCTS
# ==================================================

products = products.dropDuplicates(["product_id"])

products = products.withColumn(
    "category",
    F.when(
        F.col("category").isNull() |
        (F.trim(F.col("category")) == ""),
        "Unknown"
    ).otherwise(F.trim(F.col("category")))
)

products = products.withColumn(
    "price",
    F.col("price").cast(DoubleType())
)


# ==================================================
# 6. CLEAN TRANSACTIONS
# ==================================================

transactions = transactions.dropDuplicates(
    ["transaction_id"]
)

transactions = (
    transactions
    .withColumn(
        "quantity",
        F.col("quantity").cast(IntegerType())
    )
    .withColumn(
        "amount",
        F.col("amount").cast(DoubleType())
    )
    .withColumn(
        "transaction_date",
        F.to_date(
            F.col("transaction_date"),
            "yyyy-MM-dd"
        )
    )
)


# ==================================================
# 7. CHECK REFERENCE INTEGRITY
# ==================================================

customer_keys = (
    customers
    .select("customer_id")
    .withColumn("customer_exists", F.lit(True))
)

product_keys = (
    products
    .select("product_id")
    .withColumn("product_exists", F.lit(True))
)

checked = (
    transactions
    .join(customer_keys, on="customer_id", how="left")
    .join(product_keys, on="product_id", how="left")
)


# ==================================================
# 8. DATA QUALITY VALIDATION
# ==================================================

rejection_conditions = [
    F.when(
        F.col("transaction_id").isNull(),
        "missing_transaction_id"
    ),

    F.when(
        F.col("customer_id").isNull(),
        "missing_customer_id"
    ),

    F.when(
        F.col("product_id").isNull(),
        "missing_product_id"
    ),

    F.when(
        F.col("quantity").isNull() |
        (F.col("quantity") <= 0),
        "invalid_quantity"
    ),

    F.when(
        F.col("amount").isNull() |
        (F.col("amount") < 0),
        "invalid_amount"
    ),

    F.when(
        F.col("transaction_date").isNull(),
        "invalid_transaction_date"
    ),

    F.when(
        F.col("customer_id").isNotNull() &
        F.col("customer_exists").isNull(),
        "unknown_customer"
    ),

    F.when(
        F.col("product_id").isNotNull() &
        F.col("product_exists").isNull(),
        "unknown_product"
    )
]

checked = checked.withColumn(
    "rejection_reason",
    F.concat_ws("; ", *rejection_conditions)
)

valid_transactions = checked.filter(
    F.col("rejection_reason") == ""
)

rejected_transactions = checked.filter(
    F.col("rejection_reason") != ""
)


# ==================================================
# 9. JOIN VALID TRANSACTIONS
# ==================================================

curated = (
    valid_transactions
    .drop("customer_exists", "product_exists",
          "rejection_reason")
    .join(customers, on="customer_id", how="inner")
    .join(products, on="product_id", how="inner")
)


# ==================================================
# 10. DERIVED BUSINESS METRICS
# ==================================================

curated = (
    curated
    .withColumn(
        "calculated_amount",
        F.round(
            F.col("price") * F.col("quantity"),
            2
        )
    )
    .withColumn(
        "amount_difference",
        F.round(
            F.col("amount") - F.col("calculated_amount"),
            2
        )
    )
)

curated = curated.select(
    "transaction_id",
    "transaction_date",
    "customer_id",
    "customer_name",
    "email",
    "country",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "price",
    "amount",
    "calculated_amount",
    "amount_difference"
)


# ==================================================
# 11. WRITE PARQUET OUTPUTS TO S3
# ==================================================

curated.write \
    .mode("overwrite") \
    .format("parquet") \
    .save(CURATED_PATH)

rejected_transactions.write \
    .mode("overwrite") \
    .format("parquet") \
    .save(REJECTED_PATH)


# ==================================================
# 12. EXECUTION METRICS
# ==================================================

valid_count = valid_transactions.count()
rejected_count = rejected_transactions.count()
output_count = curated.count()

logger.info("========== ETL SUMMARY ==========")
logger.info(f"Input transactions: {input_count}")
logger.info(f"Valid transactions: {valid_count}")
logger.info(f"Rejected transactions: {rejected_count}")
logger.info(f"Curated records: {output_count}")
logger.info(f"Curated S3 path: {CURATED_PATH}")
logger.info(f"Rejected S3 path: {REJECTED_PATH}")

logger.info("E-commerce ETL pipeline completed.")

# Finalise the Glue job.
job.commit()