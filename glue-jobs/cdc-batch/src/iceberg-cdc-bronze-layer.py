"""
AWS Glue Job: CDC Bronze Layer
Reads CDC JSON from S3, creates Iceberg tables, applies MERGE INTO for upserts/deletes.

Your task: Complete the TODOs below to build a working CDC pipeline.
The Glue job shell is pre-configured with Iceberg dependencies and Spark catalog settings.
"""

import sys
import logging
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

args = getResolvedOptions(sys.argv, [
    'JOB_NAME', 'database_name', 'data_lake_bucket',
    'cdc_data_path', 'target_year', 'aws_region'
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

DATABASE = args['database_name']
BUCKET = args['data_lake_bucket']
CDC_PATH = args['cdc_data_path']
TARGET_YEAR = args.get('target_year', '2025')
CATALOG = "glue_catalog"

# ── Table definitions ────────────────────────────────────────────────────────
TABLES = {
    "orders": {
        "pk": "order_id",
        "partition": "days(created_at)",
        # TODO 1: Column list for orders Iceberg table
        "columns": """
            order_id BIGINT,
            user_id BIGINT,
            order_date TIMESTAMP,
            status STRING,
            total_amount DECIMAL(10,2),
            payment_method STRING,
            created_at TIMESTAMP,
            updated_at TIMESTAMP,
            is_deleted BOOLEAN,
            op STRING,
            ts_ms BIGINT,
            source_lsn BIGINT,
            _processed_at TIMESTAMP
        """,
        # TODO 2: SELECT expression to extract fields from CDC JSON
        "extract": """
            CAST(COALESCE(after.order_id, before.order_id) AS BIGINT) AS order_id,
            CAST(after.user_id AS BIGINT) AS user_id,
            CAST(after.order_date AS TIMESTAMP) AS order_date,
            after.status AS status,
            CAST(after.total_amount AS DECIMAL(10,2)) AS total_amount,
            after.payment_method AS payment_method,
            CAST(after.created_at AS TIMESTAMP) AS created_at,
            CAST(after.updated_at AS TIMESTAMP) AS updated_at,
            CAST(after.is_deleted AS BOOLEAN) AS is_deleted,
            op,
            CAST(ts_ms AS BIGINT) AS ts_ms,
            CAST(source.lsn AS BIGINT) AS source_lsn,
            current_timestamp() AS _processed_at
        """,
    },

    # TODO 3: "users" table entry
    "users": {
        "pk": "id",
        "partition": "months(created_at)",
        "columns": """
            id BIGINT,
            first_name STRING,
            last_name STRING,
            email STRING,
            age INT,
            gender STRING,
            state STRING,
            city STRING,
            country STRING,
            created_at TIMESTAMP,
            updated_at TIMESTAMP,
            is_deleted BOOLEAN,
            op STRING,
            ts_ms BIGINT,
            source_lsn BIGINT,
            _processed_at TIMESTAMP
        """,
        "extract": """
            CAST(COALESCE(after.id, before.id) AS BIGINT) AS id,
            after.first_name AS first_name,
            after.last_name AS last_name,
            after.email AS email,
            CAST(after.age AS INT) AS age,
            after.gender AS gender,
            after.state AS state,
            after.city AS city,
            after.country AS country,
            CAST(after.created_at AS TIMESTAMP) AS created_at,
            CAST(after.updated_at AS TIMESTAMP) AS updated_at,
            CAST(after.is_deleted AS BOOLEAN) AS is_deleted,
            op,
            CAST(ts_ms AS BIGINT) AS ts_ms,
            CAST(source.lsn AS BIGINT) AS source_lsn,
            current_timestamp() AS _processed_at
        """,
    },

    # TODO 4: "products" table entry
    "products": {
        "pk": "id",
        "partition": "months(created_at)",
        "columns": """
            id BIGINT,
            name STRING,
            description STRING,
            category STRING,
            price DECIMAL(10,2),
            sku STRING,
            stock_quantity INT,
            is_active BOOLEAN,
            created_at TIMESTAMP,
            updated_at TIMESTAMP,
            is_deleted BOOLEAN,
            op STRING,
            ts_ms BIGINT,
            source_lsn BIGINT,
            _processed_at TIMESTAMP
        """,
        "extract": """
            CAST(COALESCE(after.id, before.id) AS BIGINT) AS id,
            after.name AS name,
            after.description AS description,
            after.category AS category,
            CAST(after.price AS DECIMAL(10,2)) AS price,
            after.sku AS sku,
            CAST(after.stock_quantity AS INT) AS stock_quantity,
            CAST(after.is_active AS BOOLEAN) AS is_active,
            CAST(after.created_at AS TIMESTAMP) AS created_at,
            CAST(after.updated_at AS TIMESTAMP) AS updated_at,
            CAST(after.is_deleted AS BOOLEAN) AS is_deleted,
            op,
            CAST(ts_ms AS BIGINT) AS ts_ms,
            CAST(source.lsn AS BIGINT) AS source_lsn,
            current_timestamp() AS _processed_at
        """,
    },
}


def create_table(table_name, cfg):
    """Create an Iceberg table if it doesn't exist."""
    fqn = f"{CATALOG}.{DATABASE}.{table_name}"
    location = f"s3://{BUCKET}/warehouse/{DATABASE}/{table_name}"

    # TODO 5: CREATE TABLE IF NOT EXISTS with Iceberg v2 + Parquet + Snappy
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {fqn} (
            {cfg['columns']}
        )
        USING iceberg
        PARTITIONED BY ({cfg['partition']})
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'snappy'
        )
    """)

    logger.info(f"Table ready: {fqn}")


def process_table(table_name, cfg):
    """Read CDC JSON, deduplicate, and MERGE INTO the Iceberg table."""
    pk = cfg["pk"]
    fqn = f"{CATALOG}.{DATABASE}.{table_name}"
    s3_path = f"{CDC_PATH}/year={TARGET_YEAR}/table_name={table_name}/"

    # Read CDC JSON files
    raw = spark.read.option("multiline", "true").json(s3_path)
    raw_count = raw.count()
    logger.info(f"{table_name}: {raw_count} raw CDC records")

    if raw_count == 0:
        return True

    raw.createOrReplaceTempView(f"raw_{table_name}")

    # TODO 6: Extract business fields and filter to valid CDC ops
    spark.sql(f"""
        SELECT {cfg['extract']}
        FROM raw_{table_name}
        WHERE op IN ('c', 'u', 'd')
    """).createOrReplaceTempView(f"cdc_{table_name}")

    # TODO 7: Deduplicate to latest record per primary key using source_lsn & ts_ms
    spark.sql(f"""
        SELECT * FROM (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY {pk}
                    ORDER BY source_lsn DESC, ts_ms DESC
                ) AS _rn
            FROM cdc_{table_name}
            WHERE {pk} IS NOT NULL
        )
        WHERE _rn = 1
    """).createOrReplaceTempView(f"staged_{table_name}")

    staged_count = spark.sql(f"SELECT COUNT(*) AS c FROM staged_{table_name}").collect()[0]['c']
    logger.info(f"{table_name}: {staged_count} records after dedup")

    # Log operation breakdown
    ops = spark.sql(f"SELECT op, COUNT(*) AS cnt FROM staged_{table_name} GROUP BY op").collect()
    for row in ops:
        op_label = {'c': 'INSERT', 'u': 'UPDATE', 'd': 'DELETE'}.get(row['op'], row['op'])
        logger.info(f"  {op_label}: {row['cnt']}")

    # TODO 8: Strip _rn helper column and MERGE INTO Iceberg table
    cols = [c for c in spark.sql(f"SELECT * FROM staged_{table_name}").columns if c != '_rn']
    col_list = ', '.join(cols)
    spark.sql(f"SELECT {col_list} FROM staged_{table_name}").createOrReplaceTempView(f"source_{table_name}")

    spark.sql(f"""
        MERGE INTO {fqn} t
        USING source_{table_name} s
        ON t.{pk} = s.{pk}
        WHEN MATCHED AND s.op = 'd' THEN DELETE
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED AND s.op != 'd' THEN INSERT *
    """)

    final_count = spark.sql(f"SELECT COUNT(*) AS c FROM {fqn}").collect()[0]['c']
    logger.info(f"{table_name}: MERGE complete — {final_count} rows in table")
    return True


def main():
    logger.info(f"CDC Bronze Layer — DB: {DATABASE}, Year: {TARGET_YEAR}")

    results = {}
    for table_name, cfg in TABLES.items():
        try:
            create_table(table_name, cfg)
            results[table_name] = process_table(table_name, cfg)
        except Exception as e:
            logger.error(f"{table_name} failed: {e}")
            results[table_name] = False

    succeeded = sum(1 for v in results.values() if v)
    logger.info(f"Summary: {succeeded}/{len(TABLES)} tables processed")
    job.commit()


if __name__ == "__main__":
    main()