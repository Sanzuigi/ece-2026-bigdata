"""Spark side of the Trino labs, with the Polaris catalog of the Polaris lab.

    spark-submit ... labs/trino/spark_lab.py register_users
    spark-submit ... labs/trino/spark_lab.py exercise5

register_users registers silver.users again in Polaris, since the cleanup of the
Polaris lab dropped it (without purge, so its files are still in the bucket).
"""
import os
import sys

from pyspark.sql import SparkSession

STEP = sys.argv[1]
BUCKET = os.environ['LAB_BUCKET_NAME']
POLARIS_URI = os.environ['POLARIS_URI']
POLARIS_CATALOG = os.environ['POLARIS_CATALOG']
ICEBERG_PACKAGE = 'org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0'
USERS_METADATA = 'warehouse/silver/users/metadata/00002-0db2bae3-a33a-4c1d-9a0d-229d9a2c516f.metadata.json'

spark = (
    SparkSession.builder
    .appName('lab-trino')
    .master('local[*]')
    .config('spark.hadoop.fs.s3a.endpoint', f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config('spark.hadoop.fs.s3a.access.key', os.environ['AWS_ACCESS_KEY_ID'])
    .config('spark.hadoop.fs.s3a.secret.key', os.environ['AWS_SECRET_ACCESS_KEY'])
    .config('spark.hadoop.fs.s3a.session.token', os.environ.get('AWS_SESSION_TOKEN', ''))
    .config('spark.hadoop.fs.s3a.endpoint.region', os.environ.get('AWS_REGION'))
    .config('spark.hadoop.fs.s3a.aws.credentials.provider',
            'org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider')
    .config('spark.hadoop.fs.s3a.path.style.access', 'true')
    .config('spark.jars.packages', ICEBERG_PACKAGE)
    .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
    .config('spark.sql.catalog.polaris', 'org.apache.iceberg.spark.SparkCatalog')
    .config('spark.sql.catalog.polaris.type', 'rest')
    .config('spark.sql.catalog.polaris.uri', f'{POLARIS_URI}/api/catalog')
    .config('spark.sql.catalog.polaris.warehouse', POLARIS_CATALOG)
    .config('spark.sql.catalog.polaris.credential', os.environ['POLARIS_DEV_CREDENTIAL'])
    .config('spark.sql.catalog.polaris.scope', 'PRINCIPAL_ROLE:ALL')
    .config('spark.sql.catalog.polaris.io-impl', 'org.apache.iceberg.hadoop.HadoopFileIO')
    .config('spark.hadoop.fs.s3.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem')
    .getOrCreate()
)
spark.sparkContext.setLogLevel('ERROR')


def sql(query, n=50):
    print(f'\n> {" ".join(query.split())}', flush=True)
    df = spark.sql(query)
    df.show(n, truncate=False)
    return df


if STEP == 'register_users':
    sql('SHOW TABLES IN polaris.silver')
    if not spark.catalog.tableExists('polaris.silver.users'):
        sql(f"""
            CALL polaris.system.register_table(
                table => 'silver.users',
                metadata_file => 's3a://{BUCKET}/{USERS_METADATA}'
            )
        """)
        sql('SHOW TABLES IN polaris.silver')
    sql("SELECT file FROM polaris.silver.users.metadata_log_entries")
    sql('SELECT count(*) AS users FROM polaris.silver.users')
    sql('DESCRIBE polaris.silver.users')

elif STEP == 'exercise5':
    spark_result = sql("""
        SELECT
            u.state,
            date_trunc('month', o.ordered_at) AS month,
            count(*)                          AS orders,
            sum(o.quantity)                   AS units,
            count(DISTINCT o.user_id)         AS buyers
        FROM polaris.silver.orders AS o
        JOIN polaris.silver.users  AS u ON u.user_id = o.user_id
        GROUP BY 1, 2
        ORDER BY month, state
    """, n=10)
    spark_result.createOrReplaceTempView('spark_result')
    sql('SELECT count(*) AS rows, sum(orders) AS orders, sum(units) AS units FROM spark_result')
    sql("""
        SELECT count(*) AS rows, sum(orders) AS orders, sum(units) AS units
        FROM polaris.gold.orders_by_state_month
    """)
    # Rows that differ between the two engines
    sql("""
        SELECT count(*) AS different_rows
        FROM spark_result AS s
        FULL OUTER JOIN polaris.gold.orders_by_state_month AS t
          ON s.state <=> t.state AND s.month = t.month
        WHERE t.month IS NULL OR s.month IS NULL
           OR s.orders <> t.orders OR s.units <> t.units OR s.buyers <> t.buyers
    """)

spark.stop()
