"""Govern the Iceberg tables of the Spark lab with Polaris.

The principal and the part of the lab to run are given on the command line:

    spark-submit ... labs/polaris/polaris_lab.py dev register
    spark-submit ... labs/polaris/polaris_lab.py dev create
    spark-submit ... labs/polaris/polaris_lab.py analyst read
    spark-submit ... labs/polaris/polaris_lab.py dev snapshots
    spark-submit ... labs/polaris/polaris_lab.py dev exercise1
    spark-submit ... labs/polaris/polaris_lab.py dev gold
    spark-submit ... labs/polaris/polaris_lab.py silver_analyst exercise2
    spark-submit ... labs/polaris/polaris_lab.py dev cleanup

A new spark-submit is a new Spark session, which is the same as restarting the kernel.
"""
# %% Session with the lab and polaris catalogs
import os
import subprocess
import sys

from pyspark.sql import SparkSession

POLARIS_PRINCIPAL = sys.argv[1] if len(sys.argv) > 1 else 'dev'  # "dev" or "analyst"
STEP = sys.argv[2] if len(sys.argv) > 2 else 'register'
POLARIS_CREDENTIAL = os.environ[f'POLARIS_{POLARIS_PRINCIPAL.upper()}_CREDENTIAL']

BUCKET = os.environ['LAB_BUCKET_NAME']
POLARIS_URI = os.environ['POLARIS_URI']
POLARIS_CATALOG = os.environ['POLARIS_CATALOG']
ICEBERG_PACKAGE = 'org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0'

spark = (
    SparkSession.builder
    .appName('lab-polaris')
    .master('local[*]')
    # S3 access, identical to the Spark lab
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
    # Hadoop catalog of the Spark lab
    .config('spark.sql.catalog.lab', 'org.apache.iceberg.spark.SparkCatalog')
    .config('spark.sql.catalog.lab.type', 'hadoop')
    .config('spark.sql.catalog.lab.warehouse', f's3a://{BUCKET}/warehouse')
    # Polaris catalog, REST API, principal chosen by POLARIS_PRINCIPAL
    .config('spark.sql.catalog.polaris', 'org.apache.iceberg.spark.SparkCatalog')
    .config('spark.sql.catalog.polaris.type', 'rest')
    .config('spark.sql.catalog.polaris.uri', f'{POLARIS_URI}/api/catalog')
    .config('spark.sql.catalog.polaris.warehouse', POLARIS_CATALOG)
    .config('spark.sql.catalog.polaris.credential', POLARIS_CREDENTIAL)
    .config('spark.sql.catalog.polaris.scope', 'PRINCIPAL_ROLE:ALL')
    # No credential vending on the bucket: files are read with the S3A keys above
    .config('spark.sql.catalog.polaris.io-impl', 'org.apache.iceberg.hadoop.HadoopFileIO')
    .config('spark.hadoop.fs.s3.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem')
    .getOrCreate()
)

spark.sparkContext.setLogLevel('ERROR')
print('Polaris principal:', POLARIS_PRINCIPAL)
print('Step:', STEP)
print('S3 connector:', spark.sparkContext.getConf().get('spark.hadoop.fs.s3.impl', None))


def sql(query, truncate=True):
    print(f'\n> {" ".join(query.split())}', flush=True)
    df = spark.sql(query)
    df.show(50, truncate=truncate)
    return df


def try_sql(query):
    """Run a statement that is expected to fail and print the error."""
    print(f'\n> {" ".join(query.split())}', flush=True)
    try:
        spark.sql(query).show()
        print('No error')
    except Exception as error:
        lines = [line for line in str(error).splitlines() if 'Exception' in line]
        print('Error:', (lines[0] if lines else str(error))[:600])


def s3_list(prefix):
    out = subprocess.run(['aws', 's3', '--profile', 'default', 'ls', f's3://{BUCKET}/{prefix}', '--recursive'],
                         capture_output=True, text=True).stdout
    keys = [line.split()[-1] for line in out.splitlines() if line.strip()]
    print(f'{len(keys)} objects under {prefix}')
    return keys


# %% Both catalogs are reachable
if STEP == 'register':
    sql('SHOW NAMESPACES IN lab')
    sql('SHOW NAMESPACES IN polaris')


# %% Register the silver orders table in Polaris
if STEP == 'register':
    version = subprocess.run(['aws', 's3', '--profile', 'default', 'cp',
                              f's3://{BUCKET}/warehouse/silver/orders/metadata/version-hint.text', '-'],
                             capture_output=True, text=True).stdout.strip()
    metadata_file = f's3a://{BUCKET}/warehouse/silver/orders/metadata/v{version}.metadata.json'
    print('version-hint.text:', version)
    before = s3_list('warehouse/silver/orders/')
    sql('CREATE NAMESPACE IF NOT EXISTS polaris.silver')
    sql(f"""
        CALL polaris.system.register_table(
          table => 'silver.orders',
          metadata_file => '{metadata_file}'
        )
    """, truncate=False)
    after = s3_list('warehouse/silver/orders/')
    print('New objects:', sorted(set(after) - set(before)))
    sql('SELECT count(*) AS orders FROM polaris.silver.orders')
    sql('SELECT count(*) AS orders FROM lab.silver.orders')


# %% Create tables as dev
if STEP == 'create':
    sql('SHOW TABLES IN polaris.silver')
    sql('SELECT snapshot_id, operation, committed_at FROM polaris.silver.orders.snapshots', truncate=False)

    stg_users = spark.table('lab.silver.users')
    stg_users.writeTo('polaris.silver.users').createOrReplace()
    sql('SELECT count(*) AS users FROM polaris.silver.users')
    for key in s3_list('warehouse/silver/'):
        print(key)

    # Schema change as dev
    sql('ALTER TABLE polaris.silver.users ADD COLUMN country STRING')
    sql('DESCRIBE polaris.silver.users')
    sql('SELECT file FROM polaris.silver.users.metadata_log_entries ORDER BY timestamp', truncate=False)
    sql('SELECT file FROM polaris.silver.orders.metadata_log_entries ORDER BY timestamp', truncate=False)


# %% Read as the analyst
if STEP == 'read':
    try_sql('SHOW NAMESPACES IN polaris')
    try_sql('SHOW TABLES IN polaris.silver')
    sql('SELECT product, count(*) FROM polaris.silver.orders GROUP BY product')
    sql('SELECT count(*) AS users FROM polaris.silver.users')
    try_sql('INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1')
    try_sql('ALTER TABLE polaris.silver.users ADD COLUMN phone STRING')


# %% Snapshots of silver.orders after the failed INSERT
if STEP == 'snapshots':
    sql('SELECT snapshot_id, operation, committed_at FROM polaris.silver.orders.snapshots', truncate=False)
    sql('SELECT count(*) AS orders FROM polaris.silver.orders')


# %% Exercise 1: remove the country column
if STEP == 'exercise1':
    sql('SELECT snapshot_id, operation, committed_at FROM polaris.silver.users.snapshots', truncate=False)
    sql('SELECT count(*) AS metadata_files FROM polaris.silver.users.metadata_log_entries')
    sql('ALTER TABLE polaris.silver.users DROP COLUMN country')
    sql('DESCRIBE polaris.silver.users')
    sql('SELECT snapshot_id, operation, committed_at FROM polaris.silver.users.snapshots', truncate=False)
    sql('SELECT file, latest_snapshot_id, latest_schema_id FROM polaris.silver.users.metadata_log_entries ORDER BY timestamp',
        truncate=False)


# %% Exercise 2: a gold table created by dev
if STEP == 'gold':
    sql('CREATE NAMESPACE IF NOT EXISTS polaris.gold')
    sql("""
        CREATE TABLE IF NOT EXISTS polaris.gold.orders_by_product AS
        SELECT product, count(*) AS orders, sum(quantity) AS quantity
        FROM polaris.silver.orders
        GROUP BY product
    """)
    sql('SELECT * FROM polaris.gold.orders_by_product ORDER BY orders DESC')


# %% Exercise 2: read with the silver_reader catalog role
if STEP == 'exercise2':
    try_sql('SHOW NAMESPACES IN polaris')
    try_sql('SHOW TABLES IN polaris.silver')
    sql('SELECT count(*) AS orders FROM polaris.silver.orders')
    sql('SELECT count(*) AS users FROM polaris.silver.users')
    try_sql('SHOW TABLES IN polaris.gold')
    try_sql('SELECT * FROM polaris.gold.orders_by_product')
    try_sql('INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1')


# %% Cleanup
if STEP == 'cleanup':
    sql('DROP TABLE IF EXISTS polaris.gold.orders_by_product')
    sql('DROP TABLE IF EXISTS polaris.silver.users')
    sql('DROP NAMESPACE IF EXISTS polaris.gold')
    sql('SHOW NAMESPACES IN polaris')
    sql('SHOW TABLES IN polaris.silver')
    sql('SELECT count(*) AS orders FROM polaris.silver.orders')

spark.stop()
