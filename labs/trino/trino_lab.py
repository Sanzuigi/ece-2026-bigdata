"""Trino labs: silver to gold, then the star schema.

Run from the repository, one part at a time:

    export TRINO_HOST=trino TRINO_PORT=8080 TRINO_USER=$KUBERNETES_NAMESPACE
    uv run python labs/trino/trino_lab.py connect

The parts are connect, silver, metadata, plan, gold, validate, refresh,
star, star_validate, exercise1, exercise2, exercise3 and exercise4.
"""

import os
import sys

import pandas as pd
import trino

pd.set_option("display.width", 250)
pd.set_option("display.max_columns", 20)
pd.set_option("display.max_colwidth", 120)

CATALOG = "lakehouse"

conn = trino.dbapi.connect(
    host=os.environ["TRINO_HOST"],
    port=int(os.environ["TRINO_PORT"]),
    user=os.environ["TRINO_USER"],
    http_scheme="http",
    catalog=CATALOG,
)


def sql(statement):
    cur = conn.cursor()
    cur.execute(statement)
    rows = cur.fetchall()  # the query only completes when its results are fetched
    columns = [c[0] for c in cur.description] if cur.description else []
    return pd.DataFrame(rows, columns=columns)


def show(statement):
    print(">", " ".join(statement.split()))
    print(sql(statement).to_string())
    print()


def show_text(statement):
    print(">", " ".join(statement.split()))
    print(sql(statement).iloc[0, 0])
    print()


def try_show(statement):
    try:
        show(statement)
    except Exception as error:
        print("Error:", str(error).splitlines()[0][:300])
        print()


STEP = sys.argv[1]

if STEP == "connect":
    show("SELECT version()")
    # No catalog in the name: the catalog of connect() is used
    show("SHOW SCHEMAS")
    show("SHOW CATALOGS")
    show("SHOW SCHEMAS FROM lakehouse")
    show("SHOW TABLES FROM lakehouse.silver")
    show("DESCRIBE lakehouse.silver.orders")
    show("DESCRIBE lakehouse.silver.users")

elif STEP == "silver":
    show("SELECT count(*) AS orders FROM lakehouse.silver.orders")
    show("SELECT count(*) AS users FROM lakehouse.silver.users")
    show("""
        SELECT state,
               count(*) AS users,
               count_if(city IS NULL) AS missing_city
        FROM lakehouse.silver.users
        GROUP BY state
        ORDER BY users DESC
        LIMIT 10
    """)
    show("""
        SELECT count(*) AS orphan_orders
        FROM lakehouse.silver.orders AS o
        LEFT JOIN lakehouse.silver.users AS u ON u.user_id = o.user_id
        WHERE u.user_id IS NULL
    """)

elif STEP == "metadata":
    show("""
        SELECT snapshot_id, committed_at, operation
        FROM lakehouse.silver."orders$snapshots"
        ORDER BY committed_at
    """)
    show("""
        SELECT file_path, file_format, record_count, file_size_in_bytes
        FROM lakehouse.silver."orders$files"
    """)
    show('SELECT * FROM lakehouse.silver."orders$history"')

elif STEP == "plan":
    query = """
        SELECT u.state, count(*) AS orders
        FROM lakehouse.silver.orders AS o
        JOIN lakehouse.silver.users  AS u ON u.user_id = o.user_id
        GROUP BY u.state
    """
    show_text("EXPLAIN (TYPE DISTRIBUTED)" + query)
    show_text("EXPLAIN ANALYZE" + query)
    try_show("""
        SELECT query_id, state, date_diff('millisecond', created, coalesce("end", current_timestamp)) AS elapsed_ms, query
        FROM system.runtime.queries
        ORDER BY created DESC
        LIMIT 5
    """)

elif STEP == "gold":
    show("CREATE SCHEMA IF NOT EXISTS lakehouse.gold")
    show("SHOW SCHEMAS FROM lakehouse")
    show("""
        CREATE TABLE lakehouse.gold.orders_by_state_month AS
        SELECT
            u.state,
            date_trunc('month', o.ordered_at) AS month,
            count(*)                          AS orders,
            sum(o.quantity)                   AS units,
            count(DISTINCT o.user_id)         AS buyers
        FROM lakehouse.silver.orders AS o
        JOIN lakehouse.silver.users  AS u ON u.user_id = o.user_id
        GROUP BY 1, 2
    """)
    show("SELECT * FROM lakehouse.gold.orders_by_state_month ORDER BY month, state LIMIT 10")
    show("""
        CREATE TABLE lakehouse.gold.top_products AS
        SELECT
            product,
            count(*)      AS orders,
            sum(quantity) AS units,
            rank() OVER (ORDER BY sum(quantity) DESC) AS units_rank
        FROM lakehouse.silver.orders
        GROUP BY product
    """)
    show("SELECT * FROM lakehouse.gold.top_products ORDER BY units_rank LIMIT 10")
    show("""
        CREATE TABLE lakehouse.gold.user_activity AS
        SELECT
            u.user_id,
            u.state,
            date_diff('year', u.birthdate, current_date) AS age,
            count(o.order_id)        AS orders,
            coalesce(sum(o.quantity), 0) AS units,
            min(o.ordered_at)        AS first_order_at,
            max(o.ordered_at)        AS last_order_at
        FROM lakehouse.silver.users AS u
        LEFT JOIN lakehouse.silver.orders AS o ON o.user_id = u.user_id
        GROUP BY u.user_id, u.state, u.birthdate
    """)
    show("SELECT * FROM lakehouse.gold.user_activity ORDER BY orders DESC LIMIT 10")
    show("SELECT count_if(orders = 0) AS users_without_order FROM lakehouse.gold.user_activity")
    show("SHOW TABLES FROM lakehouse.gold")
    show("""
        SELECT file_path, record_count, file_size_in_bytes
        FROM lakehouse.gold."top_products$files"
    """)

elif STEP == "validate":
    silver_units = sql("SELECT sum(quantity) AS v FROM lakehouse.silver.orders").iloc[0, 0]
    gold_units = sql("SELECT sum(units) AS v FROM lakehouse.gold.orders_by_state_month").iloc[0, 0]
    product_units = sql("SELECT sum(units) AS v FROM lakehouse.gold.top_products").iloc[0, 0]
    print("silver_units", silver_units, "gold_units", gold_units, "product_units", product_units)
    assert silver_units == gold_units
    assert silver_units == product_units

    silver_users = sql("SELECT count(*) AS v FROM lakehouse.silver.users").iloc[0, 0]
    gold_users = sql("SELECT count(*) AS v FROM lakehouse.gold.user_activity").iloc[0, 0]
    silver_orders = sql("SELECT count(*) AS v FROM lakehouse.silver.orders").iloc[0, 0]
    gold_orders = sql("SELECT sum(orders) AS v FROM lakehouse.gold.user_activity").iloc[0, 0]
    print("silver_users", silver_users, "gold_users", gold_users)
    print("silver_orders", silver_orders, "gold_orders", gold_orders)
    assert silver_users == gold_users
    assert silver_orders == gold_orders
    print("All assertions passed")

elif STEP in ("refresh", "refresh_read"):
    # refresh_read only reads the snapshots, once the DELETE and INSERT are done
    if STEP == "refresh":
        show("DELETE FROM lakehouse.gold.top_products")
        show("""
            INSERT INTO lakehouse.gold.top_products
            SELECT product, count(*), sum(quantity),
                   rank() OVER (ORDER BY sum(quantity) DESC)
            FROM lakehouse.silver.orders
            GROUP BY product
        """)
    show("""
        SELECT snapshot_id, committed_at, operation, element_at(summary, 'added-records') AS added, element_at(summary, 'deleted-records') AS deleted
        FROM lakehouse.gold."top_products$snapshots"
        ORDER BY committed_at
    """)
    first = sql("""
        SELECT snapshot_id
        FROM lakehouse.gold."top_products$snapshots"
        ORDER BY committed_at
        LIMIT 1
    """).iloc[0, 0]
    show(f"SELECT count(*) AS products FROM lakehouse.gold.top_products FOR VERSION AS OF {first}")
    show("SELECT count(*) AS products FROM lakehouse.gold.top_products")
    # The state between the DELETE and the INSERT
    second = sql("""
        SELECT snapshot_id
        FROM lakehouse.gold."top_products$snapshots"
        ORDER BY committed_at
        OFFSET 1 LIMIT 1
    """).iloc[0, 0]
    show(f"SELECT count(*) AS products FROM lakehouse.gold.top_products FOR VERSION AS OF {second}")

elif STEP == "star":
    show("""
        CREATE TABLE lakehouse.gold.dim_user AS
        SELECT
            row_number() OVER (ORDER BY user_id) AS user_key,
            user_id, username, name, sex, birthdate, city, state, zip_code
        FROM lakehouse.silver.users
    """)
    show("""
        CREATE TABLE lakehouse.gold.dim_product AS
        SELECT row_number() OVER (ORDER BY product) AS product_key, product
        FROM (SELECT DISTINCT product FROM lakehouse.silver.orders)
    """)
    first_day, last_day = sql("""
        SELECT CAST(min(ordered_at) AS date) AS first_day,
               CAST(max(ordered_at) AS date) AS last_day
        FROM lakehouse.silver.orders
    """).iloc[0]
    print("first_day", first_day, "last_day", last_day)
    show(f"""
        CREATE TABLE lakehouse.gold.dim_date AS
        SELECT
            CAST(date_format(CAST(d AS timestamp), '%Y%m%d') AS integer) AS date_key,
            d                                       AS full_date,
            year(d)                                 AS year,
            quarter(d)                              AS quarter,
            month(d)                                AS month,
            date_format(CAST(d AS timestamp), '%M') AS month_name,
            day_of_week(d)                          AS day_of_week,
            day_of_week(d) IN (6, 7)                AS is_weekend
        FROM UNNEST(sequence(DATE '{first_day}', DATE '{last_day}', INTERVAL '1' DAY)) AS t(d)
    """)
    show("""
        CREATE TABLE lakehouse.gold.fact_orders AS
        SELECT
            o.order_id,
            u.user_key,
            p.product_key,
            CAST(date_format(o.ordered_at, '%Y%m%d') AS integer) AS date_key,
            o.ordered_at,
            o.quantity
        FROM lakehouse.silver.orders AS o
        LEFT JOIN lakehouse.gold.dim_user    AS u ON u.user_id = o.user_id
        LEFT JOIN lakehouse.gold.dim_product AS p ON p.product = o.product
    """)
    show("""
        SELECT 'dim_user' AS table_name, count(*) AS row_count FROM lakehouse.gold.dim_user
        UNION ALL SELECT 'dim_product', count(*) FROM lakehouse.gold.dim_product
        UNION ALL SELECT 'dim_date', count(*) FROM lakehouse.gold.dim_date
        UNION ALL SELECT 'fact_orders', count(*) FROM lakehouse.gold.fact_orders
    """)
    show("""
        SELECT d.year, u.state, p.product,
               count(*)        AS orders,
               sum(f.quantity) AS units
        FROM lakehouse.gold.fact_orders AS f
        JOIN lakehouse.gold.dim_date    AS d ON d.date_key    = f.date_key
        JOIN lakehouse.gold.dim_user    AS u ON u.user_key    = f.user_key
        JOIN lakehouse.gold.dim_product AS p ON p.product_key = f.product_key
        GROUP BY d.year, u.state, p.product
        ORDER BY units DESC
        LIMIT 10
    """)
    show("""
        SELECT u.state, d.year, d.month,
               count(*)                   AS orders,
               sum(f.quantity)            AS units,
               count(DISTINCT f.user_key) AS buyers
        FROM lakehouse.gold.fact_orders AS f
        JOIN lakehouse.gold.dim_date    AS d ON d.date_key = f.date_key
        JOIN lakehouse.gold.dim_user    AS u ON u.user_key = f.user_key
        GROUP BY u.state, d.year, d.month
        ORDER BY d.year, d.month, u.state
        LIMIT 10
    """)
    show("SELECT * FROM lakehouse.gold.orders_by_state_month ORDER BY month, state LIMIT 10")

elif STEP == "star_validate":
    silver_orders = sql("SELECT count(*) AS v FROM lakehouse.silver.orders").iloc[0, 0]
    fact_orders = sql("SELECT count(*) AS v FROM lakehouse.gold.fact_orders").iloc[0, 0]
    silver_units = sql("SELECT sum(quantity) AS v FROM lakehouse.silver.orders").iloc[0, 0]
    fact_units = sql("SELECT sum(quantity) AS v FROM lakehouse.gold.fact_orders").iloc[0, 0]
    print("silver_orders", silver_orders, "fact_orders", fact_orders)
    print("silver_units", silver_units, "fact_units", fact_units)

    # No order is lost or duplicated by the lookups of the keys
    assert silver_orders == fact_orders, f"{silver_orders} != {fact_orders}"
    assert silver_units == fact_units, f"{silver_units} != {fact_units}"

    # Every order finds its three dimension rows
    unmatched = sql("""
        SELECT count(*) AS v
        FROM lakehouse.gold.fact_orders AS f
        LEFT JOIN lakehouse.gold.dim_user    AS u ON u.user_key    = f.user_key
        LEFT JOIN lakehouse.gold.dim_product AS p ON p.product_key = f.product_key
        LEFT JOIN lakehouse.gold.dim_date    AS d ON d.date_key    = f.date_key
        WHERE u.user_key IS NULL OR p.product_key IS NULL OR d.date_key IS NULL
    """).iloc[0, 0]
    print("unmatched", unmatched)
    assert unmatched == 0, f"{unmatched} orders without a complete dimension row"
    print("All assertions passed")
    # Checks the assertions above do not cover
    show("SELECT count(*) AS orders, count(DISTINCT order_id) AS order_ids FROM lakehouse.gold.fact_orders")
    show("SELECT count(*) AS users, count(DISTINCT user_id) AS user_ids FROM lakehouse.silver.users")
    show("""
        SELECT count(*) AS wrong_product
        FROM lakehouse.silver.orders AS o
        JOIN lakehouse.gold.fact_orders AS f ON f.order_id = o.order_id
        JOIN lakehouse.gold.dim_product AS p ON p.product_key = f.product_key
        WHERE p.product <> o.product
    """)

elif STEP == "exercise1":
    show("""
        CREATE OR REPLACE TABLE lakehouse.gold.orders_by_state_month_part
        WITH (partitioning = ARRAY['month(month)']) AS
        SELECT * FROM lakehouse.gold.orders_by_state_month
    """)
    show("""
        SELECT file_path, content, record_count, file_size_in_bytes
        FROM lakehouse.gold."orders_by_state_month$files"
    """)
    show("""
        SELECT file_path, partition, record_count, file_size_in_bytes
        FROM lakehouse.gold."orders_by_state_month_part$files"
    """)
    month = sql("SELECT min(month) AS m FROM lakehouse.gold.orders_by_state_month").iloc[0, 0]
    print("month", month)
    for table in ["orders_by_state_month", "orders_by_state_month_part"]:
        show_text(f"""
            EXPLAIN ANALYZE
            SELECT sum(orders) AS orders
            FROM lakehouse.gold.{table}
            WHERE month = TIMESTAMP '{month:%Y-%m-%d %H:%M:%S} UTC'
        """)

elif STEP == "exercise2":
    show("""
        CREATE TABLE lakehouse.gold.cohorts AS
        SELECT
            floor(year(u.birthdate) / 10) * 10 AS decade,
            count(DISTINCT u.user_id)          AS users,
            count(o.order_id)                  AS orders,
            avg(o.quantity)                    AS avg_units_per_order
        FROM lakehouse.silver.users AS u
        LEFT JOIN lakehouse.silver.orders AS o ON o.user_id = u.user_id
        GROUP BY 1
    """)
    show("SELECT * FROM lakehouse.gold.cohorts ORDER BY decade")
    show("SELECT sum(users) AS users, sum(orders) AS orders FROM lakehouse.gold.cohorts")

elif STEP == "exercise3":
    before = sql("""
        SELECT snapshot_id
        FROM lakehouse.gold."orders_by_state_month$snapshots"
        ORDER BY committed_at DESC
        LIMIT 1
    """).iloc[0, 0]
    print("current snapshot of orders_by_state_month before the MERGE", before)
    columns = sql("DESCRIBE lakehouse.silver.orders")["Column"].tolist()
    values = []
    for column in columns:
        if column == "order_id":
            values.append("CAST(uuid() AS varchar)")
        elif column == "ordered_at":
            values.append("current_timestamp")
        else:
            values.append(column)
    show(f"""
        INSERT INTO lakehouse.silver.orders ({", ".join(columns)})
        SELECT {", ".join(values)}
        FROM lakehouse.silver.orders
        ORDER BY ordered_at
        LIMIT 1
    """)
    show("""
        SELECT o.*, u.state
        FROM lakehouse.silver.orders AS o
        JOIN lakehouse.silver.users AS u ON u.user_id = o.user_id
        ORDER BY ordered_at DESC
        LIMIT 1
    """)
    show("""
        MERGE INTO lakehouse.gold.orders_by_state_month AS t
        USING (
            SELECT
                u.state,
                date_trunc('month', o.ordered_at) AS month,
                count(*)                          AS orders,
                sum(o.quantity)                   AS units,
                count(DISTINCT o.user_id)         AS buyers
            FROM lakehouse.silver.orders AS o
            JOIN lakehouse.silver.users  AS u ON u.user_id = o.user_id
            GROUP BY 1, 2
        ) AS s
        ON t.state IS NOT DISTINCT FROM s.state AND t.month = s.month
        WHEN MATCHED AND (t.orders <> s.orders OR t.units <> s.units OR t.buyers <> s.buyers)
            THEN UPDATE SET orders = s.orders, units = s.units, buyers = s.buyers
        WHEN NOT MATCHED
            THEN INSERT (state, month, orders, units, buyers)
            VALUES (s.state, s.month, s.orders, s.units, s.buyers)
    """)
    show("""
        SELECT snapshot_id, committed_at, operation, element_at(summary, 'added-records') AS added
        FROM lakehouse.gold."orders_by_state_month$snapshots"
        ORDER BY committed_at
    """)
    query = "SELECT count(*) AS state_months, sum(orders) AS orders, sum(units) AS units FROM lakehouse.gold.orders_by_state_month"
    show(query + f" FOR VERSION AS OF {before}")
    show(query)
    show("SELECT count(*) AS orders, sum(quantity) AS units FROM lakehouse.silver.orders")
    show("SELECT * FROM lakehouse.gold.orders_by_state_month ORDER BY month DESC LIMIT 3")

elif STEP == "exercise4":
    query_snapshots = """
        SELECT snapshot_id, committed_at, operation,
               element_at(summary, 'total-data-files') AS data_files, element_at(summary, 'total-delete-files') AS delete_files
        FROM lakehouse.gold."top_products$snapshots"
        ORDER BY committed_at
    """
    query_files = """
        SELECT file_path, content, record_count, file_size_in_bytes
        FROM lakehouse.gold."top_products$files"
    """
    show(query_snapshots)
    show(query_files)
    show("ALTER TABLE lakehouse.gold.top_products EXECUTE optimize")
    show(query_snapshots)
    show(query_files)
    show("SELECT * FROM lakehouse.gold.top_products ORDER BY units_rank")

elif STEP == "exercise4_merge":
    # Same statement on a table with more than one file, after the MERGE of exercise 3
    query_snapshots = """
        SELECT snapshot_id, committed_at, operation,
               element_at(summary, 'total-data-files') AS data_files,
               element_at(summary, 'total-delete-files') AS delete_files,
               element_at(summary, 'total-records') AS records
        FROM lakehouse.gold."orders_by_state_month$snapshots"
        ORDER BY committed_at
    """
    query_files = """
        SELECT file_path, content, record_count, file_size_in_bytes
        FROM lakehouse.gold."orders_by_state_month$files"
    """
    show(query_snapshots)
    show(query_files)
    show("ALTER TABLE lakehouse.gold.orders_by_state_month EXECUTE optimize")
    show(query_snapshots)
    show(query_files)
    show("SELECT count(*) AS state_months, sum(orders) AS orders FROM lakehouse.gold.orders_by_state_month")

conn.close()
