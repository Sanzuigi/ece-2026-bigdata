# Trino Lab: Silver to Gold and Star Schema with Trino

Roy Homsi, Big Data Framework

[Lab subject](https://github.com/adaltas/ece-bigdata-2026-fall/tree/main/10.trino)

## Environment

The Trino module has three labs: the deployment of Trino with its Helm chart, the gold layer built from the silver tables, and the star schema. Trino reads the Iceberg tables through Polaris, so I kept the Polaris and PostgreSQL deployment of the [Polaris lab](lab-09-polaris.md) running and only changed the VSCode service. I patched its statefulset with the limits of the Trino lab, 2 CPU and 2000Mi instead of 2500Mi, which leaves enough memory in the quota for the Trino coordinator.

Restarting the service resets everything in `/home/onyxia` except the `work` volume. Before the patch, I copied the AWS profile and the Polaris credentials file into the `work` volume, outside the repository, and put them back after the restart. The S3 credentials were still valid, so the `polaris-s3` secret did not need the refresh of the Polaris help page.

The deployment files are in [trino/deployment](../trino/deployment), the Python code in [trino_lab.py](trino/trino_lab.py), the Spark code in [spark_lab.py](trino/spark_lab.py), and the outputs in [labs/trino/evidence](trino/evidence). The lab is written for a Python shell. Like in the Polaris lab, I put the statements in a script and gave the part of the lab as an argument, so each part is saved in its own evidence file:

```bash
export TRINO_HOST=trino TRINO_PORT=8080 TRINO_USER=$KUBERNETES_NAMESPACE
uv add trino pandas
uv run python labs/trino/trino_lab.py connect
```

The other parts are `silver`, `metadata`, `plan`, `gold`, `validate`, `refresh`, `star`, `star_validate` and `exercise1` to `exercise4`. The `sql()` helper is the one of the lab, it always fetches the result.

### `silver.users` registered again

The cleanup of the Polaris lab dropped `silver.users` from Polaris, but without purge, so its files were still in the bucket. Before deploying Trino, I registered it again with `register_table` on its last metadata file, `00002-0db2bae3-....metadata.json`, the one written by the first exercise of the Polaris lab. The metadata log of the table has the three files of the Polaris lab again, and the table has 50 users ([00-register-users-spark.txt](trino/evidence/00-register-users-spark.txt)). This version of `silver.users` has the 13 columns of the Spark lab, so `DESCRIBE` shows three more columns than the subject: `username_normalized`, `birthdate_original` and `birthdate_is_valid`.

## Deployment

I created the `Chart.yaml` and `values.yaml` files of the lab, the `trino-polaris-oauth` secret with the credential of `dev`, and the `trino-polaris-config` ConfigMap. `polaris-s3` was applied again and stayed `unchanged`. `helm upgrade --install` took 75 seconds, and the coordinator answers on `/v1/info` with version 480 ([01-deployment.txt](trino/evidence/01-deployment.txt)).

With Polaris, PostgreSQL, Trino and VSCode, the namespace uses 3750m of the 4 CPU, 3792Mi of the 4Gi of `limits.memory` and 1008Mi of the 1Gi of `requests.memory`. There is almost no room left, which is why the VSCode limit has to go down. Trino runs with `workers: 0`, so the coordinator also executes the tasks.

## Connection to Trino

`SELECT version()` returns `480`. `SHOW CATALOGS` lists `lakehouse`, `system`, `tpcds` and `tpch`, and `SHOW TABLES FROM lakehouse.silver` lists `orders` and `users` ([02-connect.txt](trino/evidence/02-connect.txt)).

### What does the `catalog=` parameter of `connect()` change in the statements which follow?

It sets the default catalog of the session. A name that does not start with a catalog is looked up in `lakehouse`. I added a `SHOW SCHEMAS` without `FROM` to check it, and it returns the schemas of `lakehouse`: `information_schema`, `silver` and `system`. No schema is set, so a table still needs at least `silver.orders`. The fully qualified names of the lab are not affected, and other catalogs like `system.runtime.queries` stay reachable by their full name.

## Catalogs, schemas and tables

### Which Trino type holds `ordered_at`? Does it keep a time zone?

`ordered_at` is a `timestamp(6) with time zone`. Spark wrote a `timestamp`, which Iceberg stores as `timestamptz`, an instant in UTC with microseconds. Trino maps it to its timestamp with time zone, with 6 digits for the microseconds, and the values come back with `+00:00`. The time zone of the original data is not kept, only the instant, and it is shown in UTC.

### The Spark lab declared `order_id` as a string because Spark has no `UUID` type. What does Trino report?

Trino reports `varchar`. Trino and Iceberg both have a `uuid` type, but the column was written by Spark as an Iceberg `string`, and Trino only reads the type stored in the metadata. It does not look at the values to guess that they are UUIDs.

## Query the silver layer

| Query | Result |
| ----- | ------ |
| `count(*)` on `silver.orders` | 2,829 |
| `count(*)` on `silver.users` | 50 |
| orphan orders | 0 |

([02-silver.txt](trino/evidence/02-silver.txt))

| state | users | missing_city |
| ----- | ----: | -----------: |
| AE | 3 | 3 |
| FM | 3 | 0 |
| TX | 2 | 0 |
| DE | 2 | 0 |
| PA | 2 | 0 |
| VT | 2 | 0 |
| NJ | 2 | 0 |
| HI | 2 | 0 |
| VI | 2 | 0 |
| AP | 2 | 2 |

### Explain the output of the queries just run.

The counts are the ones of the Spark lab: 2,829 orders after deduplication, and not 5,000, because my bronze orders were generated in the uv lab with other parameters, and 50 users. The address query gives the same rows as the subject. Every user in `AE` and `AP` has no city: these are military addresses (APO, FPO), which have no city in the address, so the parsing of the Spark lab left `city` empty for them. The orphan query returns 0, so every order has its user in `silver.users`, and an inner join between the two tables does not lose any order.

### Which test of the dbt lab does the orphan query replace? What would you write to run it on every refresh?

It replaces the `relationships` test on `stg_orders.user_id` towards `stg_users.user_id`, and the singular test `assert_orders_have_users.sql`, which returns the orders without a user. To run it on every refresh, I would put the orphan query before the gold tables in the refresh script and stop if it returns something:

```python
orphans = sql("""
    SELECT count(*) AS v
    FROM lakehouse.silver.orders AS o
    LEFT JOIN lakehouse.silver.users AS u ON u.user_id = o.user_id
    WHERE u.user_id IS NULL
""").iloc[0, 0]
assert orphans == 0, f"{orphans} orders without user"
```

The other option is to keep the dbt test and run dbt on Trino with the `dbt-trino` adapter, so `dbt build` checks it before building the models.

### Trino returned the results without a job to submit or a session to create. What does that tell about when to choose Trino instead of Spark?

Trino is a service that is already running, with its catalog and credentials configured once on the server side. A client only sends SQL over HTTP and gets the rows back in about a second. With Spark, each `spark-submit` of my Polaris lab started a JVM, resolved the Iceberg package and created a session before running anything. Trino is the better choice for interactive queries, short questions and tools that send SQL often, like a dashboard. Spark is better for long jobs, where the start of the session does not matter compared to the job itself.

## Iceberg metadata

| snapshot_id | committed_at | operation | is_current_ancestor |
| ----------- | ------------ | --------- | ------------------- |
| `1752134345965458086` | 2026-10-26 16:27:31 | overwrite | true |
| `8379743578759389038` | 2026-10-26 16:27:37 | append | false |

`orders$files` returns one Parquet file of 2,829 records and 84,055 bytes ([02-metadata.txt](trino/evidence/02-metadata.txt)).

### How many snapshots does `silver.orders` have? Which engine wrote them?

The table has two snapshots, and Spark wrote both in the DataFrame lab, through the `lab` Hadoop catalog: the `overwrite` of the first write and the `append` of the exercise. The registration in Polaris only adopted `v3.metadata.json` and did not add a snapshot. `orders$history` shows that the append is not an ancestor of the current snapshot, since it was rolled back in the DataFrame lab, so the current snapshot is still the overwrite.

### List the files of the table with `aws s3 ls`, and compare with the `$files` table. Which one does not need access to the bucket, and why?

`aws s3 ls --recursive` on `warehouse/silver/orders/` shows 10 objects: two Parquet files, two manifests, two manifest lists, `v1` to `v3.metadata.json` and `version-hint.text` ([02-bucket-orders.txt](trino/evidence/02-bucket-orders.txt)). `$files` shows one file only: it lists the data files of the current snapshot, read from its manifests, while `aws s3 ls` lists every object under the prefix. The second Parquet file, of 1,917 bytes, belongs to the append that was rolled back, and the metadata files are not data files.

`$files` does not need access to the bucket. The client only talks to Trino. Trino asks Polaris for the metadata location, then reads the manifests with its own S3 keys, from the `polaris-s3` secret. `aws s3 ls` needs S3 credentials on the client itself.

## Query plan and execution

The full plans are in [02-plan.txt](trino/evidence/02-plan.txt).

| Fragment of `EXPLAIN (TYPE DISTRIBUTED)` | Content |
| ---------------------------------------- | ------- |
| Fragment 2 `[SOURCE]` | `TableScan` of `silver.users`, output partitioning `BROADCAST` |
| Fragment 1 `[SOURCE]` | `ScanFilter` of `silver.orders`, `InnerJoin` with the users, partial `Aggregate` by state, output partitioning `HASH [state]` |
| Fragment 0 `[HASH]` | final `Aggregate` by state, output to the client |

There are three fragments, so three stages, and two `TableScan` operators, one per table, the one of `orders` being a `ScanFilter` because of a dynamic filter. The exchanges that cross the network are the `RemoteSource` operators: fragment 1 receives the users from fragment 2, and fragment 0 receives the partial counts from fragment 1, hashed by state. The `LocalExchange` operators stay inside a task. The join is `REPLICATED`: `users` has 50 rows, so Trino copies it to every task that scans `orders` instead of hashing both tables on `user_id`.

`EXPLAIN ANALYZE` runs the query. The fragment with the join reads 2,879 rows, the 2,829 orders and the 50 users, uses 214ms of CPU and 128kB of peak memory, and outputs 37 rows, one per state. The dynamic filter built from the 50 `user_id` did not remove any order, since there is no orphan. `system.runtime.queries` was not denied and lists the last queries, with 4,388ms for the `EXPLAIN ANALYZE`.

I could not open the web interface: Trino has no ingress here, and going through the proxy of VSCode with a port-forward returns `401 Unauthorized`. The interface reads its data from the REST API of the coordinator, so I ran the join again and read `/v1/query/<id>` ([02-query-stages.txt](trino/evidence/02-query-stages.txt)). The query has three stages, each with one task, since the coordinator is the only node: stage 2 reads 50 rows, stage 1 reads 2,880 rows, and stage 0 aggregates 38 partial rows into the result.

## Gold layer

`CREATE SCHEMA IF NOT EXISTS lakehouse.gold` worked as `dev`, and `gold` appears in `SHOW SCHEMAS` ([03-gold.txt](trino/evidence/03-gold.txt)). The `CREATE TABLE AS SELECT` statements return the number of rows written: 50 for `orders_by_state_month`, 6 for `top_products` and 50 for `user_activity`.

| product | orders | units | units_rank |
| ------- | -----: | ----: | ---------: |
| croissant | 491 | 1,523 | 1 |
| drink | 484 | 1,493 | 2 |
| brioche | 468 | 1,424 | 3 |
| bread | 458 | 1,420 | 4 |
| donut | 462 | 1,390 | 5 |
| cookie | 466 | 1,365 | 6 |

`orders_by_state_month` has 50 rows, as many as users: each user orders over about four days, inside one month, so the rows I looked at all have a single buyer. The top user of `user_activity` has 100 orders.

### Why does `user_activity` use a `LEFT JOIN` while `orders_by_state_month` uses an inner join? Which one depends on the result of the orphan query?

`user_activity` has one row per user, so it starts from the users and keeps the ones who never ordered, with 0 orders. With an inner join they would disappear. Here every user has at least one order, so the result is the same, but the table must still have 50 rows if a user without orders is added. `orders_by_state_month` counts orders by the state of the user, and an order without a user has no state, so the inner join drops it. This is the one that depends on the orphan query: it returned 0, so no order is lost, and the validation below confirms it.

### `current_date` makes `age` change each day. What does it imply for the refresh of the table?

The table is right on the day it is built, and wrong for some users the next time one of them has a birthday, even if the silver layer did not change. It has to be rebuilt every day, and not only when new orders arrive, or the age has to be removed from the table and computed when the table is read, from the `birthdate`.

### Where do the data files of the gold tables live, and who decided their location?

They live in `s3://user-r-homsi-ece/warehouse/gold/<table>-<uuid>/data/`, for example `warehouse/gold/top_products-520402ffe6ca49cf9f5d125268f206a4/` ([09-bucket-gold.txt](trino/evidence/09-bucket-gold.txt)). Polaris gave the `gold` namespace the location `s3://user-r-homsi-ece/warehouse/gold/`, from the default base location of the catalog. Trino reads this location and adds the table name with a random suffix, because `iceberg.unique-table-location` is `true` by default in the connector ([09-gold-location.txt](trino/evidence/09-gold-location.txt)). Polaris then accepts the location since it is inside the allowed location of the catalog. Spark did not add a suffix for `silver.users` in the Polaris lab. With the suffix, a table dropped and created again with the same name does not land in the same folder as the old files.

## Validation

All the assertions pass ([04-validate.txt](trino/evidence/04-validate.txt)):

| Check | Silver | Gold |
| ----- | -----: | ---: |
| units in `orders_by_state_month` | 8,615 | 8,615 |
| units in `top_products` | 8,615 | 8,615 |
| users in `user_activity` | 50 | 50 |
| orders in `user_activity` | 2,829 | 2,829 |

## Refresh a gold table

The `DELETE` and the `INSERT` both report 6 rows ([05-refresh.txt](trino/evidence/05-refresh.txt)). I first selected `summary['deleted-records']`, which fails on the snapshots that have no such key, so I replaced it with `element_at()`, which returns `NULL`, and read the snapshots again.

| snapshot_id | operation | added | deleted |
| ----------- | --------- | ----: | ------: |
| `3727843136969869237` | append | 6 | |
| `1517959432314408689` | delete | | 6 |
| `4521316952870942691` | append | 6 | |

`FOR VERSION AS OF` the first snapshot returns 6 products, the same as the current table.

### How many snapshots does the table have after the refresh, and what is the `operation` of each?

Three: the `append` of the `CREATE TABLE AS SELECT`, the `delete` of the `DELETE FROM`, and the `append` of the `INSERT`. The `DELETE` removed every row, so Iceberg removed the whole data file from the table instead of writing delete files, and the table had zero data files between the two statements.

### Between the `DELETE` and the `INSERT`, a dashboard reads the table. What does it see? What would change with a `MERGE`?

It sees an empty table. Each statement is a separate commit, and a reader always reads the current snapshot, which is the `delete` one during that time. I checked it with `FOR VERSION AS OF 1517959432314408689`, which returns 0 products. A `MERGE` does the update in one statement and one commit, so a reader sees either the old content or the new one, never an empty table. `CREATE OR REPLACE TABLE ... AS SELECT` would also replace the content in a single commit.

## Compare with Spark

### What does each engine need to run the `top_products` query, beyond the query itself: a session, a package, credentials, a job?

Spark needs a session, created by `spark-submit` with a JVM for the driver, the `iceberg-spark-runtime` package downloaded with `--packages`, the S3 keys and the Polaris credential in the configuration of the session, and the catalog settings. Each run is a job that pays this start again. Trino needs only the `trino` Python package and the host, port and user of the coordinator. The package of the connector, the S3 keys and the Polaris credential are configured once in `values.yaml` and in the secrets, on the server side.

### For each of these cases, would you choose Trino or Spark: a dashboard refreshed every minute on the gold layer, a nightly transformation of 10 TB of bronze files, a data scientist exploring the silver layer with a query.

- The dashboard refreshed every minute: Trino. The queries are short, run often, and only read the small gold tables, so the start of a Spark job each minute would be wasted.
- The nightly transformation of 10 TB: Spark. It is a long batch job, where the start of the session does not matter, and it needs to survive the loss of a worker.
- The data scientist exploring the silver layer with a query: Trino, since the answer comes in seconds from a notebook or a SQL tool, without a session. If the exploration continues with Python code or machine learning on the data, Spark is more adapted.

### Trino fails the whole query when a worker is lost, unless fault-tolerant execution is enabled. Why is it acceptable for the queries of this lab, and not for a transformation of 10 TB?

The queries of this lab last between one and five seconds on a few thousand rows. If one fails, running it again costs almost nothing. A transformation of 10 TB runs for hours on many workers, so the chance of losing one during the query is real, and restarting from the beginning would lose all the work done. Spark recomputes only the lost partitions from the lineage. Trino needs `retry-policy=TASK` and an exchange manager that writes the intermediate data to S3 to do something similar.

## Star schema

The connection stays the same as in the previous lab. The dimensions and the fact table are created as in the subject ([06-star.txt](trino/evidence/06-star.txt)):

| Table | Rows |
| ----- | ---: |
| `dim_user` | 50 |
| `dim_product` | 6 |
| `dim_date` | 118 |
| `fact_orders` | 2,829 |

The orders go from 2020-01-01 to 2020-04-27, so `dim_date` has 118 days. The query by year, state and product puts `FM` and `brioche` first, with 43 orders and 134 units. The query that rebuilds `orders_by_state_month` from the star gives the same first 10 rows as the gold table: `AL` with 65 orders and 199 units in January 2020, then `AP`, `AS`, `CO`, `FM`, `GA`, `IN`, `KY`, `MH` and `NE`.

The three assertions pass: 2,829 orders and 8,615 units in both `silver.orders` and `fact_orders`, and 0 orders without a complete dimension row ([07-star-validate.txt](trino/evidence/07-star-validate.txt)).

### Are these checks sufficient to guarantee that every order is correctly represented in fact_orders? Give an example of a data defect that could go undetected, and identify additional checks needed to verify the correctness of the transformation.

No. They check the totals and that every key exists, not that each order has the right keys. If two orders had their `user_key` swapped, or if `dim_product` gave the key of `bread` to the `cookie` orders, the counts, the sums and the lookups would all still pass. The same goes for an order duplicated while another one is lost: the count stays the same, and only the sum of units might change.

I added three checks to the validation. `count(DISTINCT order_id)` on `fact_orders` is 2,829, the same as the number of rows, so no order is duplicated. `count(DISTINCT user_id)` on `silver.users` is 50, so `dim_user` cannot duplicate orders. Joining `fact_orders` back to `silver.orders` on `order_id`, then to `dim_product`, gives 0 orders with a different product. The same check would be needed for the user and the date: `dim_user.user_id` and the `date_key` computed from `ordered_at` must match the silver order. Comparing the aggregates of the star with `orders_by_state_month` for all the rows, and not only the first 10, would also catch keys pointing to the wrong state.

### What is the grain of `fact_orders`? Of `dim_date`?

`fact_orders` has one row per order, identified by `order_id`, like `silver.orders`. `dim_date` has one row per calendar day between the first and the last order, identified by `date_key` in the `YYYYMMDD` format.

### Which assertion fails if `silver.users` contains the same `user_id` twice? Which one fails if an order has no product (`NULL`)?

If a `user_id` is twice in `silver.users`, `dim_user` gets two rows with two different `user_key` for it, and the `LEFT JOIN` of the fact table matches both, so every order of this user is duplicated. `silver_orders == fact_orders` fails, and `silver_units == fact_units` too. If an order has a `NULL` product, `SELECT DISTINCT product` gives a row with a `NULL` product in `dim_product`, but `p.product = o.product` is never true with `NULL`, so the order gets a `NULL` `product_key`. The counts still match, and the `unmatched == 0` assertion fails.

### The surrogate keys are generated with `row_number()`. What happens to `user_key` if `dim_user` is rebuilt after a new user is added? What does it imply for `fact_orders`?

`row_number()` numbers the users in the order of `user_id`, so a new user gets a key in the middle, and every user after it gets a key shifted by one. The keys in `fact_orders` then point to other users, and the old orders are given to the wrong users and states, without any error. `fact_orders` must be rebuilt with every rebuild of `dim_user`. The other option is to keep the existing keys and give only the new users new keys, after the current maximum, with a `MERGE` on `user_id`.

### `dim_user` overwrites the attributes of a user. If a user moves to another state, which state do the past orders show? What would a dimension that keeps the history of the changes need?

The past orders show the new state, since the fact table only has the `user_key`, and the dimension only has the current values. A dimension that keeps the history, a slowly changing dimension of type 2, needs one row per version of the user, with its own `user_key`, a `valid_from` and a `valid_to` date, and usually an `is_current` flag. The fact table then takes the key of the version valid at `ordered_at`, so an old order keeps the state the user had at the time.

### Compare `orders_by_state_month` and the star query which rebuilds it. Which questions does each one answer without a new table, and what does the star cost at query time?

`orders_by_state_month` answers one question, orders, units and buyers by state and month, from 50 rows already computed, but nothing else: by product, by day of the week or by age, it needs a new table. The star answers all these questions by choosing which dimensions to join, and gives the same result for the state and month question. The cost is at query time: each query reads the whole fact table, with one row per order, and joins it to the dimensions, while the gold table is only read. On 2,829 orders it makes no difference, but on millions of orders, the aggregate table is much faster for a question that is asked often.

## Exercises

### 1. Partitioned table

The first run created the table, then failed on my query of the files: `orders_by_state_month` is not partitioned, so its `$files` table has no `partition` column. To run it again, I tried `DROP TABLE` first, and Polaris refused it with a 403: Trino always asks Polaris to purge the files, and purge is disabled in this catalog (`DROP_WITH_PURGE_ENABLED`) ([08-exercise1-drop-refused.txt](trino/evidence/08-exercise1-drop-refused.txt)). I used `CREATE OR REPLACE TABLE` instead. This second run came after exercises 3 and 4, so both tables have 51 rows, with the order of exercise 3 ([08-exercise1.txt](trino/evidence/08-exercise1.txt)).

| Table | Files | Filter on January 2020 |
| ----- | ----- | ---------------------- |
| `orders_by_state_month` | 1 file of 51 rows | input 51 rows, 66.67% filtered |
| `orders_by_state_month_part` | 5 files, one per month: `month_month=2020-01` (17 rows), `2020-02` (10), `2020-03` (13), `2020-04` (10), `2026-12` (1) | input 17 rows, 0% filtered |

Each file of the partitioned table is in a folder named after its month. With the filter on one month, Trino only reads the file of this month, since the month of each file is in the manifests. On the unpartitioned table, it reads the 51 rows and filters them afterwards. On such a small table the duration is not lower, it is even a bit higher with more files, but the input rows show the pruning.

### 2. Cohorts

`gold.cohorts` has 11 rows ([08-exercise2.txt](trino/evidence/08-exercise2.txt)):

| decade | users | orders | avg_units_per_order |
| -----: | ----: | -----: | ------------------: |
| 1910 | 1 | 47 | 3.19 |
| 1930 | 5 | 198 | 3.14 |
| 1940 | 4 | 273 | 3.06 |
| 1950 | 6 | 340 | 3.01 |
| 1960 | 8 | 433 | 3.02 |
| 1970 | 5 | 369 | 2.99 |
| 1980 | 2 | 81 | 2.79 |
| 1990 | 5 | 402 | 3.07 |
| 2000 | 5 | 171 | 2.98 |
| 2010 | 4 | 227 | 3.09 |
| `NULL` | 5 | 288 | 3.12 |

The `NULL` decade is the 5 users with an invalid birthdate: the Spark lab set their `birthdate` to `NULL` and kept the original value in `birthdate_original`. I kept them in a separate row so the totals stay at 50 users and 2,829 orders. The average stays around 3 units per order for every decade, so the age does not change much how much a user buys.

### 3. Insert an order and refresh with `MERGE`

I inserted one order into `silver.orders` by copying the oldest order with a new `order_id` from `uuid()` and `current_timestamp` as `ordered_at`: user `bdd640fb-...` from `KY`, 4 `drink`, on 2026-12-09 ([08-exercise3.txt](trino/evidence/08-exercise3.txt)). The `MERGE` recomputes the aggregate from the silver layer, updates the rows whose numbers changed and inserts the new ones. It wrote 1 row, the new `KY` row for December 2026. The match on the state uses `IS NOT DISTINCT FROM`, so a `NULL` state would match too.

| Version | state_months | orders | units |
| ------- | -----------: | -----: | ----: |
| `FOR VERSION AS OF 868611529618567748`, before the `MERGE` | 50 | 2,829 | 8,615 |
| current, snapshot `5273749012371052871` (`overwrite`) | 51 | 2,830 | 8,619 |
| `silver.orders` | | 2,830 | 8,619 |

The insert went through Polaris, so `silver.orders` now has a new snapshot that the `lab` Hadoop catalog does not know: `lab.silver.orders` still points to `v3.metadata.json` with 2,829 orders. The other gold tables and the star were not refreshed, so they are one order behind the silver layer.

### 4. `optimize`

On `top_products`, `optimize` changed nothing: there is still one data file of 6 rows and 760 bytes, the same three snapshots, and no new commit ([08-exercise4.txt](trino/evidence/08-exercise4.txt)). After the `DELETE` and the `INSERT`, the table has a single small file and no delete files, so there is nothing to merge or to rewrite.

To see what it does when there is something to compact, I ran it on `orders_by_state_month`, which had two files after the `MERGE`: the 50 rows of the creation and the 1 row of exercise 3. `optimize` rewrote them into one file of 51 rows and committed a new snapshot with the `replace` operation. The number of records stays at 51, only the files change. The two old files stay in the bucket, since the previous snapshots still use them for time travel, until `expire_snapshots` and `remove_orphan_files` are run.

### 5. The same aggregation in Spark

I ran the query of `orders_by_state_month` in Spark, with the `polaris` catalog of the Polaris lab as `dev`, in [spark_lab.py](trino/spark_lab.py) ([08-exercise5-spark.txt](trino/evidence/08-exercise5-spark.txt)). Both results have 51 rows, 2,830 orders and 8,619 units, since this run came after exercise 3. A full outer join between the Spark result and the Trino table, on the state and the month, gives 0 rows with a difference. The only visible change is the type of `month`: Spark shows `2020-01-01 00:00:00` without the time zone, in the UTC session, and Trino shows `+00:00`.

## Commit

I committed `pyproject.toml` and `uv.lock` after `uv add trino pandas` with the message of the lab. I synchronised `warehouse/gold` into [lab_trino/gold](../lab_trino/gold) without the `data` folders, which gives 56 metadata files. I left out `warehouse/gold/orders_by_product/`, which is the table of the Polaris lab dropped without purge and not a table of this lab.

Trino, Polaris and PostgreSQL stay deployed. The teardown of the lab is `helm uninstall trino`, then deleting the `trino-polaris-oauth` secret and the `trino-polaris-config` ConfigMap.
