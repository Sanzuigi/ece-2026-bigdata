.mode box
CREATE TEMP VIEW hop_users AS SELECT * FROM read_parquet(getvariable('bucket') || '/silver/hop/users*.parquet');
CREATE TEMP VIEW hop_orders AS SELECT * FROM read_parquet(getvariable('bucket') || '/silver/hop/orders*.parquet');
CREATE TEMP VIEW spark_users AS SELECT * FROM read_parquet(getvariable('bucket') || '/silver/spark/users.parquet/*.parquet');
CREATE TEMP VIEW spark_orders AS SELECT * FROM read_parquet(getvariable('bucket') || '/silver/spark/orders.parquet/*.parquet');
SELECT 'hop' AS engine, count(*) AS users, count(city) AS with_city, count(DISTINCT state) AS states FROM hop_users
UNION ALL SELECT 'spark', count(*), count(city), count(DISTINCT state) FROM spark_users;
SELECT 'hop' AS engine, count(*) AS orders, sum(quantity) AS units, min(ordered_at) AS first_order, max(ordered_at) AS last_order FROM hop_orders
UNION ALL SELECT 'spark', count(*), sum(quantity), min(ordered_at), max(ordered_at) FROM spark_orders;
SELECT count(*) AS users_differing FROM (
  SELECT user_id, username, name, sex, email, CAST(birthdate AS DATE) AS birthdate, street, city, state, zip_code FROM hop_users
  EXCEPT SELECT user_id, username, name, sex, email, CAST(birthdate AS DATE), street, city, state, zip_code FROM spark_users);
SELECT count(*) AS orders_differing FROM (
  SELECT order_id, user_id, ordered_at, quantity, product FROM hop_orders
  EXCEPT SELECT order_id, user_id, date_trunc('millisecond', ordered_at), quantity, product FROM spark_orders);
DESCRIBE hop_orders;
