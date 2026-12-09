# Hop Lab: Bronze to Silver with Apache Hop

Roy Homsi, Big Data Framework

[Lab subject](https://github.com/adaltas/ece-bigdata-2026-fall/tree/main/11.hop)

## Environment

The Hop module has three labs: Hop Web in a local container, the deployment of Hop Web on the Onyxia Kubernetes namespace, and the bronze to silver pipelines running on Kubernetes against S3. I used the `apache/hop-web` image, Apache Hop 2.19.0, in all three. For the container lab, I ran Docker Engine in WSL Ubuntu on my laptop. For the two Kubernetes labs, I worked from the Onyxia VSCode service with `kubectl` and the `user-r-homsi-ece` namespace and bucket.

The input is the same bronze data as in the previous labs: `bronze/users.csv` (50 users) and `bronze/orders.csv` (2,830 lines). I downloaded both files from the bucket for the container lab, so that the local runs and the Kubernetes runs read the same bytes.

The project files are in [lab_hop/hop-project](../lab_hop/hop-project), the deployment in [hop-web.yaml](../lab_hop/hop-web.yaml) and [server.xml](../lab_hop/server.xml), and the run logs and query outputs in [labs/hop/evidence](hop/evidence).

## Container lab

I started the `hop-web` container, then registered the `hop-project` project with its home in `/home/hop/hop-project` and the `hop-project-development` environment. The environment points to `${PROJECT_HOME}/hop-project-env.json`. The bronze CSV files go to `data/bronze/` inside the project.

The users pipeline follows the transforms of the lab in order:

- `Text file input` reads `${DATA_ROOT}/bronze/users.csv` with a header line. The address is quoted and contains a line break, so `enclosure_breaks` is enabled, otherwise every user would be split on two rows. `birthdate` is read as a `Date` with the `yyyy-MM-dd` format and the other fields as `String`.
- `String operations` trims `username` and `name`, trims and upper cases `sex`, and trims and lower cases `mail`.
- `Select values` renames `uuid` to `user_id` and `mail` to `email`.
- `Regex evaluation` splits the address with `^([^\n]*)\n(?:(.+), )?.*?([A-Z]{2}) ([0-9]{5})$` into `street`, `city`, `state` and `zip_code`. The city group is optional because the military addresses (`DPO`, `APO`) have no city, and those rows must still go through with an empty city.
- `Filter rows` keeps the rows where `user_id` is not null and `email` contains `@`. The true branch goes to `Parquet file output` in `${DATA_ROOT}/silver/hop/users`, and the false branch goes to `Text file output` in `${DATA_ROOT}/quarantine/users`. The quarantine file is only created when a row is rejected, so it does not appear on a clean run.

`DATA_ROOT` is a pipeline parameter with `${PROJECT_HOME}/data` as default in the container lab. I ran the pipeline with `hop-run.sh`, the [log](hop/evidence/container-silver-users.log) shows 51 lines read, the header included, and 50 rows written to Parquet. No row went to the quarantine.

For the orders, I downloaded the provided `silver-orders.hpl` in the container with `curl`. Its `DATA_ROOT` defaults to the bucket, so I passed `DATA_ROOT=${PROJECT_HOME}/data` at run time. The users pipeline runs first since the orders pipeline reads the silver users to check that every order has a known user. The [log](hop/evidence/container-silver-orders.log) shows 2,829 orders read, 2,829 found in the users lookup and 2,829 written; the unique step removed nothing and no order was quarantined.

I copied `data/silver` out of the container and uploaded the two Parquet files to `silver/hop/` with the Onyxia file browser. The check with DuckDB from VSCode is in [container-verification.txt](hop/evidence/container-verification.txt):

| Output | Result |
| ------ | ------ |
| users  | 50 users, 44 with a city |
| orders | 2,829 orders, 8,615 units, from `2020-01-01 00:02:17.891` to `2020-04-27 20:12:06.167` |

The lab shows 5,000 orders between January 1st and January 5th, but my bronze orders were generated in the uv lab with other parameters, so the count and the dates are different. The lab asks for the same numbers as the Spark lab, which is the case (see the comparison below).

## Deployment on Kubernetes

[hop-web.yaml](../lab_hop/hop-web.yaml) contains the `hop-web-data` PersistentVolumeClaim, the `hop-web` Deployment, the Service and the Ingress. The container mounts the claim on `/home/hop/hop-project`, so the project survives a restart of the pod, and the Tomcat `server.xml` from the `hop-web-server-xml` ConfigMap. The S3 variables come from the `hop-s3` secret through `envFrom`. Since the claim is mounted on the project folder itself, the folder also contains the empty `lost+found` of the volume, which I removed from the copy in the repository. The resources are the ones of the lab: 100m CPU and 512Mi requested, 2 CPU and 2000Mi as limits. [k8s-deployment.txt](hop/evidence/k8s-deployment.txt) shows the running pod and the objects.

The namespace has a quota of 4 CPU and 4Gi in `limits.memory`. Before the deployment, the VSCode service, Polaris and its PostgreSQL already used 4068Mi of it, and the VSCode pod was killed for memory while I was working. I saved the Polaris state and logs, then scaled Polaris and PostgreSQL to 0 replicas and set the VSCode limit to 2000Mi, which leaves exactly 2000Mi for Hop Web. The Polaris part is explained at the end.

The Hop configuration file, `hop-config.json`, is in the web application folder and not on the volume. After the pod restarts, the project files are still there but the project and environment have to be registered again with `hop-conf.sh`.

## Bronze to silver on Kubernetes

I registered the same project in the pod, with two variables in the environment file: `LAB_BUCKET_NAME` set to `user-r-homsi-ece` and `AWS_S3_ENDPOINT` set to `s3.seaweedfs.adm.adaltas.cloud`. The S3 connection is a metadata object named `onyxia` in `metadata/S3ConnectionDefinition/onyxia.json`. It uses the `DEFAULT` authentication, which means Hop reads the AWS credentials from the environment of the pod, so no key is stored in the project. The endpoint is `https://${AWS_S3_ENDPOINT}` with path style access, as SeaweedFS does not serve buckets as subdomains.

With this connection, a path like `onyxia://user-r-homsi-ece/bronze/users.csv` is read from the bucket. The pipelines are the same as in the container, only the default of `DATA_ROOT` changes to `onyxia://${LAB_BUCKET_NAME}`. Both runs are in [k8s-silver-users.log](hop/evidence/k8s-silver-users.log) and [k8s-silver-orders.log](hop/evidence/k8s-silver-orders.log), with the same counts as in the container: 50 users and 2,829 orders written, nothing quarantined. [k8s-s3-outputs.txt](hop/evidence/k8s-s3-outputs.txt) lists the two files in `silver/hop/` and [k8s-duckdb-verification.txt](hop/evidence/k8s-duckdb-verification.txt) gives the same 50 and 44 users and the same 2,829 orders and 8,615 units.

## Comparison with Spark

I compared the Hop outputs with the silver tables of the Spark DataFrame lab in [compare_with_spark.sql](hop/compare_with_spark.sql). The result is in [hop-vs-spark.txt](hop/evidence/hop-vs-spark.txt).

| Check | Hop | Spark |
| ----- | --- | ----- |
| users, with a city, states | 50, 44, 37 | 50, 44, 37 |
| orders, units | 2,829, 8,615 | 2,829, 8,615 |
| first order | `00:02:17.891` | `00:02:17.891488` |
| last order | `20:12:06.167` | `20:12:06.167622` |

The orders are identical once the Spark timestamps are truncated to the millisecond: 0 orders differ. Hop keeps only the first 23 characters of the date with `String cut`, so it truncates instead of rounding, and the `Date` type of Hop has no microseconds anyway.

5 users differ, only on `birthdate`. In the Spark lab, `stg_users` sets the birthdate to null when it is later than the user's first order, and keeps the original value in `birthdate_original` with the `birthdate_is_valid` flag. The Hop users pipeline of the lab does not have this rule and keeps the raw birthdate. The 5 users are the ones with a birthdate in 2022, 2024, 2025 or 2026 (`f94d6204`, `20ac3703`, `48603b32`, `d20f87d0`, `aab612c9`), the other columns are the same.

## Questions

### Why does `Unique rows` need a `Sort rows` before it? What does Spark do instead?

`Unique rows` is a streaming transform: it only compares each row with the previous one. If two copies of the same order are separated by another order, both stay in the output. Sorting by `order_id` puts the copies next to each other, and sorting by `ordered_at` descending inside each order puts the most recent copy first, which is the one `Unique rows` keeps. Without the sort, the result depends on the order of the file.

Spark does not need the rows to be sorted beforehand. `dropDuplicates` or a window with `row_number()` partitioned by `order_id` and ordered by `ordered_at` descending shuffles the rows by a hash of the key, so all the copies of one order end up in the same partition, and the deduplication is done there. The shuffle takes the place of the global sort, and only the rows inside one key are ordered.

### Compare the users pipeline with the `stg_users` DataFrame of the Spark lab

The rules are the same: read the quoted address on two lines, trim the strings, upper case `sex`, lower case the email, rename `uuid` and `mail`, and split the address with the same regular expression, with the optional city for the military addresses. The output has the same 50 users, 44 cities and 37 states.

The differences are in what comes in addition. In Hop, the rejected rows are written to a quarantine file instead of being dropped, and each step is a transform with its own row counts in the log, so I can see where the rows go without writing a query. In Spark, `stg_users` is one chain of DataFrame operations, and my version also adds `username_normalized` and the birthdate check, which needs a join with the first order of each user. That join is possible in Hop with a lookup on the orders, but it is not in the pipeline of the lab, which explains the 5 birthdates above. The Spark job also needs a cluster and a Spark session to start, while the Hop pipeline runs in about one second on 50 users.

## Polaris

I did the Hop lab before the [Polaris lab](lab-08-polaris.md), even if it comes last in the numbering, so Polaris was not deployed yet. I deployed Polaris 1.8.0 with its PostgreSQL chart from November 15th. The first attempts could not reach the Kubernetes API (`connection refused`, then a TLS handshake timeout), and the deployment came up on the 16th. On the 17th, the Spark job through the Polaris REST catalog failed with a 403: the access key used by Polaris did not exist anymore on S3, because the Onyxia credentials are temporary. The logs of these attempts, the state of the cluster and the quota are kept in [labs/polaris/evidence/first-attempt](polaris/evidence/first-attempt).

To make room for Hop Web, Polaris and PostgreSQL were scaled to 0 at the end of this lab. The namespace was cleaned afterwards, so the Polaris used in the [Polaris lab](lab-08-polaris.md) and the [Trino lab](lab-09-trino.md) is a new deployment from scratch.
