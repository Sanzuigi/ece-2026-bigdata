# Polaris Lab: Govern the Iceberg Tables with Polaris

Roy Homsi, Big Data Framework

[Lab subject](https://github.com/adaltas/ece-bigdata-2026-fall/tree/main/09.polaris)

## Environment

The Polaris module has two labs: the deployment of Polaris with its Helm chart, and the governance of the Iceberg tables of the Spark lab through the Polaris REST catalog. I used the `vscode-pyspark` service with the `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1` image, so Spark 4.1.1 with Scala 2.13 and the `iceberg-spark-runtime-4.1_2.13:1.11.0` package, like in the Spark and Iceberg labs. I patched the statefulset with the limits of the lab, 2 CPU and 2500Mi.

My first attempt was in November and is explained in the Hop report. Polaris was deployed, but the registration failed with a 403 because the S3 key given to Polaris had expired, and Polaris was then scaled to 0 to make room for Hop Web. When I came back to the lab, the namespace had been cleaned: only the VSCode service was left, without Polaris, its PostgreSQL, Hop Web or their volumes, and the S3 credentials of the service had expired too. I refreshed the `default` profile with the script of the S3 profile in Onyxia, as in the S3 lab, then deployed everything again on December 8th. The logs of the first attempt are kept in [labs/polaris/evidence/first-attempt](polaris/evidence/first-attempt).

The deployment files are in [polaris/deployment](../polaris/deployment), the Spark code in [polaris_lab.py](polaris/polaris_lab.py), the script of the second exercise in [silver_reader.sh](polaris/silver_reader.sh), and the outputs in [labs/polaris/evidence](polaris/evidence). The Spark session is the one of the lab, with the `lab` Hadoop catalog and the `polaris` REST catalog. Instead of restarting a notebook kernel, the principal and the part of the lab are given as arguments, and each `spark-submit` starts a new Spark session:

```bash
eval "$(aws configure export-credentials --profile default --format env)"
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
export POLARIS_URI="http://polaris:8181"
export POLARIS_CATALOG="$LAB_BUCKET_NAME"
export AWS_REGION="us-east-1"
set -a; . /home/onyxia/.polaris-credentials.env; set +a
spark-submit --driver-memory 1500m \
  --conf spark.ui.showConsoleProgress=false \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 \
  labs/polaris/polaris_lab.py dev register
```

The other runs are `dev create`, `analyst read`, `dev snapshots`, `dev exercise1`, `dev gold`, `silver_analyst exercise2` and `dev cleanup`.

## Deployment

I created the `Chart.yaml`, `values.yaml`, `bootstrap-job.yaml` and `polaris-db-secret.yaml` files of the lab, then the `polaris-config` ConfigMap and the `polaris-credential` and `polaris-s3` secrets. `helm upgrade --install` took 3 minutes 15 seconds. PostgreSQL started first, the `polaris-bootstrap` init container bootstrapped the `POLARIS` realm, then the `polaris-bootstrap` job created the principals, roles and catalog in 43 seconds. The health endpoint answers `UP` ([01-deployment.txt](polaris/evidence/01-deployment.txt)).

The job prints the credentials of `dev` and `analyst` only once, when the principals are created. I extracted them with the `jq` command of the lab into `/home/onyxia/.polaris-credentials.env`, which is outside the repository, and removed them from the copy of the job logs in the evidence.

With Polaris running, the namespace uses 2750m of the 4 CPU and 3268Mi of the 4Gi of `limits.memory`. Hop Web cannot run at the same time with the VSCode service at 2500Mi.

The checks of the advanced section are in [02-rbac.txt](polaris/evidence/02-rbac.txt). The `user-r-homsi-ece` catalog is `INTERNAL`, with `s3://user-r-homsi-ece/warehouse/` as default base location and as the only allowed location. The storage configuration has `stsUnavailable` set to `true` and path style access, since the bucket is on SeaweedFS and Polaris cannot vend temporary credentials. The RBAC chain is the one of the lab:

| Principal | Principal role  | Catalog role          | Privileges on the catalog                                                    |
| --------- | --------------- | --------------------- | ---------------------------------------------------------------------------- |
| `dev`     | `data_engineer` | `catalog_contributor` | `CATALOG_MANAGE_ACCESS`, `CATALOG_MANAGE_METADATA`, `CATALOG_MANAGE_CONTENT` |
| `analyst` | `data_analyst`  | `catalog_reader`      | `TABLE_READ_DATA`, `TABLE_READ_PROPERTIES`, `CATALOG_READ_PROPERTIES`        |

Polaris also creates `service_admin` and `catalog_admin` by itself, which is why they appear in the lists.

## SparkSession with the Polaris catalog

The session prints `org.apache.hadoop.fs.s3a.S3AFileSystem` for `spark.hadoop.fs.s3.impl`, so the `s3://` paths written by Polaris are read with S3A. `SHOW NAMESPACES IN lab` returns `silver` and `SHOW NAMESPACES IN polaris` returns nothing, since the catalog was just created ([03-register-dev.txt](polaris/evidence/03-register-dev.txt)).

### Which component answered each of the two `SHOW NAMESPACES` commands? How can you tell?

For `lab`, nobody else than Spark answered. The Hadoop catalog is a library inside the Spark driver: it lists the folders under `s3a://user-r-homsi-ece/warehouse` and every folder is a namespace, so it finds `silver`. For `polaris`, the Iceberg REST client of Spark sent a request to `http://polaris:8181/api/catalog`, and Polaris answered from its own database in PostgreSQL.

The two answers show it: the bucket is the same, but `lab` sees `silver` and `polaris` sees nothing, because Polaris only knows the namespaces created through it. The analyst also makes it clear, since `SHOW NAMESPACES IN polaris` fails for it with a `ForbiddenException` that comes from Polaris (`not authorized for op LIST_NAMESPACES`), while the `lab` catalog does not check anything.

### Where is the credential used: in the Spark session, in the bucket, or in a request to Polaris?

The credential is set in the Spark session, but it is only used in the requests to Polaris. The REST client sends the `clientId:clientSecret` pair to the token endpoint, `/api/catalog/v1/oauth/tokens`, with the `PRINCIPAL_ROLE:ALL` scope, and gets a bearer token that goes with every catalog request. Polaris uses this token to know which principal is calling and which roles to check. The bucket never sees it: the files are read and written by `HadoopFileIO` with the S3A keys of the session, because there is no credential vending on this storage.

## Register the Silver table in Polaris

`version-hint.text` contains `3` and not `1` like in the subject. The orders table has three metadata files since the DataFrame lab, with the append and the rollback of the exercise, so I registered `v3.metadata.json`:

| Result | Value |
| ------ | ----- |
| `current_snapshot_id` | `1752134345965458086` |
| `total_records_count`, `total_data_files_count` | 2,829 and 1 |
| `polaris.silver.orders`, `lab.silver.orders` | 2,829 and 2,829 orders |

The subject expects 5,000 orders, but my bronze orders were generated in the uv lab with other parameters, and 2,829 is the count of the Spark lab.

### What did `register_table` write, in Polaris and in the bucket?

In Polaris, the registration created the `silver.orders` table entity in the `silver` namespace, with a pointer to `v3.metadata.json`. This is stored in PostgreSQL. In the bucket, nothing was written: there are 10 objects under `warehouse/silver/orders/` before and after the call, and the difference is empty ([before](polaris/evidence/03-bucket-before-register.txt), [after](polaris/evidence/03-bucket-after-register.txt)). The metadata log of the table, read through Polaris, still lists only `v1`, `v2` and `v3`, so Polaris did not even rewrite the metadata, it only adopted the file of the Spark lab.

### Why is it dangerous to keep writing to this table through the `lab` catalog once it is registered in `polaris`?

The two catalogs now have two different pointers to the same table. A commit through `lab` would write `v4.metadata.json` and move `version-hint.text`, but Polaris would still point to `v3`, so everybody reading through Polaris would read an old version without any error. If someone then commits through Polaris, the new metadata is built from `v3`, and the table has two histories that each ignore the commits of the other. It gets worse with maintenance: expiring the snapshots from one catalog can delete data files that the other catalog still references. The Iceberg commit is only atomic inside one catalog, so the table must have one owner, which is Polaris from now on.

## Create tables as `dev`

`SHOW TABLES IN polaris.silver` lists `orders`, and the snapshots read through Polaris are the two of the Spark lab: the `overwrite` `1752134345965458086` and the `append` `8379743578759389038` of October 26th ([04-create-dev.txt](polaris/evidence/04-create-dev.txt)). The current snapshot is the overwrite, because the append was rolled back in the DataFrame lab.

`createOrReplace` from `lab.silver.users` created `polaris.silver.users` with 50 users. The listing of `warehouse/silver/` went from 15 to 19 objects ([04-bucket-after-create.txt](polaris/evidence/04-bucket-after-create.txt)).

### Where did Polaris store the files for `silver.users`, and why?

Polaris stored the table in `s3://user-r-homsi-ece/warehouse/silver/users/`, with a new data file under `data/`, and a metadata file `00000-7f3323fc-....metadata.json`, a manifest and a manifest list under `metadata/`. Polaris builds the location of a new table from the default base location of the catalog, then the namespace, then the table name. It must also be inside the allowed locations, which is `warehouse/` here.

This is the same folder as the Hadoop table `lab.silver.users`, because the Hadoop catalog uses the same `warehouse/<namespace>/<table>` layout. Nothing was overwritten, since the data files have unique names and the two catalogs name their metadata differently: `v1.metadata.json` with `version-hint.text` for Hadoop, and `00000-<uuid>.metadata.json` for Polaris. Still, the folder now holds two tables that do not know about each other, and a cleanup of orphan files from one side would see the files of the other side as orphans.

### What is the difference between "registered" and "created through Polaris" for the data files?

For `silver.orders`, the data files and the metadata were written by the Hadoop catalog in the Spark lab. Polaris did not write or copy anything, it only took over the pointer, and the same files are reachable from both catalogs. For `silver.users`, Spark read the Hadoop table and wrote the 50 rows again in a new Parquet file, and the commit went through Polaris, which wrote its own metadata. It is a copy: `lab.silver.users` still exists on its own `v1` with its own data file, and only Polaris knows the new table.

## Schema change as `dev`

`ALTER TABLE polaris.silver.users ADD COLUMN country STRING` added `country` at the end of the 13 columns of the Spark lab. The metadata log of the table has a second entry after the change.

### Which metadata file records the change? Is it the same file that `register_table` pointed to?

The change is recorded in `00001-ec756b96-7277-4777-b1e7-b84101cdffff.metadata.json`, a new file next to `00000-...` and not a modification of it, since Iceberg metadata files are never rewritten. It is not the file that `register_table` pointed to either: that one was `v3.metadata.json` of the orders table, which this statement does not touch. Spark sent the update to Polaris, which wrote the new metadata file with the new schema and moved its pointer to it.

### Which privilege does Polaris check for this statement?

Polaris checks the `ADD_TABLE_SCHEMA` operation, the same name that appears in the error of the analyst below. It is a change of the table metadata, so it needs `TABLE_WRITE_PROPERTIES` on the table. `dev` has it through `CATALOG_MANAGE_CONTENT`, which contains all the table metadata privileges and also `TABLE_WRITE_DATA`.

## Read as the analyst

With `analyst`, the reads work: `SHOW TABLES IN polaris.silver` lists `orders` and `users`, the group by product returns the 2,829 orders, and `polaris.silver.users` returns 50 users ([05-read-analyst.txt](polaris/evidence/05-read-analyst.txt)):

| product | orders |
| ------- | -----: |
| croissant | 491 |
| drink | 484 |
| brioche | 468 |
| cookie | 466 |
| donut | 462 |
| bread | 458 |

The writes fail with a `ForbiddenException` from Polaris:

| Statement | Error |
| --------- | ----- |
| `INSERT INTO polaris.silver.orders ...` | `Principal 'analyst' with activated PrincipalRoles '[data_analyst]' and activated grants via '[data_analyst, catalog_reader]' is not authorized for op ADD_TABLE_SNAPSHOT` |
| `ALTER TABLE polaris.silver.users ADD COLUMN phone STRING` | `... is not authorized for op ADD_TABLE_SCHEMA` |
| `SHOW NAMESPACES IN polaris` | `... is not authorized for op LIST_NAMESPACES` |

The last one is not asked in the lab, but it shows that `catalog_reader` cannot list the namespaces of the catalog, only the tables of a namespace it knows.

### Which privilege is missing for the `INSERT`? Which privileges does `catalog_reader` provide?

The `INSERT` needs `TABLE_WRITE_DATA`, since it adds a snapshot to the table. `catalog_reader` provides `TABLE_READ_DATA`, `TABLE_READ_PROPERTIES` and `CATALOG_READ_PROPERTIES`, all granted on the catalog, so they apply to every namespace and table in it, but none of them allows a write.

The order of the logs is interesting: Spark first wrote the Parquet file of the new row with the S3A keys, then asked Polaris to commit, and only then the commit was refused and Spark aborted the write. Polaris refuses the commit, not the writing of the file. Iceberg deleted the file when aborting, and the bucket listing after the analyst runs is the same as before ([05-bucket-after-analyst.txt](polaris/evidence/05-bucket-after-analyst.txt)).

### Did the failed `INSERT` create a snapshot?

No. Back with `dev`, `polaris.silver.orders.snapshots` still has the same two snapshots and the table still has 2,829 orders ([06-snapshots-dev.txt](polaris/evidence/06-snapshots-dev.txt)). A snapshot only exists once the commit is accepted by the catalog.

## Commit the Iceberg table metadata

I synchronised `warehouse/` from the bucket, without the Parquet files that are ignored by Git anyway. `git status` showed the four new files of `silver.users`: the metadata files `00000-...` and `00001-...`, the manifest and the manifest list. The orders metadata did not change, since the registration did not write anything. I committed them with the message of the lab, then synchronised again after the first exercise for its `00002-...` file. The files of the gold table stayed out of the repository since the lab only asks for the silver metadata.

## Exercises

### 1. Remove the `country` column

`ALTER TABLE polaris.silver.users DROP COLUMN country` gives back the 13 columns. The snapshots of the table did not change, there is still only the `overwrite` `2511847925106453635` of the `createOrReplace`, but the metadata log went from 2 to 3 files with `00002-0db2bae3-....metadata.json` ([07-exercise1-dev.txt](polaris/evidence/07-exercise1-dev.txt)).

It is a metadata operation because no data file is touched. The Parquet file written by `createOrReplace` never had a `country` column, and Iceberg reads the columns by field id, so removing a column from the schema is enough for readers to stop seeing it. In the new metadata file, the table has two schemas, `0` and `1`, and the current schema is `0` again ([07-exercise1-metadata.txt](polaris/evidence/07-exercise1-metadata.txt)): the schema without `country` is the same as the first one, so Iceberg reused it instead of creating a third one.

### 2. A `silver_reader` catalog role

I created the role with the management API as `root`, in [silver_reader.sh](polaris/silver_reader.sh). The privileges are granted on the `silver` namespace and not on the catalog: `NAMESPACE_READ_PROPERTIES`, `TABLE_LIST`, `TABLE_READ_PROPERTIES` and `TABLE_READ_DATA`. To test it cleanly, I created a separate principal `silver_analyst` with its own principal role `silver_analyst_role`, which is granted `silver_reader` ([08-silver-reader-setup.txt](polaris/evidence/08-silver-reader-setup.txt)). Its credential is added to the same env file as the others.

As `dev`, I created the `gold` namespace and a `gold.orders_by_product` table from `silver.orders` ([09-gold-dev.txt](polaris/evidence/09-gold-dev.txt)), then ran the checks as `silver_analyst` ([10-exercise2-silver-analyst.txt](polaris/evidence/10-exercise2-silver-analyst.txt)):

| Statement as `silver_analyst` | Result |
| ----------------------------- | ------ |
| `SHOW TABLES IN polaris.silver` | `orders`, `users` |
| `SELECT count(*) FROM polaris.silver.orders` | 2,829 |
| `SELECT count(*) FROM polaris.silver.users` | 50 |
| `SHOW TABLES IN polaris.gold` | refused, `LIST_TABLES` |
| `SELECT * FROM polaris.gold.orders_by_product` | refused, `LOAD_TABLE` |
| `INSERT INTO polaris.silver.orders ...` | refused, `ADD_TABLE_SNAPSHOT` |
| `SHOW NAMESPACES IN polaris` | refused, `LIST_NAMESPACES` |

The grants on a namespace apply to the tables inside it, so `silver_analyst` can read the two silver tables without any grant on the tables themselves, and nothing outside `silver`. It cannot list the namespaces either, since this needs a privilege on the catalog, so it has to know the name of `silver` to use it. This is the intended restriction, but it would be a problem for a BI tool that discovers the namespaces by itself.

## What Polaris enforces, and what it cannot enforce on this storage

Polaris decides who can see a table, load its metadata and commit a new version, and the errors above all come from Polaris refusing one of these operations. It cannot decide who can read or write the files. Without credential vending, every principal reads the files with the same S3 keys of the Spark session, which belong to my Onyxia user and give access to the whole bucket. The analyst cannot commit through Polaris, but with these keys anyone using its session could read the Parquet files of the gold table directly, or write files in the bucket, and the `lab` Hadoop catalog still reads the same tables without any check. The failed `INSERT` shows it well: the file was written to S3 before Polaris refused the commit.

To really enforce the roles on the data, Polaris would need to give each request temporary credentials limited to the location of the table, which requires STS on the storage, and the clients would need no other key to the bucket.

## Cleanup

As `dev`, I dropped `gold.orders_by_product`, `silver.users` and the `gold` namespace, and kept `silver.orders` for the Trino lab ([11-cleanup-dev.txt](polaris/evidence/11-cleanup-dev.txt)). `polaris` now has only the `silver` namespace with `orders`, which still has 2,829 orders. `DROP TABLE` without `PURGE` only removes the entry in Polaris: the files of `silver.users` are still in the bucket ([11-bucket-after-cleanup.txt](polaris/evidence/11-bucket-after-cleanup.txt)), and `lab.silver.users` is untouched since it uses its own `v1.metadata.json`. The `silver_reader` role and the `silver_analyst` principal are kept as the result of the exercise. Polaris and PostgreSQL stay deployed for the Trino lab.
