"""Sync documents from a MongoDB collection into the Delta catalog.

The job is intentionally generic and driven entirely by CLI arguments so that
a single script can back many independently scheduled Airflow DAGs, each
pointing at a different MongoDB collection and catalog table.

Processing steps, per run:

1. Ensure the target catalog database exists (created if missing).
2. Read all documents currently in the configured MongoDB collection.
3. Append the documents to the target Delta catalog table (created if
   missing, otherwise appended to).
   With --upsert-key the run is instead an additive, hash-based merge and
   nothing is deleted anywhere.
4. Delete the documents that were successfully added from MongoDB, using the
   exact `_id` values that were read, so documents inserted after the read
   started are left untouched for the next run.
"""

import argparse
import os
import sys
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, NullType, StringType, StructField, StructType

from bson import Binary, ObjectId
from pymongo import MongoClient


def create_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .remote(os.environ.get("SPARK_CONNECT_URL", "sc://spark-connect:15002"))
        .getOrCreate()
    )


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mongo-uri",
        default=os.environ.get("MONGO_URI", "mongodb://mongo:27017"),
        help="MongoDB connection URI (default: %(default)s, or $MONGO_URI)",
    )
    parser.add_argument("--mongo-database", required=True, help="Source MongoDB database")
    parser.add_argument("--mongo-collection", required=True, help="Source MongoDB collection")
    parser.add_argument("--catalog-database", required=True, help="Target Hive catalog database")
    parser.add_argument("--catalog-table", required=True, help="Target Delta catalog table")
    parser.add_argument(
        "--warehouse-root",
        default="s3a://warehouse",
        help="Root S3A path under which catalog databases are created (default: %(default)s)",
    )
    parser.add_argument(
        "--batch-limit",
        type=int,
        default=None,
        help="Optional cap on the number of documents processed in one run",
    )
    parser.add_argument(
        "--partition-timestamp-column",
        default=None,
        help="Derive year/month columns from this timestamp field and partition the Delta table by them",
    )
    parser.add_argument(
        "--upsert-key",
        default=None,
        help="Additive upsert mode: merge on this column, update rows only when the content "
        "hash changed, and never delete from MongoDB or the target table",
    )
    parser.add_argument(
        "--hash-exclude-columns",
        default="",
        help="Comma-separated columns ignored when computing the content hash (e.g. timestamps)",
    )
    parser.add_argument(
        "--delete-synced",
        action="store_true",
        help="With --upsert-key: also delete the source documents from MongoDB once merged (move semantics)",
    )
    parser.add_argument(
        "--json-columns",
        default="",
        help="Comma-separated columns stored as JSON strings (free-form maps whose keys are "
        "not valid Delta column names or vary between documents)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Read and catalog documents but skip deleting them from MongoDB",
    )
    parser.add_argument(
        "--responses-raw",
        action="store_true",
        help="Append to the pre-created responses raw table using its explicit schema, without CDF",
    )
    parser.add_argument(
        "--responses-ready-table",
        default="crawler.responses_gold",
        help="Gold table whose presence marks a completed responses migration",
    )
    return parser.parse_args(argv)


def ensure_catalog_database(spark: SparkSession, catalog_database: str, warehouse_root: str) -> None:
    spark.sql(
        f"CREATE DATABASE IF NOT EXISTS {catalog_database} "
        f"LOCATION '{warehouse_root}/{catalog_database}'"
    )


def replace_void(dtype):
    """Return dtype with NullType (all-null inferred fields) replaced by string, recursively."""

    if isinstance(dtype, NullType):
        return StringType()
    if isinstance(dtype, StructType):
        return StructType([StructField(f.name, replace_void(f.dataType), True) for f in dtype.fields])
    if isinstance(dtype, ArrayType):
        return ArrayType(replace_void(dtype.elementType), True)
    return dtype


def upsert_documents(spark, df, full_table_name: str, key: str, exclude: list) -> None:
    """Additive merge: insert new keys, update only rows whose content hash changed.

    _last_processed_at is refreshed for every processed row; _last_updated_at
    only when the row was inserted or its content actually changed.
    """

    for field in df.schema.fields:
        fixed = replace_void(field.dataType)
        if fixed != field.dataType:
            df = df.withColumn(field.name, F.col(field.name).cast(fixed))

    skip = set(exclude) | {"_synced_at", key}
    hash_cols = sorted(c for c in df.columns if c not in skip)
    df = (
        df.dropDuplicates([key])
        .withColumn(
            "_content_hash",
            F.sha2(F.to_json(F.struct(F.col(key), *[F.col(c) for c in hash_cols])), 256),
        )
        .withColumn("_last_processed_at", F.current_timestamp())
        .withColumn("_last_updated_at", F.current_timestamp())
    )
    if not spark.catalog.tableExists(full_table_name):
        df.write.format("delta").mode("overwrite").saveAsTable(full_table_name)
        print(f"Created {full_table_name} with {df.count()} document(s)")
        return

    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
    df.createOrReplaceTempView("_mongo_upsert_source")
    spark.sql(
        f"""
        MERGE INTO {full_table_name} AS t
        USING _mongo_upsert_source AS s
        ON t.`{key}` <=> s.`{key}`
        WHEN MATCHED AND NOT (t._content_hash <=> s._content_hash) THEN UPDATE SET *
        WHEN MATCHED THEN UPDATE SET t._last_processed_at = s._last_processed_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def delete_synced_documents(mongo_uri: str, mongo_database: str, mongo_collection: str, ids: list) -> int:
    """Delete the given MongoDB _id values now that they are in the catalog."""

    client = MongoClient(mongo_uri, uuidRepresentation="standard")
    try:
        collection = client[mongo_database][mongo_collection]
        # _id may be a string, an ObjectId-like hex, or (for Guid keys) raw
        # binary bytes whose subtype (3 legacy / 4 standard) is not exposed by
        # the connector, so match both subtypes.
        string_ids = []
        for oid in ids:
            if isinstance(oid, (bytes, bytearray)):
                string_ids.append(Binary(bytes(oid), 4))
                string_ids.append(Binary(bytes(oid), 3))
                continue
            string_ids.append(str(oid))
            try:
                string_ids.append(uuid.UUID(str(oid)))
            except ValueError:
                pass
        # Chunk deletes to keep the $in filter list a reasonable size.
        deleted = 0
        chunk_size = 1000
        for start in range(0, len(string_ids), chunk_size):
            chunk = string_ids[start : start + chunk_size]
            result = collection.delete_many({"_id": {"$in": chunk}})
            deleted += result.deleted_count
        return deleted
    finally:
        client.close()


def main(argv=None) -> None:
    args = parse_args(argv)
    # Hive/Delta table identifiers only allow letters, numbers, and
    # underscores (even when quoted), so dots in a configured catalog table
    # name (e.g. "crawler.responses.raw", used for readability) are
    # normalized to underscores for the actual table name.
    table_name = args.catalog_table.replace(".", "_")
    app_name = f"mongo-catalog-sync-{args.mongo_collection}-{table_name}"
    spark = create_spark(app_name)
    try:
        ensure_catalog_database(spark, args.catalog_database, args.warehouse_root)

        read_df = (
            spark.read.format("mongodb")
            .option("connection.uri", args.mongo_uri)
            .option("database", args.mongo_database)
            .option("collection", args.mongo_collection)
            .load()
        )

        if args.batch_limit:
            read_df = read_df.limit(args.batch_limit)

        if args.partition_timestamp_column:
            timestamp = F.to_timestamp(F.col(args.partition_timestamp_column))
            read_df = (
                read_df.withColumn("year", F.year(timestamp))
                .withColumn("month", F.month(timestamp))
            )

        for column in (c.strip() for c in args.json_columns.split(",") if c.strip()):
            if column in read_df.columns:
                read_df = read_df.withColumn(column, F.to_json(F.col(column)))

        read_df = read_df.withColumn("_synced_at", F.current_timestamp()).cache()
        total = read_df.count()
        if total == 0:
            print(f"No documents found in {args.mongo_database}.{args.mongo_collection}; nothing to sync")
            return

        for field in read_df.schema.fields:
            if isinstance(field.dataType, NullType):
                read_df = read_df.withColumn(
                    field.name,
                    F.lit(None).cast("string")
                )

        full_table_name = f"spark_catalog.{args.catalog_database}.{table_name}"
        if args.responses_raw:
            if args.upsert_key or args.partition_timestamp_column:
                raise ValueError("--responses-raw cannot be combined with upsert or partition options")
            for table in (full_table_name, args.responses_ready_table):
                if not spark.catalog.tableExists(table):
                    raise RuntimeError(f"Missing {table}; migrate responses before enabling ingestion")
            from responses_pipeline import RAW_COLUMNS, project, require_migration, require_raw_schema

            require_migration(spark, args.responses_ready_table)
            require_raw_schema(spark, full_table_name)
            source_ids = [row["id"] for row in read_df.select(F.col("_id").alias("id")).collect()]
            project(read_df, RAW_COLUMNS).write.mode("append").insertInto(full_table_name)
            read_df.unpersist()
            if args.dry_run:
                print("Dry run: skipping deletion of synced documents from MongoDB")
                return
            deleted = delete_synced_documents(
                args.mongo_uri, args.mongo_database, args.mongo_collection, source_ids
            )
            print(f"Wrote {total} document(s) to {full_table_name}; deleted {deleted} from MongoDB")
            return

        if args.upsert_key:
            exclude = [c.strip() for c in args.hash_exclude_columns.split(",") if c.strip()]
            source_ids = [row["id"] for row in read_df.select(F.col("_id").alias("id")).collect()]
            upsert_documents(spark, read_df, full_table_name, args.upsert_key, exclude)
            spark.sql(
                f"ALTER TABLE {full_table_name} "
                "SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
            )
            read_df.unpersist()
            if args.delete_synced and not args.dry_run:
                deleted = delete_synced_documents(
                    args.mongo_uri, args.mongo_database, args.mongo_collection, source_ids
                )
                print(f"Upserted {total} document(s) into {full_table_name}; deleted {deleted} from MongoDB")
            else:
                print(f"Upserted {total} document(s) from {args.mongo_collection} into {full_table_name}; MongoDB left untouched")
            return

        # The connector infers "_id" as a plain hex string by default (not a
        # struct with an "oid" field), so read it directly.
        source_ids = [row["id"] for row in read_df.select(F.col("_id").alias("id")).collect()]

        writer = read_df.write.format("delta")
        if args.partition_timestamp_column:
            writer = writer.partitionBy("year", "month")
        if spark.catalog.tableExists(full_table_name):
            writer.mode("append").saveAsTable(full_table_name)
        else:
            writer.mode("overwrite").saveAsTable(full_table_name)
        # Change Data Feed lets downstream jobs (e.g. b0 -> s0) stream changes.
        spark.sql(
            f"ALTER TABLE {full_table_name} "
            "SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print(f"Wrote {total} document(s) from {args.mongo_collection} to {full_table_name}")

        read_df.unpersist()

        if args.dry_run:
            print("Dry run: skipping deletion of synced documents from MongoDB")
            return

        deleted = delete_synced_documents(
            args.mongo_uri, args.mongo_database, args.mongo_collection, source_ids
        )
        print(f"Deleted {deleted} synced document(s) from {args.mongo_database}.{args.mongo_collection}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
