"""Migrate and promote crawler responses between the raw, silver and gold tables."""

import argparse
import os
import re
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

RAW_COLUMNS = {
    "Created": "string",
    "Updated": "string",
    "Uri": "string",
    "_id": "string",
    "entities": "string",
    "src": "string",
    "src_type": "string",
    "summary": "string",
    "text": "string",
    "_synced_at": "timestamp",
}
SILVER_COLUMNS = {
    **RAW_COLUMNS,
    "ner_nel": "string",
    "text_embedding_dense": "array<float>",
    "text_embedding_sparse": "map<string,float>",
    "summary_embedding_dense": "array<float>",
    "text_hash": "string",
}
DEFAULT_REQUIRED = (
    "text", "summary", "ner_nel", "text_embedding_dense",
    "text_embedding_sparse", "summary_embedding_dense",
)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("migrate", "raw-to-silver", "silver-to-gold"))
    parser.add_argument("--raw-table", default="crawler.responses_raw")
    parser.add_argument("--silver-table", default="crawler.responses_silver")
    parser.add_argument("--gold-table", default="crawler.responses_gold")
    parser.add_argument("--old-raw-table", default="crawler.responses_b0")
    parser.add_argument("--old-silver-table", default="crawler.responses_s0")
    parser.add_argument("--required-columns", default=",".join(DEFAULT_REQUIRED))
    args = parser.parse_args(argv)
    for name in (args.raw_table, args.silver_table, args.gold_table,
                 args.old_raw_table, args.old_silver_table):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){1,2}", name):
            parser.error(f"Invalid table name: {name}")
    args.required_columns = [c.strip() for c in args.required_columns.split(",") if c.strip()]
    if not args.required_columns or any(c not in SILVER_COLUMNS for c in args.required_columns):
        parser.error("required-columns must contain valid silver columns")
    return args


def project(df, columns):
    """Project the documented schema, refusing to discard unexpected fields."""
    names = {name.lower(): name for name in df.columns}
    extra = set(names) - {name.lower() for name in columns}
    if extra:
        raise ValueError(f"Unexpected source columns; update the explicit schema first: {sorted(extra)}")
    for required in ("_id", "text"):
        if required not in names:
            raise ValueError(f"Missing required source column: {required}")
    for name, dtype in columns.items():
        if name.lower() in names:
            actual = df.schema[names[name.lower()]].dataType.simpleString()
            if actual != dtype and actual != "void":
                raise ValueError(f"Unexpected type for {name}: {actual}, expected {dtype}")
    return df.select(*[
        (F.col(f"`{names[name.lower()]}`").cast(dtype) if name.lower() in names
         else F.lit(None).cast(dtype)).alias(name)
        for name, dtype in columns.items()
    ])


def create_table(spark, table, columns, gold=False):
    fields = ", ".join(f"`{name}` {dtype}" for name, dtype in columns.items())
    properties = (
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', "
        "'delta.deletedFileRetentionDuration' = 'interval 1 day', "
        "'responses.pipeline.migrated' = 'true')"
        if gold else "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')"
    )
    spark.sql(f"CREATE TABLE {table} ({fields}) USING DELTA {properties}")


def migrate(spark, args):
    targets = (args.raw_table, args.silver_table, args.gold_table)
    existing = [table for table in targets if spark.catalog.tableExists(table)]
    if existing:
        raise RuntimeError(f"Migration stopped; destination tables already exist: {existing}")
    for source in (args.old_raw_table, args.old_silver_table):
        if not spark.catalog.tableExists(source):
            raise RuntimeError(f"Migration stopped; source table does not exist: {source}")
    raw = project(spark.table(args.old_raw_table), RAW_COLUMNS)
    silver = project(spark.table(args.old_silver_table), SILVER_COLUMNS).withColumn(
        "text_hash", F.sha2(F.col("text"), 256)
    )
    raw_count, silver_count = raw.count(), silver.count()
    create_table(spark, args.raw_table, RAW_COLUMNS)
    raw.write.mode("append").insertInto(args.raw_table)
    create_table(spark, args.silver_table, SILVER_COLUMNS)
    silver.write.mode("append").insertInto(args.silver_table)
    if spark.table(args.raw_table).count() != raw_count or spark.table(args.silver_table).count() != silver_count:
        raise RuntimeError("Migration row counts do not match; reconcile the destinations before retrying")
    create_table(spark, args.gold_table, SILVER_COLUMNS, gold=True)
    print("Migration copied both source tables; original tables were not modified.")


def require_tables(spark, *tables):
    missing = [table for table in tables if not spark.catalog.tableExists(table)]
    if missing:
        raise RuntimeError(f"Required tables are missing; complete migration first: {missing}")


def require_migration(spark, gold_table):
    properties = {
        row["key"]: row["value"]
        for row in spark.sql(f"SHOW TBLPROPERTIES {gold_table}").collect()
    }
    if properties.get("responses.pipeline.migrated") != "true":
        raise RuntimeError(f"Missing completed migration marker on {gold_table}")


def require_raw_schema(spark, raw_table):
    schema = [(field.name, field.dataType.simpleString()) for field in spark.table(raw_table).schema]
    if schema != list(RAW_COLUMNS.items()):
        raise RuntimeError(f"Unexpected raw table schema for {raw_table}: {schema}")
    properties = {
        row["key"]: row["value"]
        for row in spark.sql(f"SHOW TBLPROPERTIES {raw_table}").collect()
    }
    if properties.get("delta.enableChangeDataFeed") != "false":
        raise RuntimeError(f"CDF must be disabled on {raw_table}")


def merge_by_hash(spark, table, source_view):
    spark.sql(
        f"MERGE INTO {table} AS target USING {source_view} AS source "
        "ON target.text_hash = source.text_hash "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def matching_rows(source, destination, columns):
    source, destination = source.alias("source"), destination.alias("destination")
    condition = None
    for column in columns:
        left, right = F.col(f"source.`{column}`"), F.col(f"destination.`{column}`")
        if column == "text_embedding_sparse":
            left, right = F.to_json(left), F.to_json(right)
        comparison = left.eqNullSafe(right)
        condition = comparison if condition is None else condition & comparison
    return source.join(destination, condition, "left_semi")


def match_sql(columns):
    def expression(side, name):
        column = f"{side}.`{name}`"
        return f"to_json({column})" if name == "text_embedding_sparse" else column

    return " AND ".join(
        f"{expression('target', name)} <=> {expression('source', name)}" for name in columns
    )


def stage(spark, table, action, frame):
    """Keep the exact selected rows across retries and destination commits."""
    if not spark.catalog.tableExists(table):
        frame.createOrReplaceTempView("_responses_stage_source")
        spark.sql(
            f"CREATE TABLE {table} USING DELTA "
            f"TBLPROPERTIES ('responses.pipeline.stage' = '{action}') "
            "AS SELECT * FROM _responses_stage_source"
        )
    props = {row["key"]: row["value"] for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    if props.get("responses.pipeline.stage") != action:
        raise RuntimeError(f"Refusing to use unexpected staging table {table}")
    return spark.table(table)


def raw_to_silver(spark, args):
    require_tables(spark, args.raw_table, args.silver_table, args.gold_table)
    require_migration(spark, args.gold_table)
    before = counts(spark, args)
    raw = spark.table(args.raw_table).withColumn("text_hash", F.sha2(F.col("text"), 256))
    existing = (
        spark.table(args.silver_table).select("text_hash")
        .union(spark.table(args.gold_table).select("text_hash"))
        .where(F.col("text_hash").isNotNull()).distinct()
    )
    selected = (
        raw.where(F.col("text_hash").isNotNull() & F.col("_id").isNotNull())
        .join(existing, "text_hash", "left_anti")
        .withColumn("_rank", F.row_number().over(
            Window.partitionBy("text_hash").orderBy(F.col("_id"))
        ))
        .where(F.col("_rank") == 1).drop("_rank")
    )
    stage_table = args.raw_table + "_promotion_pending"
    selected = stage(spark, stage_table, "raw-to-silver", project(selected, SILVER_COLUMNS))
    gold_hashes = spark.table(args.gold_table).select("text_hash").where(F.col("text_hash").isNotNull())
    selected.join(gold_hashes, "text_hash", "left_anti").select(
        *SILVER_COLUMNS
    ).createOrReplaceTempView("_responses_raw_promotion")
    merge_by_hash(spark, args.silver_table, "_responses_raw_promotion")
    destinations = spark.table(args.silver_table).select("_id", "text_hash").union(
        spark.table(args.gold_table).select("_id", "text_hash")
    )
    matching_rows(selected, destinations, ("_id", "text_hash")).createOrReplaceTempView(
        "_responses_raw_delete"
    )
    spark.sql(
        f"MERGE INTO {args.raw_table} AS target USING _responses_raw_delete AS source "
        f"ON {match_sql(RAW_COLUMNS)} "
        "WHEN MATCHED THEN DELETE"
    )
    # Duplicates (hash already in silver or gold, including within this batch)
    # are not moved, but are removed so raw drains.
    (
        spark.table(args.silver_table).select("text_hash")
        .union(spark.table(args.gold_table).select("text_hash"))
        .where(F.col("text_hash").isNotNull()).distinct()
        .createOrReplaceTempView("_responses_known_hashes")
    )
    spark.sql(
        f"MERGE INTO {args.raw_table} AS target USING _responses_known_hashes AS source "
        "ON sha2(target.text, 256) = source.text_hash "
        "WHEN MATCHED THEN DELETE"
    )
    dedupe_silver(spark, args.silver_table)
    spark.sql(f"DROP TABLE {stage_table}")
    print_counts("raw-to-silver", spark, args, before)


def counts(spark, args):
    return {
        name: spark.table(table).count()
        for name, table in (("raw", args.raw_table), ("silver", args.silver_table), ("gold", args.gold_table))
    }


def print_counts(action, spark, args, before):
    after = counts(spark, args)
    summary = ", ".join(f"{k} {before[k]} -> {after[k]}" for k in after)
    print(f"{action} finished: {summary}")


def delete_by_id_hash(spark, table, rows, view):
    rows.select("_id", "text_hash").distinct().createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {table} AS target USING {view} AS source "
        "ON target._id = source._id AND target.text_hash = source.text_hash "
        "WHEN MATCHED THEN DELETE"
    )


def dedupe_silver(spark, silver_table):
    """Keep the most complete row per text hash and delete the other duplicates."""
    silver = spark.table(silver_table).where(F.col("text_hash").isNotNull() & F.col("_id").isNotNull())
    completeness = sum(
        F.col(f"`{c}`").isNotNull().cast("int")
        for c in ("summary", "ner_nel", "text_embedding_dense",
                  "text_embedding_sparse", "summary_embedding_dense")
    )
    ranked = silver.withColumn("_rank", F.row_number().over(
        Window.partitionBy("text_hash").orderBy(completeness.desc(), F.col("_id"))
    )).select("_id", "text_hash", "_rank")
    keep = ranked.where(F.col("_rank") == 1).select("_id", "text_hash")
    # Never delete a row that shares _id and hash with the survivor.
    duplicates = ranked.where(F.col("_rank") > 1).join(keep, ["_id", "text_hash"], "left_anti")
    delete_by_id_hash(spark, silver_table, duplicates, "_responses_silver_duplicates")


def remove_silver_gold_duplicates(spark, args):
    """Delete silver rows whose text hash is already in gold, except the promoted row itself."""
    gold = spark.table(args.gold_table).where(F.col("text_hash").isNotNull())
    duplicates = (
        spark.table(args.silver_table)
        .join(gold.select("text_hash").distinct(), "text_hash", "left_semi")
        .join(gold.select("_id", "text_hash"), ["_id", "text_hash"], "left_anti")
    )
    delete_by_id_hash(spark, args.silver_table, duplicates, "_responses_silver_gold_duplicates")


def silver_to_gold(spark, args):
    require_tables(spark, args.silver_table, args.gold_table)
    require_migration(spark, args.gold_table)
    before = counts(spark, args)
    predicate = F.col("text_hash").isNotNull()
    for column in args.required_columns:
        predicate = predicate & F.col(f"`{column}`").isNotNull()
    selected = (
        spark.table(args.silver_table).where(predicate & F.col("_id").isNotNull())
        .withColumn("_rank", F.row_number().over(
            Window.partitionBy("text_hash").orderBy(F.col("_id"))
        ))
        .where(F.col("_rank") == 1).drop("_rank")
    )
    stage_table = args.silver_table + "_promotion_pending"
    selected = stage(spark, stage_table, "silver-to-gold", selected)
    if selected.count():
        selected.createOrReplaceTempView("_responses_gold_promotion")
        merge_by_hash(spark, args.gold_table, "_responses_gold_promotion")
        matching_rows(selected, spark.table(args.gold_table), SILVER_COLUMNS).createOrReplaceTempView(
            "_responses_silver_delete"
        )
        spark.sql(
            f"MERGE INTO {args.silver_table} AS target USING _responses_silver_delete AS source "
            f"ON {match_sql(SILVER_COLUMNS)} "
            "WHEN MATCHED THEN DELETE"
        )
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        spark.sql(f"VACUUM {args.gold_table} RETAIN 24 HOURS")
    remove_silver_gold_duplicates(spark, args)
    dedupe_silver(spark, args.silver_table)
    spark.sql(f"DROP TABLE {stage_table}")
    print_counts("silver-to-gold", spark, args, before)


def main(argv=None):
    args = parse_args(argv)
    spark = (
        SparkSession.builder.appName(f"responses-{args.action}")
        .remote(os.environ.get("SPARK_CONNECT_URL", "sc://spark-connect:15002"))
        .getOrCreate()
    )
    try:
        {"migrate": migrate, "raw-to-silver": raw_to_silver,
         "silver-to-gold": silver_to_gold}[args.action](spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
