"""Integration test against an isolated Spark catalog database."""

import os
import sys
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


@unittest.skipUnless(os.environ.get("RESPONSES_SPARK_INTEGRATION") == "1", "requires isolated Spark integration")
class ResponsesPipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        global pipeline
        import responses_pipeline as pipeline
        from pyspark.sql import SparkSession

        cls.spark = SparkSession.builder.remote("sc://spark-connect:15002").getOrCreate()
        cls.database = "responses_test_" + uuid.uuid4().hex
        cls.spark.sql(f"CREATE DATABASE {cls.database}")
        cls.args = pipeline.parse_args([
            "migrate",
            "--old-raw-table", f"{cls.database}.old_raw",
            "--old-silver-table", f"{cls.database}.old_silver",
            "--raw-table", f"{cls.database}.raw",
            "--silver-table", f"{cls.database}.silver",
            "--gold-table", f"{cls.database}.gold",
        ])

    @classmethod
    def tearDownClass(cls):
        for name in ("raw_promotion_pending", "silver_promotion_pending", "raw", "silver",
                     "gold", "old_raw", "old_silver"):
            cls.spark.sql(f"DROP TABLE IF EXISTS {cls.database}.{name}")
        cls.spark.sql(f"DROP DATABASE {cls.database}")
        cls.spark.stop()

    def test_migration_promotion_and_retry(self):
        spark, args = self.spark, self.args
        pipeline.create_table(spark, args.old_raw_table, pipeline.RAW_COLUMNS)
        pipeline.create_table(spark, args.old_silver_table, pipeline.SILVER_COLUMNS)
        spark.sql(
            f"INSERT INTO {args.old_raw_table} (_id, text) VALUES "
            "('raw-1', 'new text'), ('raw-2', 'new text'), ('raw-3', 'already in silver')"
        )
        spark.sql(
            f"INSERT INTO {args.old_silver_table} (_id, text, summary, ner_nel, "
            "text_embedding_dense, text_embedding_sparse, summary_embedding_dense) VALUES "
            "('silver-1', 'already in silver', 'summary', 'ner', array(float(1)), "
            "map('x', float(1)), array(float(1)))"
        )
        spark.sql(
            f"INSERT INTO {args.old_silver_table} (_id, text) VALUES "
            "('silver-dup', 'already in silver')"
        )
        pipeline.migrate(spark, args)
        with self.assertRaises(RuntimeError):
            pipeline.migrate(spark, args)
        pipeline.require_raw_schema(spark, args.raw_table)
        with self.assertRaisesRegex(RuntimeError, "schema"):
            pipeline.require_raw_schema(spark, args.silver_table)
        self.assertEqual(spark.table(args.raw_table).count(), 3)
        self.assertEqual(spark.table(args.silver_table).count(), 2)

        original_merge = pipeline.merge_by_hash

        def interrupt_after_write(*merge_args):
            original_merge(*merge_args)
            raise RuntimeError("interrupted")

        with patch.object(pipeline, "merge_by_hash", side_effect=interrupt_after_write):
            with self.assertRaisesRegex(RuntimeError, "interrupted"):
                pipeline.raw_to_silver(spark, args)
        self.assertEqual(spark.table(args.raw_table).count(), 3)
        pipeline.raw_to_silver(spark, args)
        self.assertEqual(spark.table(args.silver_table).count(), 2)
        self.assertEqual(spark.table(args.raw_table).count(), 0)

        pipeline.silver_to_gold(spark, args)
        self.assertEqual(spark.table(args.gold_table).count(), 1)
        self.assertEqual(spark.table(args.silver_table).count(), 1)
        spark.sql(
            f"INSERT INTO {args.silver_table} (_id, text, text_hash) "
            "SELECT 'silver-late-dup', text, text_hash FROM "
            f"{args.gold_table} LIMIT 1"
        )
        self.assertEqual(spark.table(args.silver_table).count(), 2)
        pipeline.silver_to_gold(spark, args)
        self.assertEqual(spark.table(args.gold_table).count(), 1)
        self.assertEqual(spark.table(args.silver_table).count(), 1)
        pipeline.raw_to_silver(spark, args)
        self.assertEqual(spark.table(args.raw_table).count(), 0)
        self.assertEqual(spark.table(args.silver_table).count(), 1)
        properties = {
            row["key"]: row["value"]
            for row in spark.sql(f"SHOW TBLPROPERTIES {args.gold_table}").collect()
        }
        self.assertEqual(properties["delta.enableChangeDataFeed"], "true")
        self.assertEqual(properties["delta.deletedFileRetentionDuration"], "interval 1 day")
        args.required_columns = ["text"]

        def update_after_write(*merge_args):
            original_merge(*merge_args)
            spark.sql(f"UPDATE {args.silver_table} SET summary = 'new summary' WHERE text = 'new text'")

        with patch.object(pipeline, "merge_by_hash", side_effect=update_after_write):
            pipeline.silver_to_gold(spark, args)
        self.assertEqual(spark.table(args.gold_table).count(), 2)
        self.assertEqual(spark.table(args.silver_table).count(), 1)
        pipeline.silver_to_gold(spark, args)
        self.assertEqual(spark.table(args.silver_table).count(), 1)


if __name__ == "__main__":
    unittest.main()
