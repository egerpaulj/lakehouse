"""Decorate rows of a Delta silver table with LLM / embedding derived columns.

Decorators (select with --decorator):

* summary     - summarize ``text`` with llm-summary        -> ``summary``
* ner_nel     - NER/NEL with llm-ner-nel, stored as JSON   -> ``ner_nel``
* embeddings  - dense + sparse vectors from the embedding API (BGE-M3, one call)
                                                          -> ``text_embedding_dense``/``_sparse``,
                                                             ``summary_embedding_dense`` (summary: dense only)

Each run decorates up to ``--limit`` rows that are still missing the value, so
runs are idempotent and failed rows are retried on the next run. The LLM
decorators talk to an Ollama instance (model, strategy and host configurable).
Results are merged back into the target by key through Spark Connect.
"""

import argparse
import logging
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, FloatType, MapType, StringType, StructField, StructType

from delta_streaming.metrics import StatsdMetrics

logger = logging.getLogger("decorate_s0")

EMBEDDING_COLUMNS = {
    "text_embedding_dense": ArrayType(FloatType()),
    "text_embedding_sparse": MapType(StringType(), FloatType()),
    "summary_embedding_dense": ArrayType(FloatType()),
}

DECORATORS = ("summary", "ner_nel", "embeddings")


def parse_args(argv=None) -> argparse.Namespace:
    env = os.environ.get
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--decorator", required=True, choices=DECORATORS)
    parser.add_argument("--table", required=True, help="Silver table, e.g. crawler.responses_s0")
    parser.add_argument("--key-column", default="_id")
    parser.add_argument("--text-column", default="text")
    parser.add_argument("--limit", type=int, default=500, help="Max rows decorated per run")
    parser.add_argument("--batch-size", type=int, default=16, help="Rows merged per Delta commit")
    parser.add_argument("--model", default=env("DECORATOR_MODEL"), help="LLM model (summary / ner_nel)")
    parser.add_argument("--summary-strategy", default=env("SUMMARY_STRATEGY", "ollama"), help="Summary inference strategy")
    parser.add_argument("--summary-ollama-host", default=env("SUMMARY_OLLAMA_HOST", "http://ollama-summary:11434"))
    parser.add_argument("--ner-nel-strategy", default=env("NER_NEL_STRATEGY", "ollama"), help="NER/NEL inference strategy")
    parser.add_argument("--ner-nel-ollama-host", default=env("NER_NEL_OLLAMA_HOST", "http://ollama-ner:11434"))
    parser.add_argument("--embedding-api-url", default=env("EMBEDDING_API_URL", "http://embedding-api:8000"))
    return parser.parse_args(argv)


def chunks(items: list, size: int):
    for start in range(0, len(items), size):
        yield items[start : start + size]


def build_summary(args):
    from llm_summary.inference_api.summary_inference import SummaryInferenceProvider

    kwargs = {"strategy": args.summary_strategy, "ollama_host": args.summary_ollama_host}
    if args.model:
        kwargs["model"] = args.model
    provider = SummaryInferenceProvider(**kwargs)

    def run(rows):
        return [{"summary": provider.summarize(text=r["text"]).summary} for r in rows]

    return run, StructType([StructField("summary", StringType())])


def build_ner_nel(args):
    from llm_ner_nel.inference_api.relationship_inference import RelationshipInferenceProvider

    kwargs = {"strategy": args.ner_nel_strategy, "ollama_host": args.ner_nel_ollama_host}
    if args.model:
        kwargs["model"] = args.model
    provider = RelationshipInferenceProvider(**kwargs)

    def run(rows):
        return [
            {"ner_nel": provider.get_relationships(r["text"]).model_dump_json()}
            for r in rows
        ]

    return run, StructType([StructField("ner_nel", StringType())])


def build_embeddings(args):
    import requests

    def encode(texts):
        response = requests.post(
            f"{args.embedding_api_url.rstrip('/')}/embed",
            json={"texts": texts},
            timeout=300,
        )
        response.raise_for_status()
        body = response.json()
        return body["embeddings"], body["sparse_embeddings"]

    def run(rows):
        # Only compute vectors that are missing; keep existing ones.
        todo = []
        for i, r in enumerate(rows):
            if r["text"] and (r["text_embedding_dense"] is None or r["text_embedding_sparse"] is None):
                todo.append((i, "text", r["text"]))
            if r["summary"] and r["summary_embedding_dense"] is None:
                todo.append((i, "summary", r["summary"]))
        dense, sparse = encode([t[2] for t in todo]) if todo else ([], [])
        out = [{name: r[name] for name in EMBEDDING_COLUMNS} for r in rows]
        for (i, prefix, _), d, s in zip(todo, dense, sparse):
            out[i][f"{prefix}_embedding_dense"] = d
            if prefix == "text":
                out[i]["text_embedding_sparse"] = s
        return out

    return run, StructType([StructField(name, dtype) for name, dtype in EMBEDDING_COLUMNS.items()])


BUILDERS = {"summary": build_summary, "ner_nel": build_ner_nel, "embeddings": build_embeddings}

# Rows that still need work, plus the columns the decorator reads.
PENDING = {
    "summary": ("summary IS NULL", ["text"]),
    "ner_nel": ("ner_nel IS NULL", ["text"]),
    "embeddings": (
        "((`{text}` IS NOT NULL AND `{text}` <> '' "
        "AND (text_embedding_dense IS NULL OR text_embedding_sparse IS NULL)) "
        "OR (summary IS NOT NULL AND summary <> '' "
        "AND summary_embedding_dense IS NULL))",
        ["text", "summary", *EMBEDDING_COLUMNS],
    ),
}


def decorate_batch(spark, args, run, schema, key_schema, rows):
    """Run the decorator on rows and MERGE the results into the table.

    Returns (succeeded, failed) row counts.
    """
    results = []
    for row in rows:
        try:
            result = run([row])[0]
        except Exception:
            logger.exception("Decorator %s failed for %s", args.decorator, row["key"])
            continue
        results.append((row["key"], *[result[f.name] for f in schema.fields]))
    if not results:
        return 0, len(rows)

    view = f"_s0_decorated_{args.decorator}"
    full_schema = StructType([key_schema] + schema.fields)
    spark.createDataFrame(results, full_schema).createOrReplaceTempView(view)
    sets = ", ".join(f"target.`{f.name}` = source.`{f.name}`" for f in schema.fields)
    spark.sql(
        f"MERGE INTO {args.table} AS target USING {view} AS source "
        f"ON target.`{args.key_column}` = source.`{args.key_column}` "
        f"WHEN MATCHED THEN UPDATE SET {sets}"
    )
    return len(results), len(rows) - len(results)


def main(argv=None) -> None:
    logging.basicConfig(level=logging.INFO)
    args = parse_args(argv)
    run, schema = BUILDERS[args.decorator](args)
    condition, columns = PENDING[args.decorator]
    condition = condition.format(text=args.text_column)
    select_cols = ", ".join(
        [f"`{args.key_column}` AS key"]
        + [
            f"`{args.text_column}` AS text" if c == "text" else f"`{c}`"
            for c in columns
        ]
    )

    metrics = StatsdMetrics(stream=f"{args.table}_{args.decorator}")
    started_at = time.monotonic()
    spark = (
        SparkSession.builder.appName(f"decorate-{args.decorator}-{args.table}")
        .remote(os.environ.get("SPARK_CONNECT_URL", "sc://spark-connect:15002"))
        .getOrCreate()
    )
    try:
        if args.decorator == "embeddings":
            existing = {c.lower() for c in spark.table(args.table).columns}
            missing = [
                f"`{n}` {t.simpleString()}" for n, t in EMBEDDING_COLUMNS.items() if n not in existing
            ]
            if missing:
                spark.sql(f"ALTER TABLE {args.table} ADD COLUMNS ({', '.join(missing)})")
        text_filter = f"`{args.text_column}` IS NOT NULL AND `{args.text_column}` <> ''"
        where = condition if args.decorator == "embeddings" else f"({condition}) AND {text_filter}"
        pending = [
            r.asDict()
            for r in spark.sql(
                f"SELECT {select_cols} FROM {args.table} WHERE {where} LIMIT {args.limit}"
            ).collect()
        ]
        if args.key_column == "text_hash":
            pending = list({row["key"]: row for row in pending}.values())
        logger.info("%s: %d row(s) to decorate", args.decorator, len(pending))
        metrics.pending(len(pending))

        key_type = spark.table(args.table).schema[args.key_column]
        key_schema = StructField(args.key_column, key_type.dataType)
        done = failed = 0
        for batch in chunks(pending, args.batch_size):
            ok, bad = decorate_batch(spark, args, run, schema, key_schema, batch)
            done += ok
            failed += bad
            metrics.decorated(ok, bad)
            metrics.pending(len(pending) - done - failed)
        metrics.observe_batch_rows(len(pending))
        metrics.observe_batch_duration(time.monotonic() - started_at)
        if failed:
            metrics.batch_failed()
        else:
            metrics.batch_succeeded()
        print(f"Decorated {done}/{len(pending)} row(s) with {args.decorator} in {args.table}")
        if pending and done == 0:
            sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
