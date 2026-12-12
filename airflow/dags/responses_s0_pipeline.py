"""Generate independently scheduled response promotion and decorator DAGs.

Legacy book/document entries can still use the b0-to-s0 CDF job. Response
promotions share the single-slot ``responses_promotion`` Airflow pool.
Decorators run in ``/opt/decorators-venv``.
"""

from datetime import datetime
from pathlib import Path
from shlex import quote

import yaml
from airflow import DAG
from airflow.operators.bash import BashOperator

CONFIG_PATH = Path(__file__).with_name("responses_s0_pipeline.yaml")
SPARK_CONNECT = "SPARK_CONNECT_URL=sc://spark-connect:15002"
DECORATOR_PYTHON = "/opt/decorators-venv/bin/python"
JOBS = ("cdf", "migrate", "raw_to_silver", "gold", "summary", "ner_nel", "embedding")
# Job name -> decorate_s0.py --decorator value
DECORATOR_NAMES = {"summary": "summary", "ner_nel": "ner_nel", "embedding": "embeddings"}


def load_pipelines() -> list:
    with CONFIG_PATH.open() as config_file:
        return (yaml.safe_load(config_file) or {}).get("pipelines", [])


def command(python: str, script: str, args: list) -> str:
    return " ".join(
        [SPARK_CONNECT, python, f"/opt/spark-apps/{script}"] + [quote(str(a)) for a in args]
    )


def cdf_command(p: dict) -> str:
    checkpoint = p.get("checkpoint_location") or (
        f"s3a://warehouse/checkpoints/{p['target_table'].replace('.', '_')}"
    )
    args = [
        "--source-table", p["source_table"],
        "--target-table", p["target_table"],
        "--checkpoint-location", checkpoint,
        "--merge-key", p.get("merge_key", "_id"),
    ]
    return command("PYTHONPATH=/opt/lakehouse_data/src python", "cdf_b0_to_s0.py", args)


def promotion_command(p: dict, job: str) -> str:
    action = {"migrate": "migrate", "raw_to_silver": "raw-to-silver", "gold": "silver-to-gold"}[job]
    args = [
        action,
        "--raw-table", p["source_table"],
        "--silver-table", p["target_table"],
        "--gold-table", p["gold_table"],
    ]
    if job == "migrate":
        args += [
            "--old-raw-table", p["migrate"]["legacy_raw_table"],
            "--old-silver-table", p["migrate"]["legacy_silver_table"],
        ]
    if job == "gold":
        args += ["--required-columns", ",".join(p["gold"]["required_columns"])]
    return command("python", "responses_pipeline.py", args)


OLLAMA_HOSTS = {
    "summary": "http://ollama-summary:11434",
    "ner_nel": "http://ollama-ner:11434",
}


def decorator_command(p: dict, job: str) -> str:
    section = p.get(job) or {}
    args = [
        "--decorator", DECORATOR_NAMES[job],
        "--table", p["target_table"],
        "--key-column", p.get("merge_key", "_id"),
        "--text-column", p.get("text_column", "text"),
        "--limit", section.get("limit", 100),
    ]
    if job == "embedding":
        args += ["--embedding-api-url", section.get("api_url", "http://embedding-api:8000")]
    else:
        if section.get("model"):
            args += ["--model", section["model"]]
        flag = DECORATOR_NAMES[job].replace("_", "-")
        default_host = OLLAMA_HOSTS[job]
        args += [f"--{flag}-strategy", section.get("strategy", "ollama")]
        args += [f"--{flag}-ollama-host", section.get("ollama_host", default_host)]
    return command(
        f"PYTHONPATH=/opt/lakehouse_data/src {DECORATOR_PYTHON}", "decorate_s0.py", args
    )


def create_dag(p: dict, job: str) -> DAG:
    section = p.get(job) or {}
    if job == "cdf":
        bash = cdf_command(p)
    elif job in ("migrate", "raw_to_silver", "gold"):
        bash = promotion_command(p, job)
    else:
        bash = decorator_command(p, job)
    with DAG(
        dag_id=f"responses_s0_{p['name']}_{job}",
        description=f"{job}: {p['source_table']} -> {p['target_table']}",
        start_date=datetime(2024, 1, 1),
        schedule=None if job == "migrate" else section.get("schedule", p.get("schedule", "@hourly")),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=bool(section.get("paused", False)),
        tags=["spark", "silver", job],
    ) as dag:
        BashOperator(
            task_id=job,
            bash_command=bash,
            **({"pool": "responses_promotion"} if job in ("migrate", "raw_to_silver", "gold") else {}),
        )
    return dag


for pipeline in load_pipelines():
    for job_name in JOBS:
        if job_name not in pipeline:
            continue
        dag_obj = create_dag(pipeline, job_name)
        globals()[dag_obj.dag_id] = dag_obj
