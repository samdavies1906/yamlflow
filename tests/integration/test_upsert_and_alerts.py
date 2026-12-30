"""Database upserts (mode: merge) on Postgres, and post actions / failure alerts through
the moto SNS mock and the Mailpit SMTP relay mock. Run with `make test-integration`."""

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
import requests

pytestmark = pytest.mark.integration

if not os.environ.get("AWS_ENDPOINT_URL"):
    pytest.skip("integration tests need the docker-compose stack", allow_module_level=True)

ROOT = Path(__file__).resolve().parents[2]
SMTP_HOST = os.environ.get("SMTP_HOST", "localhost")
PG = (
    "connection: {adapter: postgres, host: '${PG_HOST:-localhost}', database: shop, "
    "secret: {secret_id: yamlflow/shop_db}}"
)


@pytest.fixture(scope="module")
def spark():
    subprocess.run([sys.executable, str(ROOT / "local" / "mocks" / "seed.py")], check=True)
    from types import SimpleNamespace

    from yamlflow.engine.session import get_spark

    # One session for the module, built as yamlflow builds its own (jars, S3 settings).
    session = get_spark(SimpleNamespace(name="yamlflow-integration"), {})
    yield session
    session.stop()


def _run(write_yaml, text, spark, **kw):
    from yamlflow import start_workflow

    return start_workflow(write_yaml(text), spark=spark, **kw)


# ----------------------------------------------------------------------- upserts
def test_merge_updates_matching_rows_and_inserts_the_rest(write_yaml, spark):
    res = _run(
        write_yaml,
        f"""
name: merge_it
jobs:
  - name: create_table
    extract:
      - {{name: a, type: sql, query: "SELECT * FROM VALUES (1, 'a', 10.0), (2, 'b', 20.0) AS t(id, name, amount)"}}
    load:
      - {{type: database, table: public.merge_it, mode: overwrite, truncate: false, {PG}}}
  - name: upsert
    extract:
      - {{name: b, type: sql, query: "SELECT * FROM VALUES (2, 'B', 25.0), (3, 'c', 30.0) AS t(id, name, amount)"}}
    load:
      - {{type: database, table: public.merge_it, mode: merge, merge_keys: [id], {PG}}}
  - parallel:
      - name: read_back
        extract: [{{name: c, type: database, table: public.merge_it, {PG}}}]
        load: [{{type: temp, table: merged}}]
      - name: leftovers
        extract:
          - name: d
            type: database
            query: "SELECT count(*) AS n FROM information_schema.tables WHERE table_name LIKE 'merge_it_stg_%'"
            {PG}
        load: [{{type: temp, table: leftovers}}]
""",
        spark,
    )
    rows = sorted((r.id, r.name, float(r.amount)) for r in res.output("read_back").collect())
    assert rows == [(1, "a", 10.0), (2, "B", 25.0), (3, "c", 30.0)]
    assert res.output("leftovers").first().n == 0  # the staging table was dropped
    upsert = next(r for r in res.runs if r.job == "upsert" and r.category == "load")
    assert upsert.rows == 2


def test_failed_merge_changes_nothing_and_drops_its_staging_table(write_yaml, spark):
    from yamlflow.errors import StageError

    setup = f"""
name: merge_fail_setup
extract: [{{name: a, type: sql, query: "SELECT 1 AS id, 'a' AS name"}}]
load: [{{type: database, table: public.merge_fail, mode: overwrite, truncate: false, {PG}}}]
"""
    _run(write_yaml, setup, spark)
    # Two input rows with the same key: Postgres refuses to update one row twice.
    with pytest.raises(StageError, match="merge into public.merge_fail failed"):
        _run(
            write_yaml,
            f"""
name: merge_fail
extract: [{{name: a, type: sql, query: "SELECT * FROM VALUES (1, 'x'), (1, 'y') AS t(id, name)"}}]
load: [{{type: database, table: public.merge_fail, mode: merge, merge_keys: id, {PG}}}]
""",
            spark,
        )
    check = _run(
        write_yaml,
        f"""
name: merge_fail_check
jobs:
  - name: rows
    extract: [{{name: a, type: database, table: public.merge_fail, {PG}}}]
    load: [{{type: temp, table: t}}]
  - name: leftovers
    extract:
      - name: d
        type: database
        query: "SELECT count(*) AS n FROM information_schema.tables WHERE table_name LIKE 'merge_fail_stg_%'"
        {PG}
    load: [{{type: temp, table: u}}]
""",
        spark,
    )
    assert [(r.id, r.name) for r in check.output("rows").collect()] == [(1, "a")]
    assert check.output("leftovers").first().n == 0


# ------------------------------------------------------------------ SNS and SMTP
@pytest.fixture
def topic():
    """The seeded topic, with an SQS queue subscribed so tests can read what was sent."""
    import boto3

    sns, sqs = boto3.client("sns"), boto3.client("sqs")
    arn = sns.create_topic(Name="yamlflow-notifications")["TopicArn"]
    url = sqs.create_queue(QueueName=f"it-{os.getpid()}")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    sub = sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint=q_arn)["SubscriptionArn"]

    def received():
        out = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=2)
        return [json.loads(m["Body"]) for m in out.get("Messages", [])]

    yield arn, received
    sns.unsubscribe(SubscriptionArn=sub)
    sqs.delete_queue(QueueUrl=url)


def test_post_actions_publish_to_sns_and_send_email(write_yaml, spark, topic):
    arn, received = topic
    marker = uuid.uuid4().hex[:8]
    _run(
        write_yaml,
        f"""
name: notify_it
extract: [{{name: a, type: sql, query: "SELECT 1 AS id"}}]
load: [{{type: temp, table: t}}]
post_actions:
  - {{name: notify_sns, type: sns, topic_arn: "{arn}", subject: "{{workflow}} loaded {{date}}"}}
  - name: notify_mail
    type: email
    to: [ops@example.com]
    cc: [boss@example.com]
    sender: etl@example.com
    host: "{SMTP_HOST}"
    port: 1025
    subject: "{{workflow}} mail {marker}"
""",
        spark,
    )
    (msg,) = received()
    assert msg["Subject"].startswith("notify_it loaded ")
    assert "Workflow notify_it succeeded" in msg["Message"]
    assert "main  [succeeded]" in msg["Message"]

    # Mailpit caught the email: read it back through its API.
    found = requests.get(
        f"http://{SMTP_HOST}:8025/api/v1/search", params={"query": f"subject:{marker}"}, timeout=10
    ).json()["messages"]
    (mail,) = found
    assert mail["Subject"] == f"notify_it mail {marker}"
    assert mail["From"]["Address"] == "etl@example.com"
    assert [t["Address"] for t in mail["To"]] == ["ops@example.com"]
    assert [c["Address"] for c in mail["Cc"]] == ["boss@example.com"]
    body = requests.get(f"http://{SMTP_HOST}:8025/api/v1/message/{mail['ID']}", timeout=10)
    assert "Workflow notify_it succeeded" in body.json()["Text"]


def test_post_actions_can_be_skipped(write_yaml, spark, topic):
    arn, received = topic
    text = f"""
name: skip_it
extract: [{{name: a, type: sql, query: "SELECT 1 AS id"}}]
load: [{{type: temp, table: t}}]
post_actions: [{{name: notify_sns, type: sns, topic_arn: "{arn}"}}]
"""
    _run(write_yaml, text, spark, post_actions=False)
    assert received() == []


def test_failure_alert_carries_the_stack_and_no_post_actions_run(write_yaml, spark, topic):
    from yamlflow.actions import notify_failure

    arn, received = topic
    text = f"""
name: broken_it
extract: [{{name: a, type: sql, query: "SELECT no_such_column FROM range(1)"}}]
load: [{{type: temp, table: t}}]
post_actions: [{{name: notify_sns, type: sns, topic_arn: "{arn}"}}]
"""
    with pytest.raises(Exception) as info:
        try:
            _run(write_yaml, text, spark)
        except Exception as exc:
            notify_failure(arn, exc)
            raise
    (msg,) = received()  # the alert only: the post action did not run
    assert msg["Subject"].startswith("yamlflow: broken_it failed: ")
    assert "main: failed" in msg["Message"]
    assert "Traceback (most recent call last)" in msg["Message"]
    assert "no_such_column" in msg["Message"]
    assert info.value.result.jobs["main"].status == "failed"


def test_python_post_action_runs_a_script_from_s3(write_yaml, spark):
    import boto3

    s3 = boto3.client("s3")
    key = f"actions/{uuid.uuid4().hex[:8]}.py"
    s3.put_object(
        Bucket="yamlflow-config",
        Key=key,
        Body=b"""
import boto3

def main(ctx, out_key):
    rows = sum(r.rows or 0 for r in ctx.result.runs if r.category == "load")
    body = f"{ctx.name} {ctx.workflow} {ctx.result.jobs['main'].status} {rows}"
    boto3.client("s3").put_object(Bucket="yamlflow-config", Key=out_key, Body=body.encode())
""",
    )
    out_key = key.replace(".py", ".done")
    res = _run(
        write_yaml,
        f"""
name: script_it
extract: [{{name: a, type: sql, query: "SELECT id FROM range(3)"}}]
load: [{{type: s3, format: parquet, path: "s3://yamlflow-data/script-it/{uuid.uuid4().hex[:8]}/"}}]
post_actions:
  - name: write_marker
    type: python
    script_path: s3://yamlflow-config/{key}
    function: main
    kwargs: {{out_key: "{out_key}"}}
""",
        spark,
    )
    body = s3.get_object(Bucket="yamlflow-config", Key=out_key)["Body"].read().decode()
    assert body == "write_marker script_it succeeded 3"
    assert [(a.name, a.status) for a in res.post_actions] == [("write_marker", "succeeded")]
