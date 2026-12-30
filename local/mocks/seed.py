"""Create mock S3 buckets, upload sample data + example workflows, create the Secrets
Manager secrets the example's connections use, and the SNS topic its post action
publishes to.

Run inside the app container: `uv run python local/mocks/seed.py`
"""

import json
import os
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[2]
SAMPLE = ROOT / "local" / "mocks" / "sample-data"
DATA_BUCKET = os.environ.get("DATA_BUCKET", "yamlflow-data")
BUCKETS = [DATA_BUCKET, "yamlflow-warehouse", "yamlflow-config"]
# Same login as local/mocks/postgres; the example reads it with `secret: {secret_id: ...}`.
SECRETS = {
    "yamlflow/shop_db": {
        "username": "yamlflow",
        "password": os.environ.get("PG_PASSWORD", "yamlflow"),
    },
    # A plain-text secret: the token the WireMock fx-rates stub expects.
    "yamlflow/fx_api_token": "local-test-token",
}
TOPICS = ["yamlflow-notifications"]


def main() -> None:
    s3 = boto3.client("s3")
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    for bucket in BUCKETS:
        if bucket not in existing:
            s3.create_bucket(Bucket=bucket)
            print(f"created bucket s3://{bucket}")

    for path in sorted(SAMPLE.rglob("*")):
        if path.is_file():
            key = path.relative_to(SAMPLE).as_posix()
            s3.upload_file(str(path), DATA_BUCKET, key)
            print(f"uploaded s3://{DATA_BUCKET}/{key}")

    sm = boto3.client("secretsmanager")
    for name, value in SECRETS.items():
        text = value if isinstance(value, str) else json.dumps(value)
        try:
            sm.create_secret(Name=name, SecretString=text)
            print(f"created secret {name}")
        except sm.exceptions.ResourceExistsException:
            sm.put_secret_value(SecretId=name, SecretString=text)
            print(f"updated secret {name}")

    sns = boto3.client("sns")
    for topic in TOPICS:
        arn = sns.create_topic(Name=topic)["TopicArn"]  # idempotent
        print(f"topic {arn}")

    for path in sorted((ROOT / "examples").glob("*.yaml")):
        s3.upload_file(str(path), "yamlflow-config", f"workflows/{path.name}")
        print(f"uploaded s3://yamlflow-config/workflows/{path.name}")


if __name__ == "__main__":
    main()
