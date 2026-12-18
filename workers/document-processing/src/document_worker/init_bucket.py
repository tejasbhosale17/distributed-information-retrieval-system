import json
import logging
import os

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def ensure_bucket(client, bucket: str) -> None:
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code not in {"404", "NoSuchBucket", "NotFound"} and status != 404:
            raise
        client.create_bucket(Bucket=bucket)
    client.put_bucket_versioning(
        Bucket=bucket,
        VersioningConfiguration={"Status": "Enabled"},
    )


def main() -> None:
    endpoint = os.environ["S3_ENDPOINT"]
    bucket = os.environ["DOCUMENTS_BUCKET"]
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=os.getenv("S3_REGION", "us-east-1"),
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        config=Config(
            connect_timeout=5,
            read_timeout=20,
            retries={"max_attempts": 2, "mode": "standard"},
        ),
    )
    ensure_bucket(client, bucket)
    logging.basicConfig(level=logging.INFO)
    logging.getLogger(__name__).info(
        json.dumps({"event": "bucket_initialized", "bucket": bucket})
    )


if __name__ == "__main__":
    main()
