"""Create the S3 bucket used by the docker compose example.

This replaces the former `minio/mc` bucket job, because the minio/mc image is
no longer published. It uses only the standard library and signs the request
with AWS Signature Version 4, so it works with any S3 compatible store.
"""

import datetime
import hashlib
import hmac
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://rustfs:9000")
BUCKET = os.environ.get("S3_BUCKET", "neon")
REGION = os.environ.get("S3_REGION", "eu-north-1")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "password")

TIMEOUT_SECONDS = 60
ALREADY_EXISTS_CODES = ("BucketAlreadyOwnedByYou", "BucketAlreadyExists")


def _hmac(key, msg):
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def create_bucket_request():
    """Build a SigV4 signed PUT bucket request."""
    body = (
        '<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<LocationConstraint>{REGION}</LocationConstraint>"
        "</CreateBucketConfiguration>"
    ).encode()

    host = urllib.parse.urlparse(ENDPOINT).netloc
    path = "/" + urllib.parse.quote(BUCKET)
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()

    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_headers = (
        f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    )
    canonical_request = "\n".join(
        ["PUT", path, "", canonical_headers, signed_headers, payload_hash]
    )

    scope = f"{date}/{REGION}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode()).hexdigest(),
        ]
    )

    key = _hmac(("AWS4" + SECRET_KEY).encode(), date)
    for part in (REGION, "s3", "aws4_request"):
        key = _hmac(key, part)
    signature = hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()

    headers = {
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload_hash,
        "Content-Type": "application/xml",
        "Authorization": (
            f"AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        ),
    }
    return urllib.request.Request(
        ENDPOINT.rstrip("/") + path, data=body, headers=headers, method="PUT"
    )


def main():
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while True:
        status, body = None, ""
        try:
            with urllib.request.urlopen(create_bucket_request(), timeout=10) as resp:
                status, body = resp.status, resp.read().decode(errors="replace")
        except urllib.error.HTTPError as e:
            status, body = e.code, e.read().decode(errors="replace")
        except (urllib.error.URLError, OSError) as e:
            body = str(e)

        if status == 200:
            print(f"Bucket '{BUCKET}' created")
            return 0
        if status == 409 and any(
            re.search(f"<Code>{c}</Code>", body) for c in ALREADY_EXISTS_CODES
        ):
            print(f"Bucket '{BUCKET}' already exists")
            return 0

        retryable = status is None or status >= 500
        if not retryable or time.monotonic() >= deadline:
            print(f"Failed to create bucket '{BUCKET}': status={status} body={body}")
            return 1

        print(f"Waiting for S3 endpoint {ENDPOINT} (status={status}): {body[:200]}")
        time.sleep(1)


if __name__ == "__main__":
    sys.exit(main())
