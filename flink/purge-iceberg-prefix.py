#!/usr/bin/env python3
"""Delete a MinIO/S3 prefix after Flink DROP TABLE.

Flink Iceberg DROP TABLE removes the catalog entry and leaves warehouse
files on MinIO. Compaction has to purge those prefixes or the warehouse
keeps the old snapshots.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

ENDPOINT = os.environ.get("ICEBERG_S3_ENDPOINT", "http://minio:9000").rstrip("/")
BUCKET = os.environ.get("ICEBERG_S3_BUCKET", "iceberg")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin")
REGION = os.environ.get("AWS_REGION", "us-east-1")
NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _signing_key(secret: str, datestamp: str) -> bytes:
    k_date = _sign(("AWS4" + secret).encode("utf-8"), datestamp)
    k_region = _sign(k_date, REGION)
    k_service = _sign(k_region, "s3")
    return _sign(k_service, "aws4_request")


def s3_request(method: str, path: str, query: str = "", body: bytes = b"") -> bytes:
    now = dt.datetime.now(dt.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    datestamp = now.strftime("%Y%m%d")
    host = urllib.parse.urlparse(ENDPOINT).netloc
    payload_hash = hashlib.sha256(body).hexdigest()
    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        [method, path, query, canonical_headers, signed_headers, payload_hash]
    )
    credential_scope = f"{datestamp}/{REGION}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    signature = hmac.new(
        _signing_key(SECRET_KEY, datestamp),
        string_to_sign.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    url = f"{ENDPOINT}{path}"
    if query:
        url = f"{url}?{query}"
    req = urllib.request.Request(url, data=body or None, method=method)
    req.add_header("Host", host)
    req.add_header("x-amz-date", amz_date)
    req.add_header("x-amz-content-sha256", payload_hash)
    req.add_header(
        "Authorization",
        "AWS4-HMAC-SHA256 "
        f"Credential={ACCESS_KEY}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")
        raise RuntimeError(f"{method} {url} failed: {exc.code} {detail}") from exc


def list_keys(prefix: str) -> list[str]:
    keys: list[str] = []
    token = ""
    while True:
        params = {
            "list-type": "2",
            "prefix": prefix,
        }
        if token:
            params["continuation-token"] = token
        query = urllib.parse.urlencode(sorted(params.items()))
        xml = s3_request("GET", f"/{BUCKET}", query)
        root = ET.fromstring(xml)
        for node in root.findall("s3:Contents", NS) or root.findall("Contents"):
            key_node = node.find("s3:Key", NS)
            if key_node is None:
                key_node = node.find("Key")
            if key_node is not None and key_node.text:
                keys.append(key_node.text)
        truncated = root.find("s3:IsTruncated", NS)
        if truncated is None:
            truncated = root.find("IsTruncated")
        if truncated is None or truncated.text != "true":
            break
        next_token = root.find("s3:NextContinuationToken", NS)
        if next_token is None:
            next_token = root.find("NextContinuationToken")
        token = next_token.text if next_token is not None and next_token.text else ""
        if not token:
            break
    return keys


def delete_key(key: str) -> None:
    encoded = "/".join(urllib.parse.quote(part, safe="") for part in key.split("/"))
    s3_request("DELETE", f"/{BUCKET}/{encoded}")


def purge_prefix(prefix: str) -> int:
    keys = list_keys(prefix)
    for key in keys:
        delete_key(key)
    return len(keys)


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print("usage: purge-iceberg-prefix.py <prefix> [<prefix>...]", file=sys.stderr)
        return 2
    total = 0
    for prefix in argv[1:]:
        deleted = purge_prefix(prefix)
        print(f"purged {deleted} objects under {prefix}")
        total += deleted
    print(f"purged {total} objects")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
