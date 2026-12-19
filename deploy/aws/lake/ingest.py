"""Copy one source's newest release into the MINDS data lake's raw zone (AWS Lambda function).

Event: {"source": "gdc_clinical" | "gdc_biospecimen" | "gdc_files" | "pdc" | "idc", "force": false}.
The release lands under s3://<LAKE_BUCKET>/raw/<source>/release=<release>/, followed by a _SUCCESS
marker. A release that is already there is skipped unless force is set. Returns {"source",
"release", "new"}.

- gdc_clinical, gdc_biospecimen: GDC's clinical and biospecimen exports, the TSVs that MINDS loads
  into PostgreSQL. Each takes GDC about 5 minutes to build, so they're separate runs.
- gdc_files: metadata of every open-access GDC file and its cases, as gzipped JSON lines.
- pdc: PDC's studies, cases, diagnoses and study reports (pdc.py, a link to app/med_minds/pdc.py).
- idc: the IDC series index from the idc-index-data wheel on PyPI.

Standard library and boto3 only.
"""

import functools
import gzip
import hashlib
import json
import os
import shutil
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

import boto3

import pdc

GDC_API = "https://api.gdc.cancer.gov"
GDC_EXPORTS = "https://portal.gdc.cancer.gov/auth/api/v0"
# The cases with open files, as in MINDSUpdater
OPEN_CASES = '{"op":"and","content":[{"op":"in","content":{"field":"files.access","value":["open"]}}]}'
OPEN_FILES = {"op": "=", "content": {"field": "access", "value": ["open"]}}
FILE_FIELDS = (
    "file_id,file_name,file_size,data_type,data_category,data_format,experimental_strategy,"
    "access,md5sum,platform,cases.case_id,cases.submitter_id"
)
PAGE = 50000  # files per request: GDC answers in about 20 seconds

s3 = boto3.client("s3")


def _open(url, data=None, headers=None, tries=5):
    """urlopen, retrying connection errors and HTTP 5xx (GDC's exports return transient 500s)."""
    for attempt in range(tries):
        try:
            return urllib.request.urlopen(urllib.request.Request(url, data, headers or {}), timeout=600)
        except urllib.error.HTTPError as e:
            if e.code < 500 or attempt == tries - 1:
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            if attempt == tries - 1:
                raise
        time.sleep(10 * 2**attempt)


def _json(url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    with _open(url, data, {"Content-Type": "application/json"} if data else None) as response:
        return json.load(response)


def gdc_release():
    version = _json(f"{GDC_API}/status")["data_release_version"]
    return f"{version['major']}.{version['minor']}"


def idc_release():
    return _json("https://pypi.org/pypi/idc-index-data/json")["info"]["version"]


def gdc(export, bucket, prefix, release):
    query = urllib.parse.urlencode({"filters": OPEN_CASES, "size": 0})
    cases = _json(f"{GDC_API}/cases?{query}")["data"]["pagination"]["total"]
    if not cases:
        raise RuntimeError("GDC reports no cases with open files")
    form = urllib.parse.urlencode({"size": cases, "attachment": True, "format": "TSV", "filters": OPEN_CASES}).encode()
    tables = 0
    with _open(f"{GDC_EXPORTS}/{export}", form) as response, tarfile.open(fileobj=response, mode="r|gz") as tar:
        for member in tar:  # streamed, one table in memory at a time (follow_up, the largest, is 250 MB)
            if member.isfile() and member.name.endswith(".tsv"):
                body = tar.extractfile(member).read()
                s3.put_object(Bucket=bucket, Key=prefix + os.path.basename(member.name), Body=body)
                tables += 1
    if not tables:
        raise RuntimeError(f"GDC's {export} export had no tables")


def gdc_files(bucket, prefix, release):
    body = {"filters": OPEN_FILES, "fields": FILE_FIELDS, "format": "JSON", "size": PAGE, "sort": "file_id:asc"}
    count, total = 0, None
    with tempfile.TemporaryFile() as out:
        with gzip.open(out, "wt") as lines:
            while total is None or count < total:
                data = _json(f"{GDC_API}/files", {**body, "from": count})["data"]
                if not data["hits"]:
                    break
                for hit in data["hits"]:
                    lines.write(json.dumps(hit) + "\n")
                count += len(data["hits"])
                total = data["pagination"]["total"]
        if count != total:
            raise RuntimeError(f"GDC listed {total} open files but returned {count}")
        out.seek(0)
        s3.upload_fileobj(out, bucket, prefix + "files.jsonl.gz")


def pdc_tables(bucket, prefix, release):
    with tempfile.TemporaryDirectory() as folder:
        pdc.write_tsv(pdc.fetch(), folder)
        for name in os.listdir(folder):
            s3.upload_file(os.path.join(folder, name), bucket, prefix + name)


def idc(bucket, prefix, release):
    wheel = next(
        u for u in _json(f"https://pypi.org/pypi/idc-index-data/{release}/json")["urls"]
        if u["filename"].endswith(".whl")
    )
    with tempfile.TemporaryFile() as f:
        with _open(wheel["url"]) as response:
            shutil.copyfileobj(response, f)
        f.seek(0)
        if hashlib.file_digest(f, "sha256").hexdigest() != wheel["digests"]["sha256"]:
            raise RuntimeError(f"{wheel['filename']} doesn't match PyPI's checksum")
        with zipfile.ZipFile(f) as z, z.open("idc_index_data/idc_index.parquet") as index:
            s3.upload_fileobj(index, bucket, prefix + "idc_index.parquet")


SOURCES = {  # source: (newest release, copy)
    "gdc_clinical": (gdc_release, functools.partial(gdc, "clinical_tar")),
    "gdc_biospecimen": (gdc_release, functools.partial(gdc, "biospecimen_tar")),
    "gdc_files": (gdc_release, gdc_files),
    "pdc": (pdc.release, pdc_tables),
    "idc": (idc_release, idc),
}


def handler(event, context=None):
    bucket, source = os.environ["LAKE_BUCKET"], event["source"]
    newest, copy = SOURCES[source]
    release = newest()
    prefix = f"raw/{source}/release={release}/"
    done = s3.list_objects_v2(Bucket=bucket, Prefix=prefix + "_SUCCESS", MaxKeys=1)["KeyCount"]
    if done and not event.get("force"):
        return {"source": source, "release": release, "new": False}
    copy(bucket, prefix, release)
    s3.put_object(Bucket=bucket, Key=prefix + "_SUCCESS", Body=b"")
    return {"source": source, "release": release, "new": True}
