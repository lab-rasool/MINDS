"""AWS Glue job: build the MINDS data lake's curated tables from the newest release of each source.

Reads s3://<lake>/raw/<source>/release=<newest>/ (the releases the ingest function copied) and writes
Parquet to:
- curated/current/<table>/, the newest data (Glue database minds, which Athena queries)
- curated/history/<table>/release=<release>/, every release kept (Glue database minds_history)

The GDC and PDC tables match the self-hosted PostgreSQL tables: same names, rows and column names
(sanitized as DatabaseManager.update() does, lowercased, and cut to PostgreSQL's 63 characters),
with pandas' default NA strings and "'--" read as null. On top of them:
- gdc_files: open-access GDC files, one row per file and case
- idc_series: IDC's series index, with lowercase column names
- cases: one row per patient, with the sources that have data for them ("GDC + PDC", ...)
- files: every GDC file, PDC study report and IDC series, one row per file and patient
"""

import re
import sys

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LAKE = getResolvedOptions(sys.argv, ["lake"])["lake"]
NA = [  # pandas.read_csv's default NA strings, plus GDC's "'--"
    "", "#N/A", "#N/A N/A", "#NA", "-1.#IND", "-1.#QNAN", "-NaN", "-nan", "1.#IND", "1.#QNAN", "<NA>",
    "N/A", "NA", "NULL", "NaN", "None", "n/a", "nan", "null", "'--",
]

spark = (
    SparkSession.builder.config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
    .getOrCreate()
)
s3 = boto3.client("s3")


def newest(source):
    """The newest release of a source that the ingest finished copying, and its files."""
    keys = [
        o["Key"]
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LAKE, Prefix=f"raw/{source}/")
        for o in page.get("Contents", [])
    ]
    releases = [k.split("/")[2].removeprefix("release=") for k in keys if k.endswith("/_SUCCESS")]
    if not releases:
        raise RuntimeError(f"No release of {source} in s3://{LAKE}/raw/{source}/")
    release = max(releases, key=lambda r: [int(n) for n in re.findall(r"\d+", r)])
    prefix = f"raw/{source}/release={release}/"
    return release, [f"s3://{LAKE}/{k}" for k in keys if k.startswith(prefix) and not k.endswith("/_SUCCESS")]


def lowercase(df):
    """DatabaseManager.update()'s column names, lowercased and cut to 63 characters as PostgreSQL does."""
    return df.toDF(*[c.replace(".", "_").replace(" ", "_").replace("-", "_").lower()[:63] for c in df.columns])


def read_tsv(path):
    df = lowercase(spark.read.csv(path, sep="\t", header=True, quote='"', escape='"', multiLine=True))
    return df.select([F.when(F.col(c).isin(NA), None).otherwise(F.col(c)).alias(c) for c in df.columns])


def save(name, df, release=None):
    current = f"s3://{LAKE}/curated/current/{name}/"
    # ponytail: overwrite in place, so a query that runs during the job can fail; write each run to a new
    # folder and repoint the tables if the lake gets queried around the clock
    df.write.mode("overwrite").parquet(current)
    if release:
        spark.read.parquet(current).write.mode("overwrite").parquet(f"s3://{LAKE}/curated/history/{name}/release={release}/")
    return spark.read.parquet(current)


tables = {}
for source in ("gdc_clinical", "gdc_biospecimen", "pdc"):
    release, paths = newest(source)
    for path in paths:
        name = path.rsplit("/", 1)[1].removesuffix(".tsv")
        tables[name] = save(name, read_tsv(path), release)

release, paths = newest("gdc_files")
files = spark.read.json(paths).select(F.explode("cases").alias("case"), "*")
tables["gdc_files"] = save("gdc_files", files.select(
    F.col("case.case_id").alias("case_id"), F.col("case.submitter_id").alias("case_submitter_id"),
    "file_id", "file_name", F.col("file_size").cast("bigint").alias("file_size"), "data_type", "data_category",
    "data_format", "experimental_strategy", "access", "md5sum", "platform",
), release)

release, paths = newest("idc")
tables["idc_series"] = save("idc_series", lowercase(spark.read.parquet(*paths)), release)

# cases: one row per GDC case (with the PDC cases that PDC links to it, and the IDC series of its
# submitter ID, which is how the aggregator matches IDC), per PDC case with no GDC case in MINDS, and
# per IDC patient with no GDC case. Submitter IDs alone would merge unrelated patients: some PDC
# programs number their cases 1, 2, 3...
clinical, pdc_cases, idc = tables["clinical"], tables["pdc_cases"], tables["idc_series"]
gdc_cases = clinical.select(
    F.col("cases_submitter_id").alias("case_submitter_id"), F.col("cases_case_id").alias("gdc_case_id"),
    F.col("project_project_id").alias("project_id"), F.col("cases_primary_site").alias("primary_site"),
    F.col("cases_disease_type").alias("disease_type"),
).distinct()
pdc_linked = pdc_cases.where(F.col("gdc_case_id").isNotNull()).groupBy("gdc_case_id").agg(
    F.first("case_id").alias("pdc_case_id"), F.countDistinct("pdc_study_id").alias("pdc_studies"),
)
idc_patients = idc.groupBy(F.col("patientid").alias("case_submitter_id")).agg(F.count("*").alias("idc_series"))
pdc_only = pdc_cases.join(gdc_cases.select("gdc_case_id"), "gdc_case_id", "left_anti").groupBy(F.col("case_id").alias("pdc_case_id")).agg(
    F.first("case_submitter_id").alias("case_submitter_id"), F.countDistinct("pdc_study_id").alias("pdc_studies"),
    F.first("primary_site", ignorenulls=True).alias("primary_site"), F.first("disease_type", ignorenulls=True).alias("disease_type"),
)
cases = (
    gdc_cases.join(pdc_linked, "gdc_case_id", "left").join(idc_patients, "case_submitter_id", "left")
    .unionByName(idc_patients.join(gdc_cases, "case_submitter_id", "left_anti"), allowMissingColumns=True)
    .unionByName(pdc_only, allowMissingColumns=True)
)
save("cases", cases.select(
    "case_submitter_id", "gdc_case_id", "pdc_case_id", "project_id", "primary_site", "disease_type",
    F.col("gdc_case_id").isNotNull().alias("in_gdc"),
    F.col("pdc_studies").isNotNull().alias("in_pdc"),
    F.col("idc_series").isNotNull().alias("in_idc"),
    F.concat_ws(" + ", F.when(F.col("gdc_case_id").isNotNull(), "GDC"), F.when(F.col("pdc_studies").isNotNull(), "PDC"),
                F.when(F.col("idc_series").isNotNull(), "IDC")).alias("sources"),
    F.coalesce("pdc_studies", F.lit(0)).alias("pdc_studies"),
    F.coalesce("idc_series", F.lit(0)).alias("idc_series"),
))

columns = ["source", "case_submitter_id", "gdc_case_id", "file_id", "file_name", "data_category", "data_type", "file_size"]
gdc_part = tables["gdc_files"].select(F.lit("GDC").alias("source"), "case_submitter_id", F.col("case_id").alias("gdc_case_id"), *columns[3:])
pdc_part = (
    tables["pdc_files"]
    .join(pdc_cases.select("pdc_study_id", "case_submitter_id", "gdc_case_id").distinct(), "pdc_study_id")
    .select(F.lit("PDC").alias("source"), "case_submitter_id", "gdc_case_id", "file_id", "file_name", "data_category",
            F.col("file_type").alias("data_type"), F.col("file_size").cast("bigint").alias("file_size"))
)
idc_part = idc.select(
    F.lit("IDC").alias("source"), F.col("patientid").alias("case_submitter_id"), F.lit(None).cast("string").alias("gdc_case_id"),
    F.col("crdc_series_uuid").alias("file_id"), F.col("seriesinstanceuid").alias("file_name"),
    F.col("collection_id").alias("data_category"), F.col("modality").alias("data_type"),
    (F.col("series_size_mb") * 1024 * 1024).cast("bigint").alias("file_size"),
)
save("files", gdc_part.unionByName(pdc_part).unionByName(idc_part))
