"""Client for the Proteomic Data Commons (PDC) GraphQL API.

It uses only the standard library, so the AWS data lake's ingest function can run it as is.

PDC links most CPTAC and TCGA cases to their GDC case, and MINDS keeps that link as gdc_case_id,
which joins clinical.cases_case_id. (Submitter IDs alone don't identify a patient: some PDC
programs use IDs like "29" in dozens of studies.) MINDS takes each study's cases, demographics and
diagnoses, and its "Protein Assembly" reports: the study-level protein and peptide tables, about
0.1 GB per study. Raw and processed spectra, hundreds of GB per study, are left out.

PDC's firewall answers bursts of requests with a "Human Verification" page (HTTP 405), so this
client sends one request at a time, at most one a second. Each request covers one study: when a
request asks for several studies' cases, PDC returns the same study's cases for all of them (only
their totals differ). A full fetch is about 290 requests.
"""

import csv
import json
import logging
import os
import threading
import time
import urllib.error
import urllib.request

URL = "https://pdc.cancer.gov/graphql"
REPORTS = "Protein Assembly"
LIMIT = 5000  # cases per page; larger than any PDC study, so one page usually covers a study
PAUSE = 1.0  # seconds between the starts of two requests

STUDY = (
    "pdc_study_id study_submitter_id study_name program_name project_name disease_type "
    "primary_site analytical_fraction experiment_type cases_count aliquots_count"
).split()
CASE = "case_id case_submitter_id disease_type primary_site".split()
REFERENCES = "externalReferences{reference_resource_shortname reference_entity_location}"
DEMOGRAPHIC = (
    "demographic_id ethnicity gender race vital_status days_to_birth days_to_death "
    "cause_of_death year_of_birth year_of_death"
).split()
DIAGNOSIS = (
    "diagnosis_id primary_diagnosis tissue_or_organ_of_origin site_of_resection_or_biopsy "
    "tumor_grade tumor_stage age_at_diagnosis morphology classification_of_tumor "
    "progression_or_recurrence"
).split()
FILE = "file_id file_name file_type data_category file_size md5sum".split()

# Table name -> columns. One pdc_cases row per study and case: a case in several studies appears in each.
COLUMNS = {
    "pdc_studies": STUDY,
    "pdc_cases": ["pdc_study_id"] + CASE + ["gdc_case_id"] + DEMOGRAPHIC,
    "pdc_diagnoses": ["pdc_study_id"] + CASE + ["gdc_case_id"] + DIAGNOSIS,
    "pdc_files": ["pdc_study_id"] + FILE,
}


class PDCError(Exception):
    """PDC answered with a GraphQL error or a client error, which a retry won't fix."""


_lock = threading.Lock()
_last = [0.0]


def _pace():
    with _lock:
        wait = _last[0] + PAUSE - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        _last[0] = time.monotonic()


def query(graphql, tries=5):
    """Run a GraphQL query and return its data.

    Connection errors and HTTP 5xx are retried. So is PDC's rate limit (HTTP 429, or 405 with its
    "Human Verification" page), after a longer wait.
    """
    body = json.dumps({"query": graphql}).encode()
    for attempt in range(tries):
        _pace()
        wait = 5 * 2**attempt
        try:
            request = urllib.request.Request(URL, body, {"Content-Type": "application/json"})
            with urllib.request.urlopen(request, timeout=120) as response:
                result = json.load(response)
            if result.get("errors"):
                raise PDCError(result["errors"][0].get("message", "GraphQL error"))
            return result["data"]
        except urllib.error.HTTPError as e:
            if e.code in (405, 429):
                wait = 30 * 2**attempt  # rate limited: back off for longer
            elif e.code < 500:
                raise PDCError(f"HTTP {e.code} {e.reason}") from e
            error = e
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            error = e
        if attempt < tries - 1:
            logging.warning(f"PDC request failed ({error}), retrying in {wait} seconds")
            time.sleep(wait)
    raise error


def _string(value):
    return json.dumps(value)  # a JSON string is a valid GraphQL string literal


def release():
    """PDC's data release, for example "6.6"."""
    return query("{uiDataVersionSoftwareVersion{data_release}}")["uiDataVersionSoftwareVersion"][0]["data_release"]


def study_ids():
    programs = query(
        "{allPrograms(acceptDUA: true){projects{studies{pdc_study_id}}}}"
    )["allPrograms"]
    ids = [s["pdc_study_id"] for p in programs for pr in p["projects"] for s in pr["studies"]]
    return list(dict.fromkeys(ids))


# Paged per-study queries: query name, rows field, nested records, their fields
PAGED = [
    ("paginatedCaseDemographicsPerStudy", "caseDemographicsPerStudy", "demographics", DEMOGRAPHIC),
    ("paginatedCaseDiagnosesPerStudy", "caseDiagnosesPerStudy", "diagnoses", DIAGNOSIS),
]


def _page_graphql(name, rows_field, nested, fields, study_id, offset):
    return (
        f"{name}(pdc_study_id: {_string(study_id)}, offset: {offset}, limit: {LIMIT}, acceptDUA: true)"
        f"{{total {rows_field}{{{' '.join(CASE)} {REFERENCES} {nested}{{{' '.join(fields)}}}}}}}"
    )


def _rest(name, rows_field, nested, fields, study_id, rows):
    """The pages after the first, for a study with more than LIMIT cases."""
    while True:
        page = query("{" + _page_graphql(name, rows_field, nested, fields, study_id, len(rows)) + "}")[name]
        rows += page[rows_field]
        if not page[rows_field] or len(rows) >= (page["total"] or 0):
            return rows


def _gdc_case_id(case):
    """The GDC case that PDC links a case to (from its GDC portal URL), or None."""
    for reference in case.get("externalReferences") or []:
        if reference.get("reference_resource_shortname") == "GDC":
            return (reference.get("reference_entity_location") or "").rstrip("/").rsplit("/", 1)[-1] or None


def _flatten(study_id, cases, nested, fields):
    """One row per case and nested record (a case without any gets one row of nulls)."""
    return [
        {"pdc_study_id": study_id, **{k: case.get(k) for k in CASE}, "gdc_case_id": _gdc_case_id(case),
         **{k: record.get(k) for k in fields}}
        for case in cases
        for record in (case.get(nested) or [{}])
    ]


def study_tables(study_id):
    """One study's rows for each table in COLUMNS, from one request (plus one per extra page)."""
    sid = _string(study_id)
    data = query(
        f"{{study(pdc_study_id: {sid}, acceptDUA: true){{{' '.join(STUDY)}}} "
        + " ".join(_page_graphql(*part, study_id, 0) for part in PAGED)
        + f" filesPerStudy(pdc_study_id: {sid}, data_category: {_string(REPORTS)}, acceptDUA: true){{{' '.join(FILE)}}}}}"
    )
    cases = []
    for name, rows_field, nested, fields in PAGED:
        rows = list(data[name][rows_field])
        if len(rows) < (data[name]["total"] or 0):  # more than one page
            rows = _rest(name, rows_field, nested, fields, study_id, rows)
        cases.append(rows)
    demographics, diagnoses = cases
    return {
        "pdc_studies": (data["study"] or [])[:1],
        "pdc_cases": _flatten(study_id, demographics, "demographics", DEMOGRAPHIC),
        "pdc_diagnoses": _flatten(study_id, diagnoses, "diagnoses", DIAGNOSIS),
        "pdc_files": [{"pdc_study_id": study_id, **f} for f in data["filesPerStudy"] or []],
    }


def fetch():
    """Every PDC study's tables, as {table: rows}. A study that still fails after retrying is
    logged and left out, so one bad study doesn't stop the rest."""
    tables = {name: [] for name in COLUMNS}
    for study_id in study_ids():
        try:
            result = study_tables(study_id)
        except Exception as e:
            logging.error(f"Skipping PDC study {study_id}: {e}")
            continue
        for name, rows in result.items():
            tables[name] += rows
    if not tables["pdc_studies"]:
        raise PDCError("PDC returned no studies")  # don't replace the tables with empty ones
    return tables


def write_tsv(tables, folder):
    """Write each table as <folder>/<table>.tsv, which DatabaseManager.update() loads."""
    for name, rows in tables.items():
        with open(os.path.join(folder, f"{name}.tsv"), "w", newline="") as f:
            writer = csv.DictWriter(f, COLUMNS[name], delimiter="\t", extrasaction="ignore", lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


def signed_url(study_id, file_name):
    """A short-lived download URL for one of a study's files."""
    files = query(
        f"{{filesPerStudy(pdc_study_id: {_string(study_id)}, file_name: {_string(file_name)}, acceptDUA: true)"
        "{signedUrl{url}}}"
    )["filesPerStudy"]
    if not files or not (files[0].get("signedUrl") or {}).get("url"):
        raise PDCError(f"PDC has no download URL for {file_name} in {study_id}")
    return files[0]["signedUrl"]["url"]
