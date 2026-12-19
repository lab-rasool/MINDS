"""
Tests for the PDC client and downloader, and for the AWS data lake path (AthenaManager and the
lake manifest).
"""
import io
import json
import os
import urllib.error
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import responses

from app.med_minds import pdc
from app.med_minds.aggregator import Aggregator
from app.med_minds.database import AthenaManager
from app.med_minds.downloader import PDCFileDownloader


@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    sleeps = []
    monkeypatch.setattr(pdc.time, "sleep", sleeps.append)
    monkeypatch.setattr(pdc, "PAUSE", 0)
    return sleeps


def _response(payload):
    response = MagicMock()
    response.__enter__.return_value = io.BytesIO(json.dumps(payload).encode())
    return response


def _http_error(code):
    return urllib.error.HTTPError(pdc.URL, code, "error", {}, None)


class TestQuery:
    def test_backs_off_when_rate_limited(self, no_wait):
        with patch.object(pdc.urllib.request, "urlopen", side_effect=[_http_error(405), _response({"data": {"x": 1}})]):
            assert pdc.query("{x}") == {"x": 1}
        assert no_wait == [30]

    def test_client_error_is_not_retried(self):
        with patch.object(pdc.urllib.request, "urlopen", side_effect=[_http_error(400)]) as urlopen:
            with pytest.raises(pdc.PDCError):
                pdc.query("{x}")
        assert urlopen.call_count == 1

    def test_graphql_error(self):
        payload = {"data": {"a": None}, "errors": [{"message": "a failed"}]}
        with patch.object(pdc.urllib.request, "urlopen", side_effect=lambda *a, **k: _response(payload)):
            with pytest.raises(pdc.PDCError, match="a failed"):
                pdc.query("{a}")


def _study(study_id):
    """A study's response: two cases, one with two diagnoses and one with none."""
    cases = [
        {"case_id": f"{study_id}-c1", "case_submitter_id": "C3L-00001", "disease_type": "LUAD", "primary_site": "Lung",
         "externalReferences": [
             {"reference_resource_shortname": "TCIA", "reference_entity_location": "https://doi.org/10.7937/x"},
             {"reference_resource_shortname": "GDC", "reference_entity_location": "https://portal.gdc.cancer.gov/cases/gdc-1"}]},
        {"case_id": f"{study_id}-c2", "case_submitter_id": "C3L-00002", "disease_type": "LUAD", "primary_site": "Lung"},
    ]
    return {
        "study": [{"pdc_study_id": study_id, "study_name": f"Study {study_id}"}],
        "paginatedCaseDemographicsPerStudy": {"total": 2, "caseDemographicsPerStudy": [
            {**c, "demographics": [{"gender": "female"}]} for c in cases]},
        "paginatedCaseDiagnosesPerStudy": {"total": 2, "caseDiagnosesPerStudy": [
            {**cases[0], "diagnoses": [{"tumor_stage": "I"}, {"tumor_stage": "II"}]},
            {**cases[1], "diagnoses": []}]},
        "filesPerStudy": [{"file_id": f"{study_id}-f", "file_name": f"{study_id}.tsv", "file_size": "10",
                           "data_category": pdc.REPORTS, "md5sum": "abc"}],
    }


def test_fetch_asks_for_one_study_at_a_time_and_skips_failures():
    ids = ["PDC1", "PDC2", "PDC3"]

    def query(graphql):
        if "allPrograms" in graphql:
            return {"allPrograms": [{"projects": [{"studies": [{"pdc_study_id": s} for s in ids]}]}]}
        asked = [s for s in ids if f'"{s}"' in graphql]
        assert len(asked) == 1  # PDC answers several studies' cases with one study's rows
        if asked == ["PDC2"]:
            raise pdc.PDCError("PDC2 failed")
        return _study(asked[0])

    with patch.object(pdc, "query", side_effect=query):
        tables = pdc.fetch()
    assert [s["pdc_study_id"] for s in tables["pdc_studies"]] == ["PDC1", "PDC3"]
    assert len(tables["pdc_cases"]) == 4
    assert len(tables["pdc_diagnoses"]) == 6  # 2 diagnoses + 1 empty row, per study
    assert tables["pdc_diagnoses"][2]["tumor_stage"] is None
    assert [c["gdc_case_id"] for c in tables["pdc_cases"][:2]] == ["gdc-1", None]
    assert [f["file_id"] for f in tables["pdc_files"]] == ["PDC1-f", "PDC3-f"]


def test_study_with_more_cases_than_a_page(monkeypatch):
    monkeypatch.setattr(pdc, "LIMIT", 1)
    full = _study("PDC1")

    def page(name, rows_field, offset):
        return {"total": 2, rows_field: full[name][rows_field][offset:offset + 1]}

    def query(graphql):
        if "study(" in graphql:  # the study's request: the first page of cases and of diagnoses
            return {**full, **{name: page(name, rows_field, 0) for name, rows_field, *_ in pdc.PAGED}}
        name, rows_field = next((n, r) for n, r, *_ in pdc.PAGED if n in graphql)
        assert "offset: 1" in graphql
        return {name: page(name, rows_field, 1)}

    with patch.object(pdc, "query", side_effect=query):
        tables = pdc.study_tables("PDC1")
    assert len(tables["pdc_cases"]) == 2 and len(tables["pdc_diagnoses"]) == 3


def test_write_tsv(temp_dir):
    pdc.write_tsv({"pdc_files": [{"pdc_study_id": "PDC1", "file_id": "f1", "file_name": "a.tsv"}]}, temp_dir)
    table = pd.read_csv(os.path.join(temp_dir, "pdc_files.tsv"), sep="\t")
    assert list(table.columns) == pdc.COLUMNS["pdc_files"]
    assert table.loc[0, "file_id"] == "f1"


def _pdc_file(file_id):
    return {"pdc_file_id": file_id, "file_name": f"{file_id}.tsv", "pdc_study_id": "PDC1",
            "data_category": pdc.REPORTS, "source": "PDC"}


@responses.activate
def test_pdc_downloader_downloads_once_and_links(temp_dir):
    manifest = [
        {"PatientID": "P1", pdc.REPORTS: [_pdc_file("good"), _pdc_file("bad")]},
        {"PatientID": "P2", pdc.REPORTS: [_pdc_file("good")], "Slide Image": [{"id": "gdc-file"}]},
    ]
    with open(os.path.join(temp_dir, "manifest.json"), "w") as f:
        json.dump(manifest, f)
    responses.add(responses.GET, "https://files.example/good.tsv", body=b"protein table")
    responses.add(responses.GET, "https://files.example/bad.tsv", status=500)

    with patch.object(pdc, "signed_url", side_effect=lambda study, name: f"https://files.example/{name}"):
        failed = PDCFileDownloader(temp_dir).process_cases()

    first = os.path.join(temp_dir, "raw", "P1", pdc.REPORTS, "good", "good.tsv")
    second = os.path.join(temp_dir, "raw", "P2", pdc.REPORTS, "good", "good.tsv")
    assert open(second, "rb").read() == b"protein table"
    assert os.path.samefile(first, second)
    assert len(responses.calls) == 1 + 5  # good once, bad five times
    assert [f["file_name"] for f in failed] == ["bad.tsv"]


class TestAthenaManager:
    def _manager(self, states):
        athena, s3 = MagicMock(), MagicMock()
        athena.start_query_execution.return_value = {"QueryExecutionId": "q1"}
        athena.get_query_execution.side_effect = [
            {"QueryExecution": {"Status": {"State": s, "StateChangeReason": "bad SQL"},
                                "ResultConfiguration": {"OutputLocation": "s3://results/minds/q1.csv"}}}
            for s in states
        ]
        s3.get_object.return_value = {"Body": io.BytesIO(b'"case_id","file_size"\n"c1","10"\n"c2",\n')}
        manager = AthenaManager("wg", "minds")
        manager._clients = athena, s3
        return manager, athena, s3

    def test_execute(self):
        manager, athena, s3 = self._manager(["QUEUED", "RUNNING", "SUCCEEDED"])
        with patch("app.med_minds.database.time.sleep"):
            result = manager.execute("SELECT 1")
        athena.start_query_execution.assert_called_once_with(
            QueryString="SELECT 1", WorkGroup="wg", QueryExecutionContext={"Database": "minds"})
        s3.get_object.assert_called_once_with(Bucket="results", Key="minds/q1.csv")
        assert result["file_size"].tolist()[0] == "10" and pd.isna(result["file_size"][1])

    def test_failed_query_raises(self):
        manager, _, _ = self._manager(["FAILED"])
        with pytest.raises(RuntimeError, match="bad SQL"):
            manager.execute("SELECT nonsense")


class FakeLake:
    """Answers the lake manifest's queries from small tables."""

    tables = {
        "gdc_files": pd.DataFrame([
            {"case_id": "c1", "file_id": "g1", "file_name": "a.svs", "file_size": "100", "data_type": "Slide Image",
             "data_category": "Biospecimen", "data_format": "SVS", "experimental_strategy": None,
             "access": "open", "md5sum": "m", "platform": None},
        ]),
        "idc_series": pd.DataFrame([
            {"patientid": "P1", "modality": "CT", "collection_id": "tcga_luad", "studyinstanceuid": "1",
             "seriesinstanceuid": "1.1", "seriesdescription": None, "crdc_series_uuid": "u",
             "series_aws_url": "s3://idc/u/*", "series_size_mb": "2.0", "instancecount": "5"},
        ]),
        "pdc": pd.DataFrame([
            {"gdc_case_id": "c2", "pdc_study_id": "PDC1", "file_id": "p1", "file_name": "r.tsv",
             "file_size": "7", "md5sum": "m", "data_category": pdc.REPORTS},
        ]),
    }

    def execute(self, query, use_status=True):
        for name in ("gdc_files", "idc_series"):
            if f"FROM {name}" in query:
                return self.tables[name]
        return self.tables["pdc"]

    def get_tables(self, use_status=True):
        return pd.Series(["gdc_files", "idc_series", "pdc_cases", "pdc_files"])


def test_lake_manifest(temp_dir):
    cohort = pd.DataFrame({"case_submitter_id": ["P1", "P2"]}, index=["c1", "c2"])
    aggregator = Aggregator(cohort, temp_dir, db=FakeLake())
    aggregator.generate_manifest_from_lake()
    aggregator.add_pdc()

    manifest = {e["PatientID"]: e for e in json.load(open(os.path.join(temp_dir, "manifest.json")))}
    slide = manifest["P1"]["Slide Image"][0]
    assert slide["id"] == "g1" and slide["file_size"] == 100 and "platform" not in slide
    ct = manifest["P1"]["CT"][0]
    assert ct["SeriesInstanceUID"] == "1.1" and ct["file_size"] == 2 * 1024 * 1024 and ct["source"] == "IDC"
    assert manifest["P2"][pdc.REPORTS] == [{
        "pdc_file_id": "p1", "file_name": "r.tsv", "file_size": 7, "md5sum": "m",
        "pdc_study_id": "PDC1", "data_category": pdc.REPORTS, "source": "PDC"}]
