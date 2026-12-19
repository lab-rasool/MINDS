"""
Tests for the downloader classes (GDCFileDownloader, IDCFileDownloader, TCIAFileDownloader).
"""
import json
import os
import pytest
import requests
import responses
from unittest.mock import MagicMock, patch
from app.med_minds.downloader import (
    DownloadError,
    GDCFileDownloader,
    IDCFileDownloader,
    TCIAFileDownloader
)


class TestGDCFileDownloader:
    """Tests for GDCFileDownloader class."""

    def test_init(self, temp_dir, sample_manifest_file):
        """Test GDCFileDownloader initialization."""
        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4)

        assert downloader.BASE_URL == "https://api.gdc.cancer.gov/"
        assert downloader.DATA_ENDPOINT == "data"
        assert downloader.DATA_DIR == temp_dir
        assert downloader.MAX_WORKERS == 4
        assert len(downloader.manifest) > 0

    def test_init_with_filters(self, temp_dir, sample_manifest_file):
        """Test initialization with include/exclude filters."""
        downloader = GDCFileDownloader(
            temp_dir,
            MAX_WORKERS=4,
            include=["CT", "MR"],
            exclude=["Slide Image"]
        )

        assert downloader.include == ["CT", "MR"]
        assert downloader.exclude == ["Slide Image"]

    @responses.activate
    def test_download_files_success(self, temp_dir, sample_manifest_file):
        """Test successful file download."""
        responses.add(
            responses.POST,
            "https://api.gdc.cancer.gov/data",
            body=b"test file content",
            status=200,
            headers={'Content-Disposition': 'filename=test.bam'}
        )

        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4)
        downloader.download_files('file-uuid-1', 'case-1')

        with open(os.path.join(temp_dir, "test.bam"), "rb") as f:
            assert f.read() == b"test file content"
        assert not os.path.exists(os.path.join(temp_dir, "test.bam.part"))

    @responses.activate
    def test_download_files_retry(self, temp_dir, sample_manifest_file):
        """Test that a response without a file name fails without retrying."""
        responses.add(
            responses.POST,
            "https://api.gdc.cancer.gov/data",
            body=b"test content",
            status=200
            # No Content-Disposition header
        )

        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4)
        with pytest.raises(DownloadError):
            downloader.download_files('file-uuid-1', 'case-1')
        assert len(responses.calls) == 1

    @responses.activate
    def test_download_files_gives_up_after_five_tries(self, temp_dir, sample_manifest_file):
        """Test that a server error is retried 5 times, then raised."""
        responses.add(responses.POST, "https://api.gdc.cancer.gov/data", status=503)

        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4)
        with pytest.raises(requests.exceptions.HTTPError):
            downloader.download_files(['file-uuid-1'], 'case-1')
        assert len(responses.calls) == 5

    def test_failed_download_is_reported_and_the_rest_still_download(self, temp_dir, caplog):
        """Test that a download that can't succeed is logged at the end without stopping the others,
        and that a rerun asks only for it."""
        manifest = [
            {"PatientID": "TCGA-01", "gdc_case_id": "case-1",
             "Aligned Reads": [{"id": "bam-1", "file_name": "a.bam"}],
             "Clinical Supplement": [{"id": "xml-1", "file_name": "a.xml"}]},
            {"PatientID": "TCGA-02", "gdc_case_id": "case-2",
             "Clinical Supplement": [{"id": "xml-2", "file_name": "b.xml"}]}]
        with open(os.path.join(temp_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)
        names = {"bam-1": "a.bam", "xml-1": "a.xml", "xml-2": "b.xml"}
        requested = []

        def gdc(request):
            (ids,) = json.loads(request.body)["ids"]
            requested.extend(ids)
            if ids == ["bam-1"]:
                return 403, {}, b"Forbidden"  # controlled access
            return 200, {"Content-Disposition": f"filename={names[ids[0]]}"}, b"x"

        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=2)
        with responses.RequestsMock() as rsps:
            rsps.add_callback(responses.POST, "https://api.gdc.cancer.gov/data", callback=gdc)
            failed = downloader.process_cases()
            assert failed == [{"PatientID": "TCGA-01", "data_type": "Aligned Reads",
                               "file_ids": ["bam-1"], "error": "HTTP 403 Forbidden (controlled-access data)"}]
            assert sorted(requested) == ["bam-1", "xml-1", "xml-2"]  # the 403 isn't retried
            assert "Could not download 1 GDC file(s) for 1 patient(s)" in caplog.text
            assert "TCGA-01 Aligned Reads (1 file(s)): HTTP 403 Forbidden" in caplog.text
            for patient, uuid, name in [("TCGA-01", "xml-1", "a.xml"), ("TCGA-02", "xml-2", "b.xml")]:
                assert os.path.isfile(
                    os.path.join(temp_dir, "raw", patient, "Clinical Supplement", uuid, name))

            requested.clear()
            downloader.process_cases()
            assert requested == ["bam-1"]

    @responses.activate
    def test_download_files_retries_dropped_connection(self, temp_dir, sample_manifest_file):
        """Test that a dropped connection is retried instead of swallowed."""
        url = "https://api.gdc.cancer.gov/data"
        responses.add(responses.POST, url, body=requests.exceptions.ConnectionError("Remote end closed connection"))
        responses.add(responses.POST, url, body=b"x", status=200, headers={'Content-Disposition': 'filename=test.bam'})

        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4)
        downloader.download_files('file-uuid-1', 'case-1')

        assert len(responses.calls) == 2
        assert os.path.isfile(os.path.join(temp_dir, "test.bam"))

    def test_organize_files_after_redownload(self, temp_dir):
        """Test that organizing a re-downloaded file keeps one copy and clears the download folder."""
        manifest = [{"PatientID": "TCGA-01", "gdc_case_id": "case-1",
                     "Clinical Supplement": [{"id": "uuid-1", "file_name": "a.xml"}]}]
        with open(os.path.join(temp_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=1)
        for _ in range(2):  # the second pass is a rerun that downloads the same file again
            os.makedirs(os.path.join(temp_dir, "uuid-1"))
            with open(os.path.join(temp_dir, "uuid-1", "a.xml"), "w") as f:
                f.write("x")
            downloader.organize_files()

        target = os.path.join(temp_dir, "raw", "TCGA-01", "Clinical Supplement", "uuid-1")
        assert os.listdir(target) == ["a.xml"]
        assert not os.path.exists(os.path.join(temp_dir, "uuid-1"))

    def test_shared_file_downloaded_once_and_given_to_each_patient(self, temp_dir):
        """Test that a file of several patients downloads once and appears in each patient's folder."""
        maf = [{"id": "uuid-s", "file_name": "m.maf"}]
        manifest = [{"PatientID": "TCGA-01", "gdc_case_id": "case-1", "Masked Somatic Mutation": maf},
                    {"PatientID": "TCGA-02", "gdc_case_id": "case-2", "Masked Somatic Mutation": maf,
                     "Clinical Supplement": [{"id": "uuid-2", "file_name": "b.xml"}]}]
        with open(os.path.join(temp_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)
        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=1)

        with patch.object(downloader, "download_files") as mock_download:
            for patient in downloader.manifest:
                downloader.download_files_for_patient(patient)
        assert [c.args for c in mock_download.call_args_list] == [
            (["uuid-s"], "case-1"), (["uuid-2"], "case-2")]

        for _ in range(2):  # the second pass is a rerun
            os.makedirs(os.path.join(temp_dir, "uuid-s"))
            with open(os.path.join(temp_dir, "uuid-s", "m.maf"), "w") as f:
                f.write("x")
            downloader.organize_files()
        copies = [os.path.join(temp_dir, "raw", p, "Masked Somatic Mutation", "uuid-s", "m.maf")
                  for p in ("TCGA-01", "TCGA-02")]
        assert all(open(c).read() == "x" for c in copies)
        assert not os.path.exists(os.path.join(temp_dir, "uuid-s"))

    def test_download_files_for_patient(self, temp_dir, sample_manifest_file):
        """Test downloading files for a specific patient."""
        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4)

        patient_data = {
            "PatientID": "TCGA-01",
            "gdc_case_id": "case-1",
            "Aligned Reads": [
                {"id": "file-uuid-1", "file_name": "test.bam"}
            ]
        }

        with patch.object(downloader, 'download_files') as mock_download:
            downloader.download_files_for_patient(patient_data)
            mock_download.assert_called_once()

    def test_download_files_for_patient_with_include(self, temp_dir, sample_manifest_file):
        """Test downloading with include filter."""
        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4, include=["Aligned Reads"])

        patient_data = {
            "PatientID": "TCGA-01",
            "gdc_case_id": "case-1",
            "Aligned Reads": [{"id": "file-1"}],
            "Clinical Supplement": [{"id": "file-2"}]
        }

        with patch.object(downloader, 'download_files') as mock_download:
            downloader.download_files_for_patient(patient_data)
            # Should only download Aligned Reads
            assert mock_download.call_count == 1

    def test_download_files_for_patient_with_exclude(self, temp_dir, sample_manifest_file):
        """Test downloading with exclude filter."""
        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4, exclude=["Slide Image"])

        patient_data = {
            "PatientID": "TCGA-01",
            "gdc_case_id": "case-1",
            "Aligned Reads": [{"id": "file-1"}],
            "Slide Image": [{"id": "file-2"}]
        }

        with patch.object(downloader, 'download_files') as mock_download:
            downloader.download_files_for_patient(patient_data)
            # Should not download Slide Image
            assert mock_download.call_count == 1

    # @patch('app.med_minds.downloader.ThreadPoolExecutor')
    # @patch('app.med_minds.downloader.Progress')
    # def test_multi_download(self, mock_progress_cls, mock_executor_cls, temp_dir, sample_manifest_file):
    #     """Test multi-threaded download."""
    #     mock_progress = MagicMock()
    #     mock_progress_cls.return_value.__enter__.return_value = mock_progress
    #     mock_progress_cls.return_value.__exit__.return_value = None

    #     mock_executor = MagicMock()
    #     mock_executor_cls.return_value.__enter__.return_value = mock_executor

    #     downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4)

    #     with patch.object(downloader, 'download_files_for_patient'):
    #         downloader.multi_download()

    #     # Verify tasks were submitted
    #     assert mock_executor.submit.called

    @patch('app.med_minds.downloader.ThreadPoolExecutor')
    def test_multi_extract(self, mock_executor_cls, temp_dir, sample_manifest_file):
        """Test multi-threaded extraction."""
        mock_executor = MagicMock()
        mock_executor_cls.return_value.__enter__.return_value = mock_executor
        mock_executor_cls.return_value.__exit__.return_value = None

        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4)
        downloader.multi_extract()

        # Verify extract tasks were submitted
        assert mock_executor.submit.call_count == 2  # For .tar.gz and .tar

    def test_process_cases(self, temp_dir, sample_manifest_file):
        """Test full processing workflow."""
        downloader = GDCFileDownloader(temp_dir, MAX_WORKERS=4)

        with patch.object(downloader, 'multi_download') as mock_download, \
             patch.object(downloader, 'multi_extract') as mock_extract, \
             patch.object(downloader, 'organize_files') as mock_organize, \
             patch.object(downloader, 'post_process_cleanup') as mock_cleanup:

            downloader.process_cases()

            mock_download.assert_called_once()
            mock_extract.assert_called_once()
            mock_organize.assert_called_once()
            mock_cleanup.assert_called_once()


class TestTCIAFileDownloader:
    """Tests for TCIAFileDownloader class (deprecated)."""

    def test_init_shows_deprecation_warning(self, temp_dir, sample_manifest_file):
        """Test that initialization shows deprecation warning."""
        with pytest.warns(DeprecationWarning):
            downloader = TCIAFileDownloader(temp_dir, MAX_WORKERS=4)

    def test_init_with_filters(self, temp_dir, sample_manifest_file):
        """Test initialization with filters."""
        with pytest.warns(DeprecationWarning):
            downloader = TCIAFileDownloader(
                temp_dir,
                MAX_WORKERS=4,
                include=["CT", "MR"]
            )
            assert downloader.include == ["CT", "MR"]

    @responses.activate
    def test_download_helper_success(self, temp_dir, sample_manifest_file):
        """Test successful DICOM series download."""
        with pytest.warns(DeprecationWarning):
            downloader = TCIAFileDownloader(temp_dir, MAX_WORKERS=4)

        # Create a minimal valid ZIP file
        import io
        import zipfile
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, 'w') as zf:
            zf.writestr('test.dcm', b'test dicom content')
        zip_content = zip_buffer.getvalue()

        responses.add(
            responses.GET,
            "https://test.url/download",
            body=zip_content,
            status=200,
            content_type='application/zip'
        )

        mock_progress = MagicMock()
        mock_task = MagicMock()

        with patch('app.med_minds.downloader.os.path.isdir', return_value=False):
            downloader.download_helper("https://test.url/download", temp_dir, mock_progress, mock_task)
            # Verify the progress was updated
            mock_progress.update.assert_called_once()


class TestIDCFileDownloader:
    """Tests for IDCFileDownloader class."""

    def test_init_with_filters(self, temp_dir):
        """Test initialization with modality filters."""
        downloader = IDCFileDownloader(temp_dir, MAX_WORKERS=4, include=["CT", "MR"])

        assert downloader.save_directory == temp_dir
        assert downloader.MAX_WORKERS == 4
        assert downloader.include == ["CT", "MR"]
        assert downloader.exclude == []

    def test_process_cases(self, temp_dir):
        """Test that the manifest's IDC series go to idc-index in one call, honoring the filters."""
        manifest = [
            {"PatientID": "TCGA-01",
             "Aligned Reads": [{"file_id": "file-1"}],
             "CT": [{"SeriesInstanceUID": "ct-1", "source": "IDC"}, {"SeriesInstanceUID": "ct-1", "source": "IDC"}],
             "MR": [{"SeriesInstanceUID": "mr-1", "source": "IDC"}],
             "SM": [{"SeriesInstanceUID": "sm-1", "source": "IDC"}]},
            {"PatientID": "TCGA-02", "CT": [{"SeriesInstanceUID": "ct-2", "source": "TCIA"}]},
        ]
        with open(os.path.join(temp_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        client = MagicMock()
        with patch("app.med_minds.downloader.idc_client", return_value=client):
            IDCFileDownloader(temp_dir).process_cases()
            IDCFileDownloader(temp_dir, include=["MR"]).process_cases()
            IDCFileDownloader(temp_dir, exclude=["CT", "MR"]).process_cases()  # nothing left: no call

        calls = client.download_from_selection.call_args_list
        assert [c.kwargs["seriesInstanceUID"] for c in calls] == [["ct-1", "mr-1"], ["mr-1"]]
        assert calls[0].kwargs["downloadDir"] == os.path.join(temp_dir, "raw")
