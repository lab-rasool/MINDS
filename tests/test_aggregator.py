"""
Tests for the Aggregator class.
"""
import json
import pytest
import responses
from unittest.mock import Mock, MagicMock, patch, mock_open
from app.med_minds.aggregator import Aggregator, numpy_to_python


class TestNumpyToPython:
    """Tests for numpy_to_python helper function."""

    def test_convert_dict(self):
        """Test converting dictionaries."""
        data = {'key1': 'value1', 'key2': 'value2'}
        result = numpy_to_python(data)
        assert result == data

    def test_convert_list(self):
        """Test converting lists."""
        data = [1, 2, 3, 4]
        result = numpy_to_python(data)
        assert result == data

    def test_convert_nested(self):
        """Test converting nested structures."""
        data = {'list': [1, 2, {'nested': 'value'}], 'key': 'value'}
        result = numpy_to_python(data)
        assert result == data


class TestAggregator:
    """Tests for Aggregator class."""

    def test_init(self, sample_cohort_data, temp_dir):
        """Test Aggregator initialization."""
        aggregator = Aggregator(sample_cohort_data, temp_dir)

        assert aggregator.cohort.equals(sample_cohort_data)
        assert aggregator.case_ids == ['case-1', 'case-2', 'case-3']
        assert aggregator.DATA_DIR == temp_dir
        assert aggregator.MAX_WORKERS == 8
        assert aggregator.GDC_BASE_URL == "https://api.gdc.cancer.gov/"

    @responses.activate
    def test_gdc_files_success(self, sample_cohort_data, temp_dir, sample_gdc_response):
        """Test fetching GDC files successfully."""
        responses.add(
            responses.GET,
            "https://api.gdc.cancer.gov/files",
            json=sample_gdc_response,
            status=200
        )

        aggregator = Aggregator(sample_cohort_data, temp_dir)
        result = aggregator.gdc_files('case-1', ['TCGA-01'])

        assert result['PatientID'] == 'TCGA-01'
        assert result['gdc_case_id'] == 'case-1'
        assert 'Aligned Reads' in result
        assert 'Clinical Supplement' in result
        assert len(result['Aligned Reads']) == 1
        assert result['Aligned Reads'][0]['file_name'] == 'sample1.bam'

    def test_idc_files(self, sample_cohort_data, temp_dir, sample_idc_index):
        """Test looking up a patient's series in IDC's series index."""
        with patch('app.med_minds.aggregator.idc_client', return_value=MagicMock(index=sample_idc_index)):
            aggregator = Aggregator(sample_cohort_data, temp_dir)
            result = aggregator.idc_files(['TCGA-01'])
            assert [s['SeriesInstanceUID'] for s in result] == ['series-uid-1', 'series-uid-2']
            assert aggregator.idc_files(['TCGA-03']) == []

    def test_add_or_update_entry_new_patient(self, sample_cohort_data, temp_dir):
        """Test adding entry for new patient."""
        aggregator = Aggregator(sample_cohort_data, temp_dir)
        aggregator.structured_manifest_all_modalities = []

        modality_data = {"file": "test.dcm"}
        aggregator.add_or_update_entry_all_modalities("TCGA-01", modality_data, "CT")

        assert len(aggregator.structured_manifest_all_modalities) == 1
        assert aggregator.structured_manifest_all_modalities[0]['PatientID'] == 'TCGA-01'
        assert 'CT' in aggregator.structured_manifest_all_modalities[0]

    def test_add_or_update_entry_existing_patient(self, sample_cohort_data, temp_dir):
        """Test updating entry for existing patient."""
        aggregator = Aggregator(sample_cohort_data, temp_dir)
        aggregator.structured_manifest_all_modalities = [
            {"PatientID": "TCGA-01", "CT": [{"file": "existing.dcm"}]}
        ]

        modality_data = {"file": "new.dcm"}
        aggregator.add_or_update_entry_all_modalities("TCGA-01", modality_data, "CT")

        assert len(aggregator.structured_manifest_all_modalities) == 1
        assert len(aggregator.structured_manifest_all_modalities[0]['CT']) == 2

    def test_add_or_update_entry_new_modality(self, sample_cohort_data, temp_dir):
        """Test adding new modality for existing patient."""
        aggregator = Aggregator(sample_cohort_data, temp_dir)
        aggregator.structured_manifest_all_modalities = [
            {"PatientID": "TCGA-01", "CT": [{"file": "ct.dcm"}]}
        ]

        modality_data = {"file": "mr.dcm"}
        aggregator.add_or_update_entry_all_modalities("TCGA-01", modality_data, "MR")

        assert len(aggregator.structured_manifest_all_modalities) == 1
        assert 'CT' in aggregator.structured_manifest_all_modalities[0]
        assert 'MR' in aggregator.structured_manifest_all_modalities[0]

    def test_format_idc_response(self, sample_cohort_data, temp_dir, sample_idc_index):
        """Test adding idc-index rows to the manifest by modality."""
        aggregator = Aggregator(sample_cohort_data, temp_dir)
        aggregator.format_idc_response([sample_idc_index.to_dict("records")[:3]])

        manifest = aggregator.structured_manifest_all_modalities
        assert [m['PatientID'] for m in manifest] == ['TCGA-01']  # TCGA-02 has only SM, which MINDS skips
        ct, mr = manifest[0]['CT'][0], manifest[0]['MR'][0]
        assert ct['source'] == 'IDC'
        assert ct['file_size'] == 10 * 1024 * 1024
        assert ct['series_aws_url'] == 's3://idc-open-data/idc-series-1/*'
        assert 'PatientID' not in ct and 'Modality' not in ct
        assert 'SeriesDescription' not in mr  # missing values are dropped
        json.dumps(manifest)  # the manifest is written as JSON

    @patch('app.med_minds.aggregator.ThreadPoolExecutor')
    @patch('app.med_minds.aggregator.Progress')
    def test_generate_manifest_with_idc(self, mock_progress_cls, mock_executor_cls,
                                        sample_cohort_data, temp_dir, sample_idc_index):
        """Test manifest generation with IDC."""
        mock_progress_cls.return_value.__enter__.return_value = MagicMock()
        mock_executor = MagicMock()
        mock_executor_cls.return_value.__enter__.return_value = mock_executor

        # GDC lookups, one per case
        mock_gdc_future = MagicMock()
        mock_gdc_future.result.return_value = {
            "PatientID": "TCGA-01",
            "gdc_case_id": "case-1",
            "Clinical Supplement": [{"file_id": "file-1"}]
        }
        mock_executor.submit.return_value = mock_gdc_future

        with patch('app.med_minds.aggregator.as_completed', return_value=[mock_gdc_future]), \
             patch('app.med_minds.aggregator.idc_client', return_value=MagicMock(index=sample_idc_index)), \
             patch('builtins.open', mock_open(read_data='[]')), \
             patch('json.dump') as mock_json_dump:
            aggregator = Aggregator(sample_cohort_data, temp_dir)
            aggregator.generate_manifest(use_idc=True)

            # Verify JSON dump was called (manifest was written)
            assert mock_json_dump.call_count >= 2
            idc_patients = {m['PatientID'] for m in aggregator.structured_manifest_all_modalities}
            assert idc_patients == {'TCGA-01'}  # TCGA-99 is not in the cohort

    @responses.activate
    def test_tcia_files_deprecated_warning(self, sample_cohort_data, temp_dir):
        """Test that TCIA files method shows deprecation warning."""
        responses.add(
            responses.GET,
            "https://services.cancerimagingarchive.net/services/v4/TCIA/query/getSeries",
            json=[],
            status=200
        )

        aggregator = Aggregator(sample_cohort_data, temp_dir)

        with pytest.warns(DeprecationWarning):
            result = aggregator.tcia_files(["TCGA-01"])

    def test_format_tcia_response(self, sample_cohort_data, temp_dir):
        """Test formatting TCIA response."""
        aggregator = Aggregator(sample_cohort_data, temp_dir)

        tcia_response = [
            [
                {
                    "PatientID": "TCGA-01",
                    "Modality": "CT",
                    "SeriesInstanceUID": "series-1",
                    "StudyInstanceUID": "study-1"
                }
            ]
        ]

        aggregator.format_tcia_response(tcia_response)

        assert len(aggregator.structured_manifest_all_modalities) == 1
        assert 'CT' in aggregator.structured_manifest_all_modalities[0]

    @responses.activate
    def test_gdc_files_retry_on_failure(self, sample_cohort_data, temp_dir, sample_gdc_response):
        """Test that GDC files retries on failure."""
        # First call fails, subsequent calls succeed
        responses.add(
            responses.GET,
            "https://api.gdc.cancer.gov/files",
            status=500
        )
        responses.add(
            responses.GET,
            "https://api.gdc.cancer.gov/files",
            json=sample_gdc_response,
            status=200
        )

        aggregator = Aggregator(sample_cohort_data, temp_dir)
        result = aggregator.gdc_files('case-1', ['TCGA-01'])

        # Should succeed after retry
        assert result['PatientID'] == 'TCGA-01'
        assert len(responses.calls) == 2
