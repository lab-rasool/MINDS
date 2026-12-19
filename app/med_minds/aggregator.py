import json
import os
from concurrent.futures import ThreadPoolExecutor, as_completed

import numpy as np
import pandas as pd
import requests
from retry import retry
from rich.progress import Progress

from .downloader import idc_client


def numpy_to_python(data):
    """
    Recursively convert numpy data types to their native Python equivalents
    in the given data structure.
    """
    if isinstance(data, dict):
        return {key: numpy_to_python(value) for key, value in data.items()}
    elif isinstance(data, list):
        return [numpy_to_python(item) for item in data]
    elif isinstance(data, np.ndarray):
        return numpy_to_python(data.tolist())
    elif isinstance(data, (np.integer, np.floating)):
        return data.item()
    elif isinstance(data, (np.str_, np.bytes_)):
        return str(data)
    elif isinstance(data, np.bool_):
        return bool(data)
    else:
        return data


# IDC retired its v1 and v2 REST APIs (HTTP 410). idc-index ships the series index and downloads from
# IDC's public buckets; the manifest keeps one entry per series.
IDC_FIELDS = [
    "PatientID", "Modality", "collection_id", "StudyInstanceUID", "SeriesInstanceUID",
    "SeriesDescription", "crdc_series_uuid", "series_aws_url", "series_size_MB", "instanceCount",
]
IDC_MODALITIES = [
    "MG", "MR", "CT", "SEG", "RTSTRUCT", "CR", "SR", "US", "PT", "DX", "RTDOSE",
    "RTPLAN", "PR", "REG", "RWV", "NM", "KO", "FUSION", "OT", "XA", "SC", "RF",
]


class Aggregator:
    """
    Aggregator class for managing and processing cohort data from GDC and TCIA sources.
    Attributes:
        cohort (pd.DataFrame): A DataFrame containing cohort information with case IDs and submitter IDs.
        case_ids (list): A list of case IDs extracted from the cohort.
        case_submitter_ids (list): A list of case submitter IDs extracted from the cohort.
        DATA_DIR (str): Directory path where output files, such as the manifest, will be stored.
        MAX_WORKERS (int): Maximum number of workers for concurrent processing.
        GDC_BASE_URL (str): Base URL for the GDC API.
        TCIA_BASE_URL (str): Base URL for the TCIA API.
        manifest_path (str): Path to the manifest JSON file.
        structured_manifest_all_modalities (list): A list to store structured data for all modalities.
    Methods:
        gdc_files(case_id, case_submitter_id):
            Fetches file information from the GDC API for a given case ID and organizes it by data type.
        tcia_files(patient_id):
            Fetches file information from the TCIA API for a given patient ID.
        add_or_update_entry_all_modalities(patient_id, modality_data, modality):
            Adds or updates an entry in the structured manifest for a specific patient and modality.
        format_tcia_response(tcia_response):
            Processes the TCIA response and organizes data by modality.
        generate_manifest():
            Generates a manifest by aggregating data from GDC and TCIA sources, and writes it to a JSON file.
    """

    def __init__(self, cohort, output_dir, max_workers=8):
        self.cohort = cohort
        self.case_ids = self.cohort.index.to_list()
        self.case_submitter_ids = [list(v) for v in self.cohort.values]
        self.DATA_DIR = output_dir
        self.MAX_WORKERS = max_workers
        self.GDC_BASE_URL = "https://api.gdc.cancer.gov/"
        self.TCIA_BASE_URL = (
            "https://services.cancerimagingarchive.net/services/v4/TCIA/query/"
        )
        self.manifest_path = os.path.join(self.DATA_DIR, "manifest.json")
        self.structured_manifest_all_modalities = []

    @retry(tries=5, delay=5, backoff=2, jitter=(2, 9))
    def gdc_files(self, case_id, case_submitter_id):
        fields = [
            "access",
            "created_datetime",
            "data_category",
            "data_format",
            "data_type",
            "experimental_strategy",
            "file_name",
            "file_size",
            "file_state",
            "md5sum",
            "origin",
            "platform",
            "revision",
            "state",
            "tags",
            "type",
            "updated_datetime",
        ]
        fields = ",".join(fields)
        filters = {
            "op": "and",
            "content": [
                {
                    "op": "in",
                    "content": {"field": "cases.case_id", "value": [case_id]},
                },
                {"op": "=", "content": {"field": "access", "value": ["open"]}},
            ],
        }
        params = {
            "filters": json.dumps(filters),
            "fields": fields,
            "format": "JSON",
            "size": "1_000_000",
        }
        response = requests.get(self.GDC_BASE_URL + "files", params=params)
        data = response.json()["data"]["hits"]

        # Organize files by data_type
        organized_data = {"PatientID": case_submitter_id[0], "gdc_case_id": case_id}
        for file in data:
            data_type = file["data_type"]
            if data_type not in organized_data:
                organized_data[data_type] = []
            organized_data[data_type].append(file)
        return organized_data

    @retry(tries=5, delay=5, backoff=2, jitter=(2, 9))
    def tcia_files(self, patient_id):
        """
        Fetch imaging series from TCIA API for a given patient ID.

        DEPRECATED: TCIA is no longer hosting controlled-access data due to NIH policy changes.
        Use idc_files() instead to access data from the Imaging Data Commons.
        """
        import warnings

        warnings.warn(
            "TCIA API is deprecated. Use IDC API instead via idc_files() method.",
            DeprecationWarning,
            stacklevel=2,
        )

        output_format = "&format=json"
        GET_SERIES_BY_PATIENT_ID = "getSeries?PatientID="
        # Handle patient_id as either a list or string
        patient_id_str = patient_id[0] if isinstance(patient_id, list) else patient_id
        url = self.TCIA_BASE_URL + GET_SERIES_BY_PATIENT_ID + patient_id_str + output_format
        try:
            response = requests.get(url)
            if response.status_code == 200:
                return response.json()
        except Exception as e:
            print(f"Error in TCIA request: {e}")
            return None

    def idc_files(self, patient_id):
        """Imaging series of one patient, from IDC's series index (idc-index)."""
        pid = patient_id[0] if isinstance(patient_id, (list, tuple)) else patient_id
        index = idc_client().index
        return index.loc[index.PatientID == pid, IDC_FIELDS].to_dict("records")

    def add_or_update_entry_all_modalities(self, patient_id, modality_data, modality):
        for entry in self.structured_manifest_all_modalities:
            if entry["PatientID"] == patient_id:
                if modality not in entry:
                    entry[modality] = [modality_data]
                else:
                    entry[modality].append(modality_data)
                return
        self.structured_manifest_all_modalities.append(
            {"PatientID": patient_id, modality: [modality_data]}
        )

    def format_tcia_response(self, tcia_response):
        tcia_modalities = [
            "MG",
            "MR",
            "CT",
            "SEG",
            "RTSTRUCT",
            "CR",
            "SR",
            "US",
            "PT",
            "DX",
            "RTDOSE",
            "RTPLAN",
            "PR",
            "REG",
            "RWV",
            "NM",
            "KO",
            "FUSION",
            "OT",
            "XA",
            "SC",
            "RF",
        ]

        for patient_data in tcia_response:
            for item in patient_data:
                modality = item.get("Modality")
                if modality in tcia_modalities:
                    modality_data = {
                        k: item[k] for k in item if k != "PatientID" and k != "Modality"
                    }
                    self.add_or_update_entry_all_modalities(
                        item["PatientID"], modality_data, modality
                    )

    def format_idc_response(self, idc_response):
        """Add IDC series (lists of idc-index rows, one list per patient) to the manifest by modality."""
        for series_list in idc_response:
            for series in series_list or []:
                modality = series.get("Modality")
                if modality not in IDC_MODALITIES:
                    continue
                modality_data = {
                    k: numpy_to_python(v)
                    for k, v in series.items()
                    if k not in ("PatientID", "Modality") and pd.notna(v)
                }
                modality_data["file_size"] = int(series["series_size_MB"] * 1024 * 1024)
                modality_data["source"] = "IDC"
                self.add_or_update_entry_all_modalities(
                    series["PatientID"], modality_data, modality
                )

    def generate_manifest(self, use_idc=True):
        """
        Generate manifest by aggregating data from GDC and imaging sources.

        Args:
            use_idc (bool): If True, use IDC API (default). If False, fall back to TCIA.
        """
        # Step 1: Fetch GDC data
        with Progress() as progress:
            with ThreadPoolExecutor(max_workers=self.MAX_WORKERS) as executor:
                task = progress.add_task(
                    "Generating manifest from GDC...", total=len(self.case_ids)
                )
                futures = {
                    executor.submit(self.gdc_files, case_id, case_submitter_id): case_id
                    for case_id, case_submitter_id in zip(
                        self.case_ids, self.case_submitter_ids
                    )
                }

                all_gdc_responses = []
                for future in as_completed(futures):
                    progress.update(task, advance=1)
                    gdc_response = future.result()
                    all_gdc_responses.append(gdc_response)

        processed_responses = [
            numpy_to_python(response) for response in all_gdc_responses
        ]

        with open(self.manifest_path, "w") as f:
            json.dump(processed_responses, f, indent=4)

        # Step 2: Fetch imaging data from IDC or TCIA
        if use_idc:
            # One lookup in IDC's series index for the whole cohort (no API calls)
            index = idc_client().index
            patient_ids = [p[0] for p in self.case_submitter_ids if len(p)]
            series = index.loc[index.PatientID.isin(patient_ids), IDC_FIELDS]
            self.format_idc_response([series.to_dict("records")])
        else:
            # Fall back to TCIA (deprecated)
            import warnings

            warnings.warn(
                "TCIA API is deprecated due to NIH policy changes. "
                "MINDS now uses the Imaging Data Commons (IDC) API by default. "
                "TCIA support will be removed in a future version. "
                "See: https://www.cancerimagingarchive.net/new-nih-policies-for-controlled-access-data/",
                DeprecationWarning,
                stacklevel=2,
            )

            with Progress() as progress:
                with ThreadPoolExecutor(max_workers=self.MAX_WORKERS) as executor:
                    task = progress.add_task(
                        "Aggregating imaging data from TCIA (deprecated)...",
                        total=len(self.case_submitter_ids),
                    )
                    futures = {
                        executor.submit(self.tcia_files, patient_id): patient_id
                        for patient_id in self.case_submitter_ids
                    }

                    all_tcia_responses = []
                    for future in as_completed(futures):
                        progress.update(task, advance=1)
                        tcia_response = future.result()
                        all_tcia_responses.append(tcia_response)

            self.format_tcia_response(all_tcia_responses)

        # Step 3: Merge imaging data with GDC manifest
        with open(self.manifest_path, "r") as f:
            existing_manifest = json.load(f)

        for entry in self.structured_manifest_all_modalities:
            for existing_entry in existing_manifest:
                if entry["PatientID"] == existing_entry["PatientID"]:
                    existing_entry.update(entry)
                    break
            else:
                existing_manifest.append(entry)

        with open(self.manifest_path, "w") as f:
            json.dump(existing_manifest, f, indent=4)
