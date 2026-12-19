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
# gdc_files columns that go into a GDC manifest entry (the GDC API path has these and a few more)
GDC_FILE_FIELDS = [
    "file_id", "file_name", "file_size", "data_type", "data_category", "data_format",
    "experimental_strategy", "access", "md5sum", "platform",
]


def _quoted(values):
    return ",".join("'" + str(v).replace("'", "''") + "'" for v in values)


def _chunks(values, size=1000):
    values = list(values)
    return [values[i:i + size] for i in range(0, len(values), size)]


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

    def __init__(self, cohort, output_dir, max_workers=8, db=None):
        self.cohort = cohort
        self.db = db  # for the PDC tables, and for the data lake's file tables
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

        self._merge_imaging()

    def _merge_imaging(self):
        """Merge the imaging entries collected so far into the manifest file."""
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

    def generate_manifest_from_lake(self):
        """Build the manifest from the AWS data lake's gdc_files and idc_series tables.

        Like generate_manifest(), it lists only open-access GDC files.

        That's one query per 1,000 patients and source, instead of a GDC API call per case. The
        manifest has the same shape as generate_manifest()'s, so the downloaders don't change.
        """
        manifest = {
            case_id: {"PatientID": submitter[0], "gdc_case_id": case_id}
            for case_id, submitter in zip(self.case_ids, self.case_submitter_ids)
        }
        for chunk in _chunks(self.case_ids):
            files = self.db.execute(
                f"SELECT case_id, {', '.join(GDC_FILE_FIELDS)} FROM gdc_files "
                f"WHERE access = 'open' AND case_id IN ({_quoted(chunk)})",
                use_status=False,
            )
            for row in files.to_dict("records"):
                entry = manifest[row.pop("case_id")]
                row["id"] = row.pop("file_id")
                row["file_size"] = int(float(row["file_size"]))
                entry.setdefault(row["data_type"], []).append({k: v for k, v in row.items() if pd.notna(v)})
        with open(self.manifest_path, "w") as f:
            json.dump(list(manifest.values()), f, indent=4)

        names = {field.lower(): field for field in IDC_FIELDS}  # the lake's column names are lowercase
        series = []
        for chunk in _chunks(entry["PatientID"] for entry in manifest.values()):
            found = self.db.execute(
                f"SELECT {', '.join(IDC_FIELDS)} FROM idc_series WHERE PatientID IN ({_quoted(chunk)})",
                use_status=False,
            ).rename(columns=names)
            found["series_size_MB"] = found["series_size_MB"].astype(float)
            found["instanceCount"] = found["instanceCount"].astype(float).astype(int)
            series += found.to_dict("records")
        self.format_idc_response([series])
        self._merge_imaging()

    def pdc_files(self):
        """The cohort's PDC study reports, from the pdc_cases and pdc_files tables: {GDC case id: [files]}.

        A PDC case joins a patient on the GDC case that PDC links it to. Each report covers its whole study.
        """
        if self.db is None or "pdc_files" not in set(self.db.get_tables(use_status=False)):
            return {}
        files = {}
        for chunk in _chunks(self.case_ids):
            rows = self.db.execute(
                f"""SELECT DISTINCT c.gdc_case_id, f.pdc_study_id, f.file_id, f.file_name,
                           f.file_size, f.md5sum, f.data_category
                    FROM pdc_cases c JOIN pdc_files f ON f.pdc_study_id = c.pdc_study_id
                    WHERE c.gdc_case_id IN ({_quoted(chunk)})""",
                use_status=False,
            )
            for r in rows.to_dict("records"):
                files.setdefault(r["gdc_case_id"], []).append({
                    "pdc_file_id": r["file_id"],
                    "file_name": r["file_name"],
                    "file_size": int(float(r["file_size"] or 0)),
                    "md5sum": r["md5sum"],
                    "pdc_study_id": r["pdc_study_id"],
                    "data_category": r["data_category"],
                    "source": "PDC",
                })
        return files

    def add_pdc(self):
        """Add each patient's PDC study reports to the manifest, under their data category."""
        files = self.pdc_files()
        if not files:
            return
        with open(self.manifest_path) as f:
            manifest = json.load(f)
        for entry in manifest:
            for file in files.get(entry.get("gdc_case_id"), []):
                entry.setdefault(file["data_category"], []).append(file)
        with open(self.manifest_path, "w") as f:
            json.dump(manifest, f, indent=4)
