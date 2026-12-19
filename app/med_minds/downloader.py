import concurrent.futures
import functools
import io
import json
import logging
import os
import re
import shutil
import tarfile
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from itertools import chain
from urllib.parse import urlparse

import requests
from retry import retry
from rich.console import Console
from rich.logging import RichHandler
from rich.progress import Progress
from rich.traceback import install

from . import pdc

logging.basicConfig(
    level=logging.WARNING,
    format="%(message)s",
    handlers=[RichHandler(rich_tracebacks=True)],
)

install()

console = Console()


class DownloadError(Exception):
    """A GDC download that retrying can't fix."""


def _has_files(path):
    return os.path.isdir(path) and bool(os.listdir(path))


def _link(src, dst):
    """Hard-link dst to src, or copy src where the filesystem has no hard links."""
    if not os.path.exists(dst):
        try:
            os.link(src, dst)
        except OSError:
            shutil.copy2(src, dst)
    return dst


class GDCFileDownloader:
    def __init__(self, DATA_DIR, MAX_WORKERS, **kwargs):
        self.BASE_URL = "https://api.gdc.cancer.gov/"
        self.DATA_ENDPOINT = "data"
        self.DATA_DIR = DATA_DIR
        self.MAX_WORKERS = MAX_WORKERS
        self.MANIFEST_FILE = os.path.join(DATA_DIR, "manifest.json")
        with open(self.MANIFEST_FILE, "r") as f:
            self.manifest = json.load(f)
        # A file can belong to several patients (issue #5). The first patient listing it downloads it.
        self.owner = {}
        for patient in self.manifest:
            for data_type, files in patient.items():
                if isinstance(files, list):
                    for file in files:
                        if "id" in file:
                            self.owner.setdefault(file["id"], patient)
        self.include = kwargs.get("include", [])
        self.exclude = kwargs.get("exclude", [])
        self.modalities = [
            "Aggregated Somatic Mutation",
            "Aligned Reads",
            "Allele-specific Copy Number Segment",
            "Annotated Somatic Mutation",
            "Biospecimen Supplement",
            "Clinical Supplement",
            "Copy Number Segment",
            "Gene Expression Quantification",
            "Gene Level Copy Number",
            "Isoform Expression Quantification",
            "Masked Copy Number Segment",
            "Masked Intensities",
            "Masked Somatic Mutation",
            "Methylation Beta Value",
            "miRNA Expression Quantification",
            "Pathology Report",
            "Protein Expression Quantification",
            "Raw Intensities",
            "Raw Simple Somatic Mutation",
            "Simple Germline Variation",
            "Slide Image",
            "Splice Junction Quantification",
            "Structural Rearrangement",
            "Transcript Fusion",
        ]

    def _raw_dir(self, patient_id, data_type, file_uuid):
        return os.path.join(self.DATA_DIR, "raw", patient_id, data_type, file_uuid)

    @retry(requests.RequestException, tries=5, delay=5, backoff=2, jitter=(2, 9), logger=None)
    def download_files(self, file_uuids, case_id):
        """Download files from GDC into DATA_DIR.

        Dropped connections, timeouts, HTTP 429 and 5xx are retried 5 times, backing off for up to
        about 2 minutes. Other HTTP errors raise DownloadError at once: retrying a 403, which is what
        GDC returns for controlled-access files, can't succeed.
        """
        os.makedirs(self.DATA_DIR, exist_ok=True)
        response = requests.post(
            self.BASE_URL + self.DATA_ENDPOINT,
            data=json.dumps({"ids": [file_uuids]}),
            headers={"Content-Type": "application/json"},
            timeout=(30, 300),  # a stalled connection fails, and is retried, instead of hanging
        )
        if 400 <= response.status_code < 500 and response.status_code != 429:
            hint = " (controlled-access data)" if response.status_code == 403 else ""
            raise DownloadError(f"HTTP {response.status_code} {response.reason}{hint}")
        response.raise_for_status()
        response_head_cd = response.headers.get("Content-Disposition")
        if not response_head_cd:
            raise DownloadError("GDC's response has no Content-Disposition header")
        file_name = re.findall("filename=(.+)", response_head_cd)[0]
        path = os.path.join(self.DATA_DIR, file_name)
        with open(path + ".part", "wb") as output_file:  # a failed write never looks like a finished file
            output_file.write(response.content)
        os.replace(path + ".part", path)
        logging.info(f"Downloaded {file_name} for case ID: {case_id}")

    def download_files_for_patient(self, patient_data):
        """Download a patient's files, one request per data type. Returns the requests that failed."""
        gdc_case_id = patient_data.get("gdc_case_id")  # IDC-only patients have none, and no GDC files
        logging.info(f"Downloading files for PatientID: {gdc_case_id}")
        failed = []
        for data_type, files in patient_data.items():
            if data_type in ["PatientID", "gdc_case_id"]:
                continue

            if self.include and data_type not in self.include:
                continue

            if self.exclude and data_type in self.exclude:
                continue

            if data_type not in self.modalities:
                continue

            file_uuids = [
                file["id"] for file in files
                if "id" in file
                and self.owner.get(file["id"], patient_data).get("gdc_case_id") == gdc_case_id
                # organized by an earlier run, so a rerun downloads only what's missing
                and not _has_files(self._raw_dir(patient_data["PatientID"], data_type, file["id"]))
            ]
            if not file_uuids:
                continue
            try:
                self.download_files(file_uuids, gdc_case_id)
            except Exception as e:
                # Record it and carry on: one failed request shouldn't stop the other downloads.
                failed.append({
                    "PatientID": patient_data["PatientID"],
                    "data_type": data_type,
                    "file_ids": file_uuids,
                    "error": str(e) or type(e).__name__,
                })
        return failed

    def extract_files(self, ext, mode):
        for filename in os.listdir(self.DATA_DIR):
            if filename.endswith(ext):
                logging.info(f"Extracting {filename}")
                filepath = os.path.join(self.DATA_DIR, filename)
                try:
                    with tarfile.open(filepath, mode) as tar:
                        tar.extractall(filter="data", path=self.DATA_DIR)
                except EOFError as e:
                    logging.error(f"EOF Error: {e}. Check gdc.log for case_id details.")
                except PermissionError as e:
                    logging.error(f"Permission Error: {e}.")
                    continue
                except Exception as e:
                    logging.error(f"An error occurred while extracting {filename}: {e}")

    def organize_files(self):
        for patient in self.manifest:
            patient_id = patient["PatientID"]
            for data_type, files in patient.items():
                if data_type in ["PatientID", "gdc_case_id"]:  # Skip non-file entries
                    continue

                # skip if there is no "id"
                if not any("id" in file for file in files):
                    continue

                if self.include and data_type not in self.include:
                    continue

                if self.exclude and data_type in self.exclude:
                    continue

                for file in files:
                    if "id" not in file:  # a PDC or IDC entry, which their own downloaders handle
                        continue
                    file_uuid = file["id"]
                    file_name = file["file_name"]
                    # Construct the target directory path for each file
                    target_dir = self._raw_dir(patient_id, data_type, file_uuid)
                    os.makedirs(target_dir, exist_ok=True)

                    owner = self.owner.get(file_uuid, patient)
                    if owner is not patient:
                        # Shared with an earlier patient, who downloaded it: link that copy in here.
                        shared_dir = self._raw_dir(owner["PatientID"], data_type, file_uuid)
                        if os.path.isdir(shared_dir):
                            shutil.copytree(
                                shared_dir, target_dir, copy_function=_link, dirs_exist_ok=True
                            )
                        continue

                    # Construct the source file path
                    source_file_path = os.path.join(self.DATA_DIR, file_name)

                    # Check if the source file exists and move it
                    if os.path.isfile(source_file_path):
                        shutil.move(source_file_path, target_dir)

                    # If a folder exists for the file UUID (not expected in JSON structure but just in case)
                    source_folder_path = os.path.join(self.DATA_DIR, file_uuid)
                    if os.path.isdir(source_folder_path):
                        for item in os.listdir(source_folder_path):
                            if os.path.exists(os.path.join(target_dir, item)):
                                continue  # organized by an earlier run (a re-download)
                            try:
                                shutil.move(
                                    os.path.join(source_folder_path, item), target_dir
                                )
                            except Exception as e:
                                logging.error(
                                    f"An error occurred while moving {item} to {target_dir}: {e}"
                                )
                        shutil.rmtree(
                            source_folder_path
                        )  # Remove the file_uuid directory (only duplicates are left in it)

    def multi_download(self):
        """
        Concurrently download files for all patients in the manifest using rich progress bar.
        Returns the requests that failed, after logging them.
        """
        failed = []
        with Progress() as progress:
            with ThreadPoolExecutor(max_workers=self.MAX_WORKERS) as executor:
                task = progress.add_task(
                    "Downloading files from GDC", total=len(self.manifest)
                )
                futures = [
                    executor.submit(self.download_files_for_patient, patient_data)
                    for patient_data in self.manifest
                ]
                for future in as_completed(futures):
                    failed += future.result()
                    progress.update(task, advance=1)
        if failed:
            n_files = sum(len(f["file_ids"]) for f in failed)
            n_patients = len({f["PatientID"] for f in failed})
            logging.error(
                f"Could not download {n_files} GDC file(s) for {n_patients} patient(s). Everything "
                "else downloaded; run the download again to retry only these:\n"
                + "\n".join(
                    f"  {f['PatientID']} {f['data_type']} ({len(f['file_ids'])} file(s)): {f['error']}"
                    for f in failed
                )
            )
        return failed

    def multi_extract(self):
        """
        Concurrently extract all .gz and .tar files in the data directory.
        """
        with ThreadPoolExecutor(max_workers=self.MAX_WORKERS) as executor:
            for ext, mode in [(".tar.gz", "r:gz"), (".tar", "r:")]:
                executor.submit(self.extract_files, ext, mode)

    def post_process_cleanup(self):
        """
        Clean up the data directory by removing all .gz, .tar, .txt, and .log files.
        """
        for filename in os.listdir(self.DATA_DIR):
            if (
                filename.endswith(".tar.gz")
                or filename.endswith(".tar")
                or filename.endswith(".log")
                or filename.endswith(".txt")
            ):
                filepath = os.path.join(self.DATA_DIR, filename)
                os.remove(filepath)

    def process_cases(self):
        """
        Download, extract and organize the manifest's GDC files, then clean up.

        A download that still fails after retrying doesn't stop the others. Failures are logged
        at the end and returned, one dict per request: PatientID, data_type, file_ids and error.
        """
        failed = self.multi_download()
        self.multi_extract()
        self.organize_files()
        self.post_process_cleanup()
        return failed


class PDCFileDownloader:
    """Download the PDC study reports listed in a cohort's manifest.

    A study report covers every patient in its study, so each file downloads once, into the first
    patient's folder, and is hard-linked into the others':
    `<DATA_DIR>/raw/<PatientID>/<data category>/<PDC file id>/<file name>`.
    """

    def __init__(self, DATA_DIR, MAX_WORKERS=4, **kwargs):
        self.DATA_DIR = DATA_DIR
        self.MAX_WORKERS = MAX_WORKERS
        self.include = kwargs.get("include") or []
        self.exclude = kwargs.get("exclude") or []
        with open(os.path.join(DATA_DIR, "manifest.json")) as f:
            self.manifest = json.load(f)

    def files(self):
        """{PDC file id: (file, [folders])} for the manifest's PDC files that pass the filters."""
        found = {}
        for patient in self.manifest:
            for data_type, files in patient.items():
                if not isinstance(files, list):
                    continue
                if (self.include and data_type not in self.include) or data_type in self.exclude:
                    continue
                for file in files:
                    if isinstance(file, dict) and file.get("source") == "PDC":
                        folder = os.path.join(self.DATA_DIR, "raw", patient["PatientID"], data_type, file["pdc_file_id"])
                        found.setdefault(file["pdc_file_id"], (file, []))[1].append(folder)
        return found

    @retry(requests.RequestException, tries=5, delay=5, backoff=2, jitter=(2, 9), logger=None)
    def download_file(self, file, folder):
        """Download one file into folder. Signed URLs expire, so each try asks PDC for a new one."""
        url = pdc.signed_url(file["pdc_study_id"], file["file_name"])
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, file["file_name"])
        with requests.get(url, stream=True, timeout=(30, 300)) as response:
            response.raise_for_status()
            with open(path + ".part", "wb") as output_file:
                for chunk in response.iter_content(chunk_size=1 << 20):
                    output_file.write(chunk)
        os.replace(path + ".part", path)

    def process_cases(self):
        """Download each PDC file once and link it into every patient's folder that lists it.

        A file that still fails after retrying doesn't stop the others. Failures are logged at
        the end and returned.
        """
        def one(item):
            file, folders = item
            first = os.path.join(folders[0], file["file_name"])
            try:
                if not os.path.isfile(first):  # a rerun skips what an earlier run downloaded
                    self.download_file(file, folders[0])
                for folder in folders[1:]:
                    os.makedirs(folder, exist_ok=True)
                    _link(first, os.path.join(folder, file["file_name"]))
            except Exception as e:
                return {"pdc_study_id": file["pdc_study_id"], "file_name": file["file_name"],
                        "patients": len(folders), "error": str(e) or type(e).__name__}

        with ThreadPoolExecutor(max_workers=self.MAX_WORKERS) as executor:
            failed = [f for f in executor.map(one, self.files().values()) if f]
        if failed:
            logging.error(
                f"Could not download {len(failed)} PDC file(s). Everything else downloaded; run "
                "the download again to retry only these:\n"
                + "\n".join(f"  {f['pdc_study_id']} {f['file_name']} ({f['patients']} patient(s)): {f['error']}" for f in failed)
            )
        return failed


class TCIAFileDownloader:
    """
    DEPRECATED: TCIA is no longer hosting controlled-access data due to NIH policy changes.
    Use IDCFileDownloader instead to download data from the Imaging Data Commons.

    See: https://www.cancerimagingarchive.net/new-nih-policies-for-controlled-access-data/
    """

    def __init__(self, output_dir, MAX_WORKERS, **kwargs):
        import warnings

        warnings.warn(
            "TCIAFileDownloader is deprecated due to NIH policy changes affecting TCIA data access. "
            "Use IDCFileDownloader instead to download from the Imaging Data Commons (IDC). "
            "TCIA support will be removed in a future version. "
            "See: https://www.cancerimagingarchive.net/new-nih-policies-for-controlled-access-data/",
            DeprecationWarning,
            stacklevel=2,
        )

        self.output_dir = output_dir
        self.MAX_WORKERS = MAX_WORKERS
        self.MANIFEST_FILE = os.path.join(output_dir, "manifest.json")
        self.include = kwargs.get("include", [])
        self.exclude = kwargs.get("exclude", [])
        self.modalities = [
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

    @retry(tries=5, delay=5, backoff=2, jitter=(2, 9))
    def downloadSeries(self, series_instance_uids, path=""):
        base_url = "https://services.cancerimagingarchive.net/nbia-api/services/v1/"
        downloadOptions = "getImage?NewFileNames=Yes&SeriesInstanceUID="

        with ThreadPoolExecutor(max_workers=self.MAX_WORKERS) as executor:
            with Progress() as progress:
                task = progress.add_task(
                    "Downloading series from TCIA", total=len(series_instance_uids)
                )
                futures = []
                for seriesUID, modality in series_instance_uids:
                    if self.include and modality not in self.include:
                        continue
                    if self.exclude and modality in self.exclude:
                        continue
                    pathTmp = os.path.join(path, seriesUID)
                    data_url = base_url + downloadOptions + seriesUID
                    futures.append(
                        executor.submit(
                            self.download_helper, data_url, pathTmp, progress, task
                        )
                    )

                for future in as_completed(futures):
                    future.result()  # Handling potential exceptions or results from futures

    def download_helper(self, data_url, path, progress, task):
        if not os.path.isdir(path):
            try:
                data = requests.get(data_url)
                if data.status_code == 200:
                    with zipfile.ZipFile(io.BytesIO(data.content)) as file:
                        file.extractall(path=path)
                        progress.update(task, advance=1)
            except Exception as e:
                logging.error(f"Failed to download series from {data_url}: {e}")

    def find_and_process_series(self):
        with open(self.MANIFEST_FILE, "r") as file:
            manifest = json.load(file)

        for entry in manifest:
            patient_id = entry.get("PatientID")
            for modality in self.modalities:
                if (
                    modality in entry
                    and modality not in ["PatientID", "StudyInstanceUID"]
                    and (
                        (self.include and modality in self.include)
                        or (self.exclude and modality not in self.exclude)
                    )
                ):
                    for series in entry[modality]:
                        series_instance_uid = series.get("SeriesInstanceUID")
                        if series_instance_uid:
                            self.move_series_folder(
                                series_instance_uid, patient_id, modality
                            )

    def move_series_folder(self, series_instance_uid, patient_id, modality):
        source_path = os.path.join(self.output_dir, series_instance_uid)
        dest_path = os.path.join(
            self.output_dir, "raw", patient_id, modality, series_instance_uid
        )

        os.makedirs(dest_path, exist_ok=True)
        if os.path.exists(source_path):
            if os.path.exists(os.path.join(dest_path, series_instance_uid)):
                shutil.rmtree(dest_path)
            shutil.move(source_path, dest_path)

    def process_cases(self):
        with open(self.MANIFEST_FILE, "r") as f:
            manifest = json.load(f)

        series_instance_uids = [
            (series["SeriesInstanceUID"], modality)
            for entry in manifest
            for modality in self.modalities
            if modality in entry
            for series in entry[modality]
            if (
                "SeriesInstanceUID" in series
                and (
                    (self.include and modality in self.include)
                    or (self.exclude and modality not in self.exclude)
                )
            )
        ]

        self.downloadSeries(series_instance_uids, path=self.output_dir)
        self.find_and_process_series()


@functools.cache
def idc_client():
    """IDC's client: the series index ships with idc-index, so building it makes no network call."""
    from idc_index import IDCClient

    return IDCClient()


class IDCFileDownloader:
    """Download the IDC series listed in a cohort's manifest.

    Files come from IDC's public AWS buckets through idc-index (s5cmd, unsigned requests) into
    `<save_directory>/raw/<PatientID>/<Modality>/<SeriesInstanceUID>/`.
    """

    def __init__(self, save_directory, MAX_WORKERS=10, **kwargs):
        self.save_directory = save_directory
        self.MAX_WORKERS = MAX_WORKERS
        self.include = kwargs.get("include") or []
        self.exclude = kwargs.get("exclude") or []

    def series_to_download(self):
        with open(os.path.join(self.save_directory, "manifest.json")) as f:
            manifest = json.load(f)
        uids = []
        for patient_entry in manifest:
            for modality, files in patient_entry.items():
                if not isinstance(files, list) or modality == "SM":
                    continue
                if (self.include and modality not in self.include) or modality in self.exclude:
                    continue
                uids += [
                    f["SeriesInstanceUID"]
                    for f in files
                    if isinstance(f, dict) and f.get("source") == "IDC" and f.get("SeriesInstanceUID")
                ]
        return list(dict.fromkeys(uids))

    def process_cases(self, case_submitter_ids=None):
        uids = self.series_to_download()
        if uids:
            idc_client().download_from_selection(
                downloadDir=os.path.join(self.save_directory, "raw"),
                seriesInstanceUID=uids,
                dirTemplate="%PatientID/%Modality/%SeriesInstanceUID",
            )
