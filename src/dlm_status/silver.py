"""The silver keys of one survey: for each silver table (config.SILVER_TABLES) the column matched to
udm_defect_reference.defect_id, with the row's upc.

    <SILVER_INPUT_DIR>/Zone=B/Phase=1/Cycle=1/UPC=N_01002_01001_GJ/**/<table>.parquet|.csv

Every file with that exact name under the survey folder is read (any depth); when a folder has the table as both
.parquet and .csv only the .parquet is read (silver writes both, reading both would count every row twice).
"""
import logging
from pathlib import Path, PurePosixPath

import pandas as pd

from dlm_status import s3
from dlm_status.io import join, read_table
from dlm_status.surveys import survey_folder

log = logging.getLogger(__name__)

SUFFIXES = (".parquet", ".csv")      # preference when a folder has both


def _parts(location):
    return PurePosixPath(str(location).replace("\\", "/")).parts


def _files_under(folder):
    if s3.is_s3_uri(folder):
        return s3.list_uris(folder)
    folder = Path(folder)
    return [p for p in folder.rglob("*") if p.is_file()] if folder.exists() else []


def find_files(root, survey, table, listing=None):
    """Files of `table` in the survey's silver folder, one per folder (.parquet preferred). listing: the folder's
    files, when already listed (one S3 listing per survey)."""
    files = _files_under(join(root, survey_folder(survey))) if listing is None else listing
    by_folder = {}
    for location in files:
        name = _parts(location)[-1]
        if name in {f"{table}{s}" for s in SUFFIXES}:
            by_folder.setdefault(_parts(location)[:-1], []).append(location)
    return sorted((min(locs, key=lambda l: SUFFIXES.index(PurePosixPath(_parts(l)[-1]).suffix.lower()))
                   for locs in by_folder.values()), key=str)


def load_keys(root, survey, table, key, listing=None):
    """DataFrame [upc, key] of the table's rows in the survey (upc empty when the file has none). None when the survey
    has no such file."""
    files = find_files(root, survey, table, listing)
    if not files:
        return None
    frames = []
    for location in files:
        df = read_table(location)
        if key not in df.columns:
            raise KeyError(f"{location} has no {key} column (needed to match udm_defect_reference.defect_id)")
        upc = df["upc"] if "upc" in df.columns else pd.Series(pd.NA, index=df.index)
        frames.append(pd.DataFrame({"upc": upc.astype("string"), key: df[key].astype("string")}))
        log.info("  %-28s %8s rows  (%s)", table, f"{len(df):,}", str(location)[len(str(root)):].lstrip("/\\"))
    return pd.concat(frames, ignore_index=True)


def survey_listing(root, survey):
    """Every file of the survey's silver folder (listed once, shared by the tables)."""
    return _files_under(join(root, survey_folder(survey)))
