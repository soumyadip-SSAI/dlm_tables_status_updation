"""Reading and writing table files (.parquet / .csv) on S3 or the local disk.

Tables are read so they can be written back unchanged apart from the edited cells:
  .csv      every column as text, empty cells stay '' (no float / NaN conversion)
  .parquet  as stored (the column types are kept)
"""
import logging
import tempfile
from contextlib import contextmanager
from pathlib import Path, PurePosixPath

import pandas as pd

from dlm_status import s3

log = logging.getLogger(__name__)

SUFFIXES = (".parquet", ".csv")          # first one found is used


def join(directory, name):
    """<directory>/<name> as an S3 URI or a local Path, like directory."""
    if s3.is_s3_uri(directory):
        return f"{str(directory).rstrip('/')}/{name}"
    return Path(directory) / name


def name_of(location):
    return PurePosixPath(str(location).replace("\\", "/")).name


def suffix_of(location):
    return PurePosixPath(name_of(location)).suffix.lower()


def exists(location):
    return s3.exists(location) if s3.is_s3_uri(location) else Path(location).is_file()


@contextmanager
def local_file(location):
    """A local path to read the location from (a temporary copy for S3, deleted afterwards)."""
    if s3.is_s3_uri(location):
        with s3.downloaded(location) as path:
            yield path
    else:
        if not Path(location).is_file():
            raise FileNotFoundError(f"File not found: {location}")
        yield Path(location)


def find_table(directory, name):
    """<directory>/<name>.parquet or .csv (the first that exists), or None."""
    for suffix in SUFFIXES:
        location = join(directory, f"{name}{suffix}")
        if exists(location):
            return location
    return None


def read_table(location, columns=None):
    """One table file (see the module doc). columns: read only these."""
    with local_file(location) as path:
        if suffix_of(location) == ".parquet":
            return pd.read_parquet(path, columns=columns)
        return pd.read_csv(path, dtype=str, keep_default_na=False, na_filter=False, encoding="utf-8-sig",
                           usecols=columns, low_memory=False)


def write_table(df, location):
    """Write df to location (.parquet or .csv, from its name), on S3 or locally."""
    suffix = suffix_of(location)
    with tempfile.TemporaryDirectory(prefix="dlm_status_") as tmp:
        path = Path(tmp) / name_of(location)
        if suffix == ".parquet":
            df.to_parquet(path, index=False)
        elif suffix == ".csv":
            df.to_csv(path, index=False)
        else:
            raise ValueError(f"Unsupported file type {suffix!r}: {location}")
        if s3.is_s3_uri(location):
            s3.upload(path, location)
        else:
            Path(location).parent.mkdir(parents=True, exist_ok=True)
            Path(location).write_bytes(path.read_bytes())
    log.info("Saved %s — %s rows", location, f"{len(df):,}")
    return location
