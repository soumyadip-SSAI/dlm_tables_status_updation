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


def _header(path, suffix):
    if suffix == ".parquet":
        import pyarrow.parquet as pq
        return pq.read_schema(path).names
    return pd.read_csv(path, nrows=0, encoding="utf-8-sig").columns.tolist()


def _read_csv_columns(path, columns):
    """Only `columns` of a csv, every value as text ('' stays ''). pyarrow (multi-threaded, ~10x faster than pandas
    on the DB exports); pandas when pyarrow cannot parse the file."""
    import pyarrow as pa
    import pyarrow.csv as pc
    try:
        table = pc.read_csv(path, parse_options=pc.ParseOptions(newlines_in_values=True),
                            convert_options=pc.ConvertOptions(include_columns=columns,
                                                              column_types={c: pa.string() for c in columns},
                                                              strings_can_be_null=False,
                                                              quoted_strings_can_be_null=False))
        return table.to_pandas()
    except (pa.ArrowInvalid, pa.ArrowKeyError) as e:
        log.warning("pyarrow could not read %s (%s) — reading it with pandas", path, e)
        return pd.read_csv(path, dtype=str, keep_default_na=False, na_filter=False, encoding="utf-8-sig",
                           usecols=columns, low_memory=False)[columns]


def read_columns(location, required, optional=()):
    """Only the listed columns of a table file (much faster than the whole table): every `required` column (error
    when one is missing) and the `optional` ones the file has. csv: every value as text; parquet: types as stored."""
    suffix = suffix_of(location)
    with local_file(location) as path:
        available = _header(path, suffix)
        missing = [c for c in required if c not in available]
        if missing:
            raise ValueError(f"{name_of(location)} ({location}) has no column(s) {', '.join(missing)}")
        wanted = list(dict.fromkeys(list(required) + [c for c in optional if c in available]))
        if suffix == ".parquet":
            return pd.read_parquet(path, columns=wanted)
        return _read_csv_columns(path, wanted)


def subfolders(directory):
    """Names of the folders directly in directory (S3 prefix or local folder); [] when it does not exist."""
    if s3.is_s3_uri(directory):
        base = str(directory).rstrip("/") + "/"
        return sorted({uri[len(base):].split("/", 1)[0] for uri in s3.list_uris(directory) if "/" in uri[len(base):]})
    directory = Path(directory)
    return sorted(p.name for p in directory.iterdir() if p.is_dir()) if directory.is_dir() else []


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
