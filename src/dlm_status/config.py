"""All settings in one place. Run settings come from the .env file in the project root; an environment variable of
the same name wins. Without .env the defaults below apply.

    DLM_STATUS_STORAGE  s3 (default): S3 locations below (EC2 runs)
                        local: input_data/db_tables and input_data/silver in the project (testing without AWS access)
    S3_DB_TABLES_DIR    input: udm_defect_reference, dlm_defect_case, dlm_status_event (<dir>/<table>.parquet|.csv)
    S3_SILVER_INPUT_DIR input: silver, <dir>/Zone=B/Phase=1/Cycle=1/UPC=N_01002_01001_GJ/.../<table>.parquet|.csv
    OUTPUT_DIR          output: one folder per run, <OUTPUT_DIR>/run_<YYYY-MM-DD_HHMMSS>/, with the changed rows only
                        (udm_defect_reference.csv, dlm_defect_case.csv) and the rows to insert (dlm_status_event.csv),
                        read by dlm-push. A local folder (relative to the project root, or absolute) or an S3 URI.
                        Default: output (local, for checking); EC2: s3://dhms-new-stgae/DHMS/DIC/PROD/Raw/status_changed
    UPC_LIST_FILE       the survey list (upc, phase, cycle, zone), relative to the project root or absolute
    LOG_DIR             run logs + the changed rows of each run, relative to the project root or absolute

AWS credentials are not set here: boto3 finds them itself (the EC2 instance role, or `aws configure` locally).
"""
import os
from pathlib import Path

ROOT_DIR = Path(os.getenv("DLM_STATUS_ROOT") or Path(__file__).resolve().parents[2])
ENV_FILE = ROOT_DIR / ".env"


def load_env(path=ENV_FILE):
    """KEY=VALUE lines of the .env file into os.environ (variables already set win). Returns True when it exists."""
    path = Path(path)
    if not path.is_file():
        return False
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.split(" #", 1)[0].strip().strip('"').strip("'")
        os.environ.setdefault(key.strip(), value)
    return True


def _setting(name, default):
    return (os.getenv(name) or default).strip()


def _path(value):
    """Relative to the project root, or absolute."""
    path = Path(value)
    return path if path.is_absolute() else ROOT_DIR / path


def _location(value):
    """An S3 URI as it is, else a local path (relative to the project root, or absolute)."""
    return value.rstrip("/") if value.startswith("s3://") else _path(value)


ENV_FILE_FOUND = load_env()

STORAGE = _setting("DLM_STATUS_STORAGE", "s3").lower()
if STORAGE == "s3":
    DB_TABLES_DIR = _setting("S3_DB_TABLES_DIR", "s3://dhms-new-stgae/DHMS/DIC/PROD/Latest")
    SILVER_INPUT_DIR = _setting("S3_SILVER_INPUT_DIR", "s3://dhms-new-stgae/DHMS/NSV/Silver")
elif STORAGE == "local":
    DB_TABLES_DIR = ROOT_DIR / "input_data" / "db_tables"
    SILVER_INPUT_DIR = ROOT_DIR / "input_data" / "silver"
else:
    raise ValueError(f"DLM_STATUS_STORAGE must be 's3' or 'local', not {STORAGE!r}")
OUTPUT_DIR = _location(_setting("OUTPUT_DIR", "output"))

UPC_LIST_FILE = _path(_setting("UPC_LIST_FILE", "upc_to_run.csv"))
LOG_DIR = _path(_setting("LOG_DIR", "logs"))

# --- DB tables ---
REFERENCE_TABLE = "udm_defect_reference"
CASE_TABLE = "dlm_defect_case"
EVENT_TABLE = "dlm_status_event"            # one CLOSED event added per closed case
# Only these columns are read from the DB export (the run writes only the changed rows, not the whole tables)
REQUIRED_COLUMNS = {
    REFERENCE_TABLE: ["id", "defect_collection", "defect_id", "defect_status"],
    CASE_TABLE: ["id", "defect_reference_id", "current_status"],
    EVENT_TABLE: ["defect_case_id", "to_status"],
}
OPTIONAL_COLUMNS = {                        # read when the export has them
    REFERENCE_TABLE: ["upc"],               # matched on upc too
    CASE_TABLE: ["defect_type"],            # shown in the change file
    EVENT_TABLE: ["action_at"],             # latest event -> from_status
}
REFERENCE_STATUS = "defect_status"          # udm_defect_reference column set to CLOSED
CASE_STATUS = "current_status"              # dlm_defect_case column set to CLOSED
CLOSED = "CLOSED"
ACTION_CODE = "action_code"                 # dlm_status_event column of the added rows ...
CLOSE_ACTION_CODE = "SYSTEM_CLOSE"          # ... and its value
EVENT_COLUMNS = ["defect_case_id", "from_status", "to_status", ACTION_CODE]   # the rows to insert
RUN_PREFIX = "run_"                         # <OUTPUT_DIR>/run_<YYYY-MM-DD_HHMMSS>/: the files of one run

# --- Silver tables -> udm_defect_reference ---
# silver table: (udm_defect_reference.defect_collection values, silver column matched to udm_defect_reference.defect_id)
# Same rules as the RIS KPI status lookup (ris_kpi_golden_survey_processed, RisView.STATUS_TABLES / STATUS_KEY).
SILVER_TABLES = {
    "master_roughness_parent": (["roughness_parent"], "defect_id"),
    "master_rutting_parent": (["rutting_parent"], "defect_id"),
    "master_ravelling": (["ravelling_parent", "ravelling_child_ca"], "id"),
    "master_pothole": (["pothole_child_ca"], "id"),
    "master_cracking_as_per_ca": (["cracking_child_ca"], "id"),
}
