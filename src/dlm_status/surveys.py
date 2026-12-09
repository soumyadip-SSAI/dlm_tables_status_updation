"""The survey list (upc_to_run.csv) and each survey's silver folder.

    upc_to_run.csv   upc, phase, cycle, zone (any order / case; one row per survey)
    silver folder    <SILVER_INPUT_DIR>/Zone=B/Phase=1/Cycle=1/UPC=N_01002_01001_GJ/
"""
from pathlib import Path

import pandas as pd

COLUMNS = {"zone": "Zone", "phase": "Phase", "cycle": "Cycle", "upc": "UPC"}


def _clean(key, value):
    """Trimmed; a 'Zone=B' style prefix dropped; phase / cycle '2' (not '2.0'); UPC in '/' form."""
    value = "" if value is None or pd.isna(value) else str(value).strip()
    if value.lower().startswith(f"{key.lower()}="):
        value = value[len(key) + 1:].strip()
    if key in ("Phase", "Cycle") and value.endswith(".0"):
        value = value[:-2]
    if key == "UPC":
        value = value.replace("_", "/").upper()
    return value


def make_survey(values):
    return {key: _clean(key, values.get(key)) for key in COLUMNS.values()}


def read_surveys(path):
    """upc_to_run.csv -> list of surveys {"Zone", "Phase", "Cycle", "UPC"}; every value needed, duplicates dropped."""
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Survey list {path} not found (columns: upc, phase, cycle, zone)")
    df = pd.read_csv(path, dtype=str, encoding="utf-8-sig", keep_default_na=False, skipinitialspace=True)
    df.columns = [str(c).strip().lower() for c in df.columns]
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"{path}: missing column(s) {missing} (needed: {', '.join(COLUMNS)})")
    surveys = []
    for row in df[list(COLUMNS)].itertuples(index=False):
        survey = make_survey({COLUMNS[c]: v for c, v in zip(COLUMNS, row)})
        if not any(survey.values()) or survey in surveys:
            continue
        if not all(survey.values()):
            raise ValueError(f"{path}: every row needs upc, phase, cycle and zone: {describe(survey)}")
        surveys.append(survey)
    if not surveys:
        raise ValueError(f"{path} lists no survey")
    return surveys


def describe(survey):
    return f"{survey['UPC'] or '?'} phase {survey['Phase'] or '?'} cycle {survey['Cycle'] or '?'} zone {survey['Zone'] or '?'}"


def survey_folder(survey):
    """'Zone=B/Phase=1/Cycle=1/UPC=N_01002_01001_GJ' (same folder names as silver)."""
    return (f"Zone={survey['Zone']}/Phase={survey['Phase']}/Cycle={survey['Cycle']}/"
            f"UPC={survey['UPC'].replace('/', '_')}")
