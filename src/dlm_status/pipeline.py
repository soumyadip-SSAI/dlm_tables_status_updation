"""The run, for every survey of the list (cli.py):

  1. DB tables: udm_defect_reference, dlm_defect_case and dlm_status_event from the DB export (DB_TABLES_DIR, the
     Latest folder), only the columns the run needs (config.REQUIRED_COLUMNS / OPTIONAL_COLUMNS).
  2. Per survey and silver table (config.SILVER_TABLES): the silver keys are matched to udm_defect_reference
     (matching.py).
  3. udm_defect_reference: defect_status = 'CLOSED' on every matched row (rows already CLOSED are left as they are).
  4. dlm_defect_case: current_status = 'CLOSED' on every case whose defect_reference_id is a matched reference.
  5. dlm_status_event: one row to insert per case set to CLOSED in step 4 (dlm_defect_case.id = defect_case_id):
     from_status = to_status of the case's latest event, to_status = 'CLOSED', action_code = 'SYSTEM_CLOSE'
     (update.closing_events). Cases that were already CLOSED get no row.
  6. Saved (not in a dry run) to <OUTPUT_DIR>/<run folder name>/, as csv: only the changed rows of
     udm_defect_reference and dlm_defect_case, and the dlm_status_event rows to insert — that is what dlm-push sends.
     The same files and the match report also go to the run's log folder (also in a dry run).
"""
import logging

import pandas as pd

from dlm_status import config
from dlm_status.io import find_table, join, read_columns, write_table
from dlm_status.matching import match_references
from dlm_status.silver import load_keys, survey_listing
from dlm_status.surveys import describe
from dlm_status.update import cases_of, close_rows, closing_events

log = logging.getLogger(__name__)


def _load(table):
    """The columns the run needs of a DB export table."""
    location = find_table(config.DB_TABLES_DIR, table)
    if location is None:
        raise FileNotFoundError(f"No {table}.parquet / .csv in {config.DB_TABLES_DIR}")
    df = read_columns(location, config.REQUIRED_COLUMNS[table], config.OPTIONAL_COLUMNS.get(table, ()))
    log.info("Loaded %-22s %9s rows from %s (columns %s)", table, f"{len(df):,}", location, ", ".join(df.columns))
    return df


def match_surveys(surveys, references):
    """Mask over udm_defect_reference (rows matched by any survey) and the match report (one row per survey + table)."""
    matched = pd.Series(False, index=references.index)
    rows = []
    for survey in surveys:
        log.info("Survey %s", describe(survey))
        listing = survey_listing(config.SILVER_INPUT_DIR, survey)
        if not listing:
            log.warning("  no silver folder / files for %s", describe(survey))
        for table, (collections, key) in config.SILVER_TABLES.items():
            keys = load_keys(config.SILVER_INPUT_DIR, survey, table, key, listing)
            if keys is None:
                log.warning("  %-28s no file for this survey", table)
                rows.append({"survey": describe(survey), "table": table, "file": False})
                continue
            mask, report = match_references(keys, key, references, collections, table)
            matched |= mask
            log.info("  %-28s %s keys -> %s matched, %s not matched -> %s reference(s)", table,
                     f"{report['silver_keys']:,}", f"{report['keys_matched']:,}", f"{report['keys_not_matched']:,}",
                     f"{report['references_matched']:,}")
            rows.append({"survey": describe(survey), "table": table, "file": True, **report})
    return matched, pd.DataFrame(rows)


def _changed(changes, column):
    """The change file of a table: id, column (= CLOSED), old_<column>, then the other columns shown."""
    first = ["id", f"new_{column}", f"old_{column}"]
    out = changes[first + [c for c in changes.columns if c not in first]]
    return out.rename(columns={f"new_{column}": column})


def run(surveys, run_folder, dry_run=False):
    """Returns a summary dict. run_folder: local folder for the change files of this run; its name is also the name
    of the output folder (<OUTPUT_DIR>/<name>/)."""
    if str(config.OUTPUT_DIR).rstrip("/\\") == str(config.DB_TABLES_DIR).rstrip("/\\"):
        raise ValueError("OUTPUT_DIR must not be DB_TABLES_DIR (the DB export is never overwritten)")
    out_dir = join(config.OUTPUT_DIR, run_folder.name)
    log.info("Settings: storage %s | DB tables %s | silver %s | output %s%s", config.STORAGE, config.DB_TABLES_DIR,
             config.SILVER_INPUT_DIR, out_dir, " | DRY RUN" if dry_run else "")

    # 1. DB tables (only the columns needed)
    references = _load(config.REFERENCE_TABLE)
    cases = _load(config.CASE_TABLE)
    events = _load(config.EVENT_TABLE)

    # 2. silver keys -> udm_defect_reference
    matched, report = match_surveys(surveys, references)

    # 3. udm_defect_reference.defect_status = CLOSED
    _, reference_changes = close_rows(
        references, matched, config.REFERENCE_STATUS, config.CLOSED, ["id", "defect_collection", "defect_id", "upc"])
    log.info("%s: %s reference(s) matched, %s set to %s, %s already %s", config.REFERENCE_TABLE,
             f"{int(matched.sum()):,}", f"{len(reference_changes):,}", config.CLOSED,
             f"{int(matched.sum()) - len(reference_changes):,}", config.CLOSED)

    # 4. dlm_defect_case.current_status = CLOSED for the matched references
    reference_ids = set(references.loc[matched, "id"].astype("string").dropna())
    selected = cases_of(cases, reference_ids)
    _, case_changes = close_rows(
        cases, selected, config.CASE_STATUS, config.CLOSED, ["id", "defect_reference_id", "defect_type"])
    log.info("%s: %s case(s) of the matched references, %s set to %s, %s already %s; %s matched reference(s) have no "
             "case", config.CASE_TABLE, f"{int(selected.sum()):,}", f"{len(case_changes):,}", config.CLOSED,
             f"{int(selected.sum()) - len(case_changes):,}", config.CLOSED,
             f"{len(reference_ids) - cases.loc[selected, 'defect_reference_id'].nunique():,}")
    if len(case_changes):
        log.info("%s: previous %s of the changed cases:\n%s", config.CASE_TABLE, config.CASE_STATUS,
                 case_changes[f"old_{config.CASE_STATUS}"].fillna("(empty)").value_counts().to_string())

    # 5. dlm_status_event: a CLOSED event per case closed in step 4
    added, without = closing_events(events, case_changes["id"].tolist(), config.CLOSED,
                                    action_code=config.CLOSE_ACTION_CODE)
    added = added[config.EVENT_COLUMNS]
    log.info("%s: %s row(s) to insert (to_status %s), from_status:\n%s", config.EVENT_TABLE, f"{len(added):,}",
             config.CLOSED, added["from_status"].fillna("(empty)").value_counts().to_string() if len(added) else "-")
    if without:
        log.warning("%s: %s closed case(s) have no event — their new row has an empty from_status: %s",
                    config.EVENT_TABLE, len(without), ", ".join(map(str, without[:10])))

    # 6. save: changed rows + rows to insert only
    run_folder.mkdir(parents=True, exist_ok=True)
    report.to_csv(run_folder / "match_report.csv", index=False)
    reference_changes.to_csv(run_folder / f"{config.REFERENCE_TABLE}_changes.csv", index=False)
    case_changes.to_csv(run_folder / f"{config.CASE_TABLE}_changes.csv", index=False)
    added.to_csv(run_folder / f"{config.EVENT_TABLE}_added.csv", index=False)
    log.info("Match report, changed and added rows: %s", run_folder)
    saved = []
    if dry_run:
        log.info("DRY RUN: nothing written to %s", config.OUTPUT_DIR)
    else:
        for table, df in ((config.REFERENCE_TABLE, _changed(reference_changes, config.REFERENCE_STATUS)),
                          (config.CASE_TABLE, _changed(case_changes, config.CASE_STATUS)),
                          (config.EVENT_TABLE, added)):
            saved.append(write_table(df, join(out_dir, f"{table}.csv")))
        log.info("Push these with: dlm-push (latest run) or dlm-push --run %s", run_folder.name)
    return {"references_matched": int(matched.sum()), "references_changed": len(reference_changes),
            "cases_matched": int(selected.sum()), "cases_changed": len(case_changes), "events_added": len(added),
            "saved": saved}
