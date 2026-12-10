"""The run, for every survey of the list (cli.py):

  1. DB tables: udm_defect_reference, dlm_defect_case and dlm_status_event from the output folder when a previous run
     saved them there (so several runs add up), else from DB_TABLES_DIR; --fresh always reads DB_TABLES_DIR.
  2. Per survey and silver table (config.SILVER_TABLES): the silver keys are matched to udm_defect_reference
     (matching.py).
  3. udm_defect_reference: defect_status = 'CLOSED' on every matched row (rows already CLOSED are left as they are).
  4. dlm_defect_case: current_status = 'CLOSED' on every case whose defect_reference_id is a matched reference.
  5. dlm_status_event: one row added per case set to CLOSED in step 4 (dlm_defect_case.id = defect_case_id):
     from_status = to_status of the case's latest event, to_status = 'CLOSED', action_code = 'SYSTEM_CLOSE', every
     other column empty (update.closing_events). Cases that were already CLOSED get no new row.
  6. The three tables saved whole, with the same file names, to OUTPUT_DIR (not in a dry run). The changed / added rows
     and the match report are saved to the run's log folder (also in a dry run).
"""
import logging

import pandas as pd

from dlm_status import config
from dlm_status.io import find_table, join, name_of, read_table, write_table
from dlm_status.matching import match_references
from dlm_status.silver import load_keys, survey_listing
from dlm_status.surveys import describe
from dlm_status.update import cases_of, close_rows, closing_events

log = logging.getLogger(__name__)


def _load(table, fresh):
    """(DataFrame, location) of a table to change: the previous run's output, else the DB export."""
    location = None if fresh else find_table(config.OUTPUT_DIR, table)
    source = "previous run (output folder)"
    if location is None:
        location, source = find_table(config.DB_TABLES_DIR, table), "DB export"
    if location is None:
        raise FileNotFoundError(f"No {table}.parquet / .csv in {config.DB_TABLES_DIR}")
    df = read_table(location)
    missing = [c for c in config.REQUIRED_COLUMNS.get(table, []) if c not in df.columns]
    if missing:
        raise ValueError(f"{table} ({location}) has no column(s) {', '.join(missing)}")
    log.info("Loaded %-22s %9s rows from %s — %s", table, f"{len(df):,}", location, source)
    return df, location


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


def run(surveys, run_folder, dry_run=False, fresh=False):
    """Returns a summary dict. run_folder: local folder for the change files of this run."""
    if str(config.OUTPUT_DIR).rstrip("/\\") == str(config.DB_TABLES_DIR).rstrip("/\\"):
        raise ValueError("OUTPUT_DIR must not be DB_TABLES_DIR (the DB export is never overwritten)")
    log.info("Settings: storage %s | DB tables %s | silver %s | output %s%s%s", config.STORAGE,
             config.DB_TABLES_DIR, config.SILVER_INPUT_DIR, config.OUTPUT_DIR, " | DRY RUN" if dry_run else "",
             " | --fresh" if fresh else "")

    # 1. DB tables
    references, reference_location = _load(config.REFERENCE_TABLE, fresh)
    cases, case_location = _load(config.CASE_TABLE, fresh)
    events, event_location = _load(config.EVENT_TABLE, fresh)

    # 2. silver keys -> udm_defect_reference
    matched, report = match_surveys(surveys, references)

    # 3. udm_defect_reference.defect_status = CLOSED
    references_out, reference_changes = close_rows(
        references, matched, config.REFERENCE_STATUS, config.CLOSED, ["id", "defect_collection", "defect_id", "upc"])
    log.info("%s: %s reference(s) matched, %s set to %s, %s already %s", config.REFERENCE_TABLE,
             f"{int(matched.sum()):,}", f"{len(reference_changes):,}", config.CLOSED,
             f"{int(matched.sum()) - len(reference_changes):,}", config.CLOSED)

    # 4. dlm_defect_case.current_status = CLOSED for the matched references
    reference_ids = set(references.loc[matched, "id"].astype("string").dropna())
    selected = cases_of(cases, reference_ids)
    cases_out, case_changes = close_rows(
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
    events_out = pd.concat([events, added], ignore_index=True)
    log.info("%s: %s row(s) added (to_status %s), from_status:\n%s", config.EVENT_TABLE, f"{len(added):,}",
             config.CLOSED, added["from_status"].fillna("(empty)").value_counts().to_string() if len(added) else "-")
    if without:
        log.warning("%s: %s closed case(s) have no event — their new row has an empty from_status: %s",
                    config.EVENT_TABLE, len(without), ", ".join(map(str, without[:10])))

    # 6. save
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
        saved.append(write_table(references_out, join(config.OUTPUT_DIR, name_of(reference_location))))
        saved.append(write_table(cases_out, join(config.OUTPUT_DIR, name_of(case_location))))
        saved.append(write_table(events_out, join(config.OUTPUT_DIR, name_of(event_location))))
    return {"references_matched": int(matched.sum()), "references_changed": len(reference_changes),
            "cases_matched": int(selected.sum()), "cases_changed": len(case_changes), "events_added": len(added),
            "saved": saved}
