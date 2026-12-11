# dlm_tables_status_updation

Sets the status of the defects of the listed surveys to `CLOSED`:

1. **Silver → `udm_defect_reference`:** for every survey in `upc_to_run.csv`, the silver defect keys are matched to
   `udm_defect_reference`, and `defect_status` of every matched row becomes `CLOSED`.
2. **`udm_defect_reference` → `dlm_defect_case`:** every case whose `defect_reference_id` is one of those references
   gets `current_status` = `CLOSED`.
3. **`dlm_defect_case` → `dlm_status_event`:** for every case set to `CLOSED`, one row is added with the same
   `defect_case_id` (= `dlm_defect_case.id`), `from_status` = the `to_status` of the case's latest event (latest
   `action_at`), `to_status` = `CLOSED`, `action_code` = `SYSTEM_CLOSE`, and every other column empty (including `id`). Cases that were already
   `CLOSED` get no new row, so running a survey again adds nothing.
4. **Saved, changes only:** `OUTPUT_DIR/run_<YYYY-MM-DD_HHMMSS>/` (`OUTPUT_DIR` =
   `s3://dhms-new-stgae/DHMS/DIC/PROD/Raw/status_changed/`) gets the changed rows of `udm_defect_reference` and
   `dlm_defect_case` and the `dlm_status_event` rows to insert, as csv (below). The whole tables are not written.
5. **DB push** (`dlm-push`): UPDATE `udm_defect_reference` / `dlm_defect_case`, INSERT `dlm_status_event`, from the
   run folder (below).

## Matching

| Silver table | `udm_defect_reference.defect_collection` | Silver column = `udm_defect_reference.defect_id` |
|---|---|---|
| `master_roughness_parent` | `roughness_parent` | `defect_id` |
| `master_rutting_parent` | `rutting_parent` | `defect_id` |
| `master_ravelling` | `ravelling_parent`, `ravelling_child_ca` | `id` |
| `master_pothole` | `pothole_child_ca` | `id` |
| `master_cracking_as_per_ca` | `cracking_child_ca` | `id` |

- **Keys:** compared as trimmed text (`123.0` = `123`). An empty key matches nothing.
- **UPC:** when `udm_defect_reference` has a `upc` column, the reference must also have the silver row's UPC (`_` / `/` ignored).
- **One key, several references:** all of them are closed (logged).
- **Already `CLOSED`:** left as they are and counted.
- Same rules as the RIS KPI status lookup (`ris_kpi_golden_survey_processed`, `ris_view/status.py`). The tables and
  columns are in `src/dlm_status/config.py` (`SILVER_TABLES`).

## Where the data lives

| | Location (`.env`) |
|---|---|
| in: DB tables | `S3_DB_TABLES_DIR` (`Latest`) / `udm_defect_reference`, `dlm_defect_case`, `dlm_status_event` (`.parquet` or `.csv`): only the columns needed are read |
| in: silver | `S3_SILVER_INPUT_DIR` / `Zone=B/Phase=1/Cycle=1/UPC=N_01002_01001_GJ/**/<table>.parquet\|.csv` |
| out | `OUTPUT_DIR/run_<YYYY-MM-DD_HHMMSS>/` (`OUTPUT_DIR` = `s3://dhms-new-stgae/DHMS/DIC/PROD/Raw/status_changed/`): `udm_defect_reference.csv`, `dlm_defect_case.csv`, `dlm_status_event.csv` (below); the folder has the name of the run's log folder |
| logs | `logs/<run\|dry-run>_<YYYY-MM-DD_HHMMSS>/`: `run.log`, `match_report.csv`, `udm_defect_reference_changes.csv`, `dlm_defect_case_changes.csv`, `dlm_status_event_added.csv` |

### Files of a run (`OUTPUT_DIR/run_<time>/`)

| File | Rows | Columns |
|---|---|---|
| `udm_defect_reference.csv` | the references set to `CLOSED` by this run | `id`, `defect_status` (`CLOSED`), `old_defect_status`, `defect_collection`, `defect_id`, `upc` |
| `dlm_defect_case.csv` | the cases set to `CLOSED` by this run | `id`, `current_status` (`CLOSED`), `old_current_status`, `defect_reference_id`, `defect_type` |
| `dlm_status_event.csv` | the rows to insert, one per closed case | `defect_case_id`, `from_status`, `to_status` (`CLOSED`), `action_code` (`SYSTEM_CLOSE`) |

- **Every run starts from the DB export** (`Latest`): runs do not add up, each run folder holds one batch.
  Rows already `CLOSED` in the export are not in the files. If `Latest` was not refreshed after an earlier push, its
  rows come again: `dlm-push` then skips them (already `CLOSED`, the case already has a `CLOSED` event).
- **Fast:** only the columns the run needs are read from the export (csv: with pyarrow, multi-threaded; pandas when
  pyarrow cannot parse a file) and only the changes are written, so no dry run of `dlm-status` is needed: it never
  writes to the DB, check its log and files, then push.
- **The DB export is never overwritten:** the run stops if `OUTPUT_DIR` is the same as `S3_DB_TABLES_DIR`.
- `--fresh` is still accepted and does nothing (every run reads the export).

## Setup on EC2 (once)

```bash
git clone <repo URL> ~/dlm_tables_status_updation && cd ~/dlm_tables_status_updation
python3 -m venv venv && source venv/bin/activate
pip install -e .
nano .env                                  # fill in DB_HOST, DB_NAME, DB_USER, DB_PASSWORD (empty in git)
git update-index --skip-worktree .env      # git then ignores the filled-in values: never committed
```

## Run

```bash
source venv/bin/activate
nano upc_to_run.csv                        # upc, phase, cycle, zone

# 1. statuses -> s3://dhms-new-stgae/DHMS/DIC/PROD/Raw/status_changed/run_<time>/ (changes only)
dlm-status                                 # log: logs/run_<time>/ (same name as the output folder)

# 2. check the log and the change files (logs/run_<time>/), then the DB push of that run
dlm-push                                   # dry run (default), latest run folder: every statement runs, then ROLLBACK
dlm-push --dry-run false                   # the same, then COMMIT
dlm-push --run run_2026-12-11_101500       # another run folder (name in OUTPUT_DIR, or a full S3 URI / path)
```

Other options: `dlm-status --upc-list other.csv` (another survey list), `dlm-status --dry-run` (match and report,
nothing written to `OUTPUT_DIR`).

Check in the `dlm-status` log: the match line per survey and table (`keys -> matched, not matched ->
reference(s)`), the totals at the end, and `dlm_defect_case_changes.csv` (previous status of each case that changes).

## DB push (`dlm-push`)

Reads the three files of the run folder (default: the latest `run_<time>` folder in `OUTPUT_DIR`; `--run` for
another) and sends them; nothing else is read. A file with a row that is not `CLOSED` (e.g. a whole table) is refused.

| DB table | Operation | Rows | Columns |
|---|---|---|---|
| `udm_defect_reference` | UPDATE, matched on `id` | the rows of `udm_defect_reference.csv` | `defect_status` = `CLOSED`, `updated_at` = now() |
| `dlm_defect_case` | UPDATE, matched on `id` | the rows of `dlm_defect_case.csv` | `current_status` = `CLOSED`, `updated_at` = now() |
| `dlm_status_event` | INSERT | the rows of `dlm_status_event.csv` | `defect_case_id`, `from_status`, `to_status`, `action_code` (`SYSTEM_CLOSE`); every other column: DB default, else NULL |

- **One transaction:** every statement runs in one transaction. The dry run ends with ROLLBACK, the push with
  COMMIT, so the dry run also checks the DB types, constraints and foreign keys. Any error: nothing is written.
- **Only real changes:** an UPDATE touches a row only when its DB value differs (`updated_at` only on those rows).
- **No double events:** a case that already has a `CLOSED` event in the DB gets no new row, so pushing again changes
  nothing.
- **`id` of the new events:** the DB default; when the column has none, a new uuid4 is sent.
- **Not in the DB:** an id of the run the DB doesn't have is reported and skipped.
- **Log + pushed rows:** `logs/push_<dry-run|live>_<time>/` (`push.log`, `<table>_update.csv`, `dlm_status_event_insert.csv`).

## Local test

`DLM_STATUS_STORAGE=local OUTPUT_DIR=output dlm-status` reads `input_data/db_tables/` and
`input_data/silver/Zone=…/Phase=…/Cycle=…/UPC=…/` and writes `output/run_<time>/` instead of S3 (`input_data/`, `output/`,
`logs/` and `reference_files/` are not in git).

The push tests use a throwaway Postgres (`pgserver`).

```bash
pip install -e ".[dev]" && pytest
```

## Layout

```
dlm_tables_status_updation/
├── .env                     # settings
├── upc_to_run.csv           # survey list
├── reference_files/         # reference files (not read by the code)
├── src/dlm_status/
│   ├── cli.py               # dlm-status command, logging
│   ├── push.py              # dlm-push: DB push of a run folder (dry run / live)
│   ├── pipeline.py          # the run: load (needed columns), match, close, save the changes
│   ├── matching.py          # silver keys -> udm_defect_reference rows
│   ├── update.py            # set CLOSED, list the changed rows
│   ├── silver.py            # silver keys of one survey
│   ├── surveys.py           # upc_to_run.csv, silver folder names
│   ├── io.py, s3.py         # read / write parquet or csv on S3 or locally
│   └── config.py            # paths, table and column names
└── tests/
```
