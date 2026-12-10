"""Push the status changes of `dlm-status` (the tables in OUTPUT_DIR) into the DB.

    dlm-push                     # dry run (default): everything is executed in one transaction, then ROLLED BACK
    dlm-push --dry-run false     # the same, then COMMITTED

What is pushed (the tables in OUTPUT_DIR are compared with the DB export in DB_TABLES_DIR to find what dlm-status
changed; nothing else is sent):

  udm_defect_reference  UPDATE defect_status = 'CLOSED' (+ updated_at = now()) on the rows that are CLOSED in the
                        output and not CLOSED in the DB export, matched on id; only when the DB value differs
  dlm_defect_case       UPDATE current_status = 'CLOSED' (+ updated_at = now()), the same way
  dlm_status_event      INSERT the rows dlm-status added (empty id, to_status CLOSED): defect_case_id, from_status,
                        to_status, action_code ('SYSTEM_CLOSE'); every other column takes the DB default, else NULL. id: the DB default, or a new
                        uuid4 when the column has none. A case that already has a CLOSED event in the DB (e.g. a
                        second push) gets no new row.

The dry run runs exactly the same statements as the push, so it also checks the DB types, constraints and foreign
keys; it only ends with ROLLBACK instead of COMMIT. Any error stops the push and nothing is written.
Rows not found in the DB (an id of the output that the DB doesn't have) are reported and skipped.

DB credentials: DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD, DB_SCHEMA (.env, empty in git; filled in on the
server only). Log and the lists of pushed rows: <LOG_DIR>/push_<dry-run|live>_<YYYY-MM-DD_HHMMSS>/.
"""
import argparse
import logging
import os
import sys
import uuid
from datetime import datetime

import pandas as pd

from dlm_status import config
from dlm_status.io import find_table, read_table

log = logging.getLogger("dlm_status.push")

UPDATES = [(config.REFERENCE_TABLE, config.REFERENCE_STATUS), (config.CASE_TABLE, config.CASE_STATUS)]
EVENT_COLUMNS = ["defect_case_id", "from_status", "to_status", config.ACTION_CODE]
TOUCHED = "updated_at"


# --- files ---------------------------------------------------------------------------------------------------------

def _read(directory, table, label):
    location = find_table(directory, table)
    if location is None:
        raise FileNotFoundError(f"No {table}.parquet / .csv in {directory} ({label})")
    df = read_table(location)
    log.info("Read %-22s %9s rows (%s: %s)", table, f"{len(df):,}", label, location)
    return df


def _text(series):
    return series.astype("string").str.strip()


def _closed(series):
    return (_text(series).str.upper() == config.CLOSED).fillna(False).astype(bool)


def status_changes(output, export, column):
    """[id, column] of the rows CLOSED in the output and not CLOSED (or missing) in the DB export."""
    was_closed = set(_text(export.loc[_closed(export[column]), "id"]).dropna())
    changed = _closed(output[column]) & ~_text(output["id"]).isin(was_closed).fillna(False)
    rows = pd.DataFrame({"id": _text(output.loc[changed, "id"]), column: config.CLOSED}).dropna(subset=["id"])
    duplicated = rows["id"].duplicated()
    if duplicated.any():
        raise ValueError(f"{int(duplicated.sum())} id(s) appear twice in the output — check the file")
    return rows.reset_index(drop=True)


def new_events(events):
    """The rows dlm-status added: empty id, to_status CLOSED. Empty values -> NULL; an empty action_code (output saved
    before action_code was written) -> SYSTEM_CLOSE."""
    new = events[_text(events["id"]).fillna("").eq("") & _closed(events["to_status"])]
    if config.ACTION_CODE not in new.columns:
        new = new.assign(**{config.ACTION_CODE: ""})
    out = new[EVENT_COLUMNS].astype("string").apply(lambda s: s.str.strip()).replace("", pd.NA)
    missing = out[config.ACTION_CODE].isna()
    if missing.any():
        out.loc[missing, config.ACTION_CODE] = config.CLOSE_ACTION_CODE
        log.info("%s: %s new row(s) without %s in the output -> %s", config.EVENT_TABLE, int(missing.sum()),
                 config.ACTION_CODE, config.CLOSE_ACTION_CODE)
    if out["defect_case_id"].isna().any():
        raise ValueError(f"{int(out['defect_case_id'].isna().sum())} new event row(s) have no defect_case_id")
    return out.astype(object).where(out.notna(), None).reset_index(drop=True)


# --- DB --------------------------------------------------------------------------------------------------------------

def db_settings():
    missing = [k for k in ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASSWORD") if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"Missing DB setting(s) {', '.join(missing)}: fill them in .env on the server (empty in git)")
    return {"host": os.environ["DB_HOST"], "port": int(os.environ.get("DB_PORT") or "5432"),
            "dbname": os.environ["DB_NAME"], "user": os.environ["DB_USER"], "password": os.environ["DB_PASSWORD"]}


def table_columns(cur, schema, table):
    """{column: {"type", "not_null", "default"}} of schema.table; error when the table does not exist."""
    from psycopg2 import sql
    name = sql.Identifier(schema, table).as_string(cur.connection)
    cur.execute("SELECT to_regclass(%s)", (name,))
    if cur.fetchone()[0] is None:
        raise ValueError(f"Table {schema}.{table} not found in the DB")
    cur.execute("""
        SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull,
               pg_get_expr(d.adbin, d.adrelid), a.attidentity
        FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
        WHERE a.attrelid = %s::regclass AND a.attnum > 0 AND NOT a.attisdropped""", (name,))
    return {c: {"type": t, "not_null": n, "default": d or (ident or None)} for c, t, n, d, ident in cur.fetchall()}


def _need(columns, table, wanted):
    missing = [c for c in wanted if c not in columns]
    if missing:
        raise ValueError(f"{table}: column(s) {', '.join(missing)} not in the DB table")


def _temp(cur, name, columns, rows):
    from psycopg2 import sql
    from psycopg2.extras import execute_values
    cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(name)))
    cur.execute(sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(
        sql.Identifier(name), sql.SQL(", ").join(sql.SQL("{} text").format(sql.Identifier(c)) for c in columns)))
    if rows:
        execute_values(cur, sql.SQL("INSERT INTO {} VALUES %s").format(sql.Identifier(name)).as_string(cur.connection),
                       rows, page_size=5000)


def push_update(cur, schema, table, column, rows):
    """UPDATE table SET column (+ updated_at) from rows [id, column], on id, only where the value differs.
    Returns a report dict."""
    from psycopg2 import sql
    columns = table_columns(cur, schema, table)
    _need(columns, table, ["id", column])
    t = sql.Identifier(schema, table)
    id_type, value_type = sql.SQL(columns["id"]["type"]), sql.SQL(columns[column]["type"])
    _temp(cur, "_dlm_update", ["id", "value"], rows[["id", column]].values.tolist())
    join = sql.SQL("t.id = u.id::{}").format(id_type)
    cur.execute(sql.SQL("""SELECT u.id, t.id IS NOT NULL, t.{c}::text, t.{c} IS NOT DISTINCT FROM u.value::{vt}
                           FROM _dlm_update u LEFT JOIN {t} t ON {j}""").format(
        c=sql.Identifier(column), vt=value_type, t=t, j=join))
    found = pd.DataFrame(cur.fetchall(), columns=["id", "in_db", "db_value", "same"])
    touch = TOUCHED in columns
    sets = [sql.SQL("{} = u.value::{}").format(sql.Identifier(column), value_type)]
    if touch:
        sets.append(sql.SQL("{} = now()").format(sql.Identifier(TOUCHED)))
    cur.execute(sql.SQL("UPDATE {t} t SET {s} FROM _dlm_update u WHERE {j} AND t.{c} IS DISTINCT FROM u.value::{vt}")
                .format(t=t, s=sql.SQL(", ").join(sets), j=join, c=sql.Identifier(column), vt=value_type))
    report = {"table": table, "rows": len(rows), "not_in_db": int((~found["in_db"]).sum()),
              "already_same": int(found["same"].sum()), "updated": cur.rowcount, "updated_at": touch,
              "previous": found.loc[found["in_db"] & ~found["same"], "db_value"].fillna("(NULL)").value_counts()}
    report["missing_ids"] = found.loc[~found["in_db"], "id"].tolist()
    return report


def push_events(cur, schema, rows):
    """INSERT the new dlm_status_event rows (EVENT_COLUMNS + id when the DB has no default), skipping cases that
    already have a CLOSED event in the DB. Returns a report dict."""
    from psycopg2 import sql
    table = config.EVENT_TABLE
    columns = table_columns(cur, schema, table)
    _need(columns, table, EVENT_COLUMNS)
    insert = list(EVENT_COLUMNS)
    rows = rows.copy()
    if "id" in columns and not columns["id"]["default"]:
        rows["id"] = [str(uuid.uuid4()) for _ in range(len(rows))]
        insert.append("id")
        log.info("%s.id has no DB default: a new uuid4 is sent for each inserted row", table)
    required = [c for c, info in columns.items() if info["not_null"] and not info["default"] and c not in insert]
    if required:
        raise ValueError(f"{table}: NOT NULL column(s) without a default are not inserted: {', '.join(required)}")
    t = sql.Identifier(schema, table)
    _temp(cur, "_dlm_event", insert, rows[insert].values.tolist())
    case_type = sql.SQL(columns["defect_case_id"]["type"])
    exists = sql.SQL("EXISTS (SELECT 1 FROM {t} e WHERE e.defect_case_id = v.defect_case_id::{ct} "
                     "AND upper(e.to_status::text) = %s)").format(t=t, ct=case_type)
    cur.execute(sql.SQL("SELECT count(*) FILTER (WHERE {x}) FROM _dlm_event v").format(x=exists), (config.CLOSED,))
    already = cur.fetchone()[0]
    cur.execute(sql.SQL("INSERT INTO {t} ({cols}) SELECT {vals} FROM _dlm_event v WHERE NOT {x}").format(
        t=t, cols=sql.SQL(", ").join(map(sql.Identifier, insert)), x=exists,
        vals=sql.SQL(", ").join(sql.SQL("v.{}::{}").format(sql.Identifier(c), sql.SQL(columns[c]["type"]))
                                for c in insert)), (config.CLOSED,))
    not_inserted = [c for c in columns if c not in insert]
    return {"table": table, "rows": len(rows), "already_closed_event": already, "inserted": cur.rowcount,
            "columns": insert, "db_defaults": not_inserted}


# --- run -------------------------------------------------------------------------------------------------------------

def plan():
    """What to push, from OUTPUT_DIR (and the DB export): {table: DataFrame}."""
    log.info("Output (pushed): %s | DB export (to find the changes): %s", config.OUTPUT_DIR, config.DB_TABLES_DIR)
    out = {}
    for table, column in UPDATES:
        out[table] = status_changes(_read(config.OUTPUT_DIR, table, "output"),
                                    _read(config.DB_TABLES_DIR, table, "DB export"), column)
        log.info("%s: %s row(s) closed by dlm-status (CLOSED in the output, not in the DB export)", table,
                 f"{len(out[table]):,}")
    out[config.EVENT_TABLE] = new_events(_read(config.OUTPUT_DIR, config.EVENT_TABLE, "output"))
    log.info("%s: %s new row(s) (empty id, to_status CLOSED)", config.EVENT_TABLE,
             f"{len(out[config.EVENT_TABLE]):,}")
    return out


def push(conn, schema, rows, dry_run):
    """All statements in one transaction; ROLLBACK (dry run) or COMMIT. Returns the reports."""
    reports = []
    try:
        with conn.cursor() as cur:
            for table, column in UPDATES:
                r = push_update(cur, schema, table, column, rows[table])
                reports.append(r)
                log.info("%s: %s row(s) -> %s %s %s, %s already %s, %s not in the DB (skipped)%s", table,
                         f"{r['rows']:,}", "would UPDATE" if dry_run else "UPDATED", f"{r['updated']:,}", column,
                         f"{r['already_same']:,}", config.CLOSED, f"{r['not_in_db']:,}",
                         " (+ updated_at = now())" if r["updated_at"] else " (no updated_at column)")
                if len(r["previous"]):
                    log.info("%s: DB %s before:\n%s", table, column, r["previous"].to_string())
                if r["missing_ids"]:
                    log.warning("%s: ids not in the DB (first 10): %s", table, ", ".join(r["missing_ids"][:10]))
            r = push_events(cur, schema, rows[config.EVENT_TABLE])
            reports.append(r)
            log.info("%s: %s row(s) -> %s %s, %s skipped (the case already has a CLOSED event); columns sent: %s; DB "
                     "default / NULL: %s", r["table"], f"{r['rows']:,}", "would INSERT" if dry_run else "INSERTED",
                     f"{r['inserted']:,}", f"{r['already_closed_event']:,}", ", ".join(r["columns"]),
                     ", ".join(r["db_defaults"]))
    except Exception:
        conn.rollback()
        raise
    if dry_run:
        conn.rollback()
        log.info("DRY RUN: every statement ran, then ROLLBACK — nothing written. Push: dlm-push --dry-run false")
    else:
        conn.commit()
        log.info("COMMITTED")
    return reports


def main(argv=None):
    from dlm_status.cli import setup_logging
    parser = argparse.ArgumentParser(prog="dlm-push", description="Push the dlm-status changes (OUTPUT_DIR) to the "
                                     "DB: UPDATE udm_defect_reference / dlm_defect_case, INSERT dlm_status_event.")
    parser.add_argument("--dry-run", choices=["true", "false"], default="true",
                        help="true (default): run everything, then ROLLBACK; false: COMMIT")
    args = parser.parse_args(argv)
    dry_run = args.dry_run == "true"
    folder = config.LOG_DIR / f"push_{'dry-run' if dry_run else 'live'}_{datetime.now():%Y-%m-%d_%H%M%S}"
    setup_logging(folder / "push.log")
    log.info("Log file: %s", folder / "push.log")
    try:
        rows = plan()
        for table, df in rows.items():
            df.to_csv(folder / f"{table}_{'update' if table != config.EVENT_TABLE else 'insert'}.csv", index=False)
        import psycopg2
        schema = os.environ.get("DB_SCHEMA") or "public"
        settings = db_settings()
        log.info("DB %s:%s/%s schema %s as %s", settings["host"], settings["port"], settings["dbname"], schema,
                 settings["user"])
        conn = psycopg2.connect(connect_timeout=15, application_name="dlm_status_push", **settings)
        try:
            push(conn, schema, rows, dry_run)
        finally:
            conn.close()
    except BaseException as e:
        if isinstance(e, SystemExit) and e.code in (0, None):
            raise
        log.exception("!! PUSH FAILED — nothing written")
        logging.shutdown()
        sys.exit(1)
    logging.shutdown()


if __name__ == "__main__":
    main()
