"""dlm-push on a real (throwaway) Postgres: the change files of a dlm-status run folder -> UPDATE the closed references
/ cases, INSERT the CLOSED events; the dry run rolls everything back. Skipped without pgserver / psycopg2 (pip install pgserver psycopg2-binary)."""
import pandas as pd
import pytest

from dlm_status import config, push

pgserver = pytest.importorskip("pgserver")
psycopg2 = pytest.importorskip("psycopg2")

R1, R2, R3 = ("00000000-0000-0000-0000-0000000000a1", "00000000-0000-0000-0000-0000000000a2",
              "00000000-0000-0000-0000-0000000000a3")
C1, C2, C3 = ("00000000-0000-0000-0000-0000000000c1", "00000000-0000-0000-0000-0000000000c2",
              "00000000-0000-0000-0000-0000000000c3")
DDL = f"""
DROP TABLE IF EXISTS dlm_status_event, dlm_defect_case, udm_defect_reference;
CREATE TYPE status_t AS ENUM ('IN_PROGRESS', 'CLOSED');
CREATE TABLE udm_defect_reference (id uuid PRIMARY KEY, defect_id text, defect_status status_t NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT '2000-01-01');
CREATE TABLE dlm_defect_case (id uuid PRIMARY KEY, defect_reference_id uuid REFERENCES udm_defect_reference(id),
    current_status text NOT NULL, updated_at timestamptz NOT NULL DEFAULT '2000-01-01');
CREATE TABLE dlm_status_event (id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    defect_case_id uuid NOT NULL REFERENCES dlm_defect_case(id), from_status text, to_status text NOT NULL,
    action_code text, is_auto boolean NOT NULL DEFAULT false, action_at timestamptz NOT NULL DEFAULT now());
INSERT INTO udm_defect_reference (id, defect_id, defect_status) VALUES
    ('{R1}', 'a', 'IN_PROGRESS'), ('{R2}', 'b', 'IN_PROGRESS'), ('{R3}', 'c', 'IN_PROGRESS');
INSERT INTO dlm_defect_case (id, defect_reference_id, current_status) VALUES
    ('{C1}', '{R1}', 'DEFECT_ASSIGNED'), ('{C2}', '{R2}', 'DEFECT_ASSIGNED'), ('{C3}', '{R3}', 'DEFECT_ASSIGNED');
INSERT INTO dlm_status_event (defect_case_id, to_status, action_code) VALUES
    ('{C1}', 'DEFECT_ASSIGNED', 'ASSIGN'), ('{C2}', 'DEFECT_ASSIGNED', 'ASSIGN');
"""


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    server = pgserver.get_server(str(tmp_path_factory.mktemp("pg")), cleanup_mode="stop")
    yield server
    server.cleanup()


@pytest.fixture
def conn(db):
    c = psycopg2.connect(db.get_uri())
    with c.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS dlm_status_event, dlm_defect_case, udm_defect_reference; "
                    "DROP TYPE IF EXISTS status_t")
        cur.execute(DDL)
    c.commit()
    yield c
    c.close()


LATEST, OLDER = "run_2026-12-11_100000", "run_2026-12-11_090000"


def write_run(folder, refs, cases, events):
    folder.mkdir(parents=True)
    pd.DataFrame({"id": refs, "defect_status": "CLOSED", "old_defect_status": "IN_PROGRESS"}).to_csv(
        folder / "udm_defect_reference.csv", index=False)
    pd.DataFrame({"id": cases, "current_status": "CLOSED", "old_current_status": "DEFECT_ASSIGNED"}).to_csv(
        folder / "dlm_defect_case.csv", index=False)
    events.to_csv(folder / "dlm_status_event.csv", index=False)


@pytest.fixture
def files(tmp_path, monkeypatch):
    """Two dlm-status run folders: the latest closes R1 / R2 and their cases (one CLOSED event each), the older R3."""
    out = tmp_path / "out"
    monkeypatch.setattr(config, "OUTPUT_DIR", out)
    write_run(out / LATEST, [R1, R2], [C1, C2],
              pd.DataFrame({"defect_case_id": [C1, C2], "from_status": ["DEFECT_ASSIGNED", ""],
                            "to_status": ["CLOSED", "CLOSED"], "action_code": ["SYSTEM_CLOSE", ""]}))
    write_run(out / OLDER, [R3], [C3],
              pd.DataFrame({"defect_case_id": [C3], "from_status": [""], "to_status": ["CLOSED"],
                            "action_code": ["SYSTEM_CLOSE"]}))
    (out / "not_a_run").mkdir()
    return tmp_path


def state(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT defect_status::text, updated_at > '2001-01-01' FROM udm_defect_reference ORDER BY id")
        refs = cur.fetchall()
        cur.execute("SELECT current_status FROM dlm_defect_case ORDER BY id")
        cases = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT defect_case_id::text, from_status, to_status, action_code, is_auto FROM dlm_status_event "
                    "WHERE to_status = 'CLOSED' ORDER BY defect_case_id")
        events = cur.fetchall()
    conn.rollback()
    return refs, cases, events


def test_plan_reads_the_latest_run_folder(files):
    rows = push.plan()
    assert rows["udm_defect_reference"].to_dict("records") == [{"id": R1, "defect_status": "CLOSED"},
                                                               {"id": R2, "defect_status": "CLOSED"}]
    assert rows["dlm_defect_case"]["id"].tolist() == [C1, C2]
    assert rows["dlm_status_event"].to_dict("records") == [
        {"defect_case_id": C1, "from_status": "DEFECT_ASSIGNED", "to_status": "CLOSED", "action_code": "SYSTEM_CLOSE"},
        {"defect_case_id": C2, "from_status": None, "to_status": "CLOSED", "action_code": "SYSTEM_CLOSE"}]


def test_plan_of_a_given_run_folder(files):
    assert push.plan(OLDER)["udm_defect_reference"]["id"].tolist() == [R3]
    assert push.plan(str(config.OUTPUT_DIR / OLDER))["dlm_defect_case"]["id"].tolist() == [C3]   # full path


def test_whole_table_or_no_run_is_refused(files, monkeypatch):
    path = config.OUTPUT_DIR / LATEST / "dlm_defect_case.csv"
    pd.DataFrame({"id": [C1, C2], "current_status": ["CLOSED", "DEFECT_ASSIGNED"]}).to_csv(path, index=False)
    with pytest.raises(ValueError, match="not a change file"):
        push.plan()
    monkeypatch.setattr(config, "OUTPUT_DIR", files / "empty")
    with pytest.raises(FileNotFoundError, match="run dlm-status first"):
        push.plan()


def test_dry_run_rolls_back(files, conn):
    before = state(conn)
    reports = push.push(conn, "public", push.plan(), dry_run=True)
    assert [r.get("updated", r.get("inserted")) for r in reports] == [2, 2, 2]
    assert state(conn) == before


def test_push_updates_and_inserts_once(files, conn):
    push.push(conn, "public", push.plan(), dry_run=False)
    refs, cases, events = state(conn)
    assert refs == [("CLOSED", True), ("CLOSED", True), ("IN_PROGRESS", False)]     # updated_at only on changed rows
    assert cases == ["CLOSED", "CLOSED", "DEFECT_ASSIGNED"]
    assert events == [(C1, "DEFECT_ASSIGNED", "CLOSED", "SYSTEM_CLOSE", False),
                      (C2, None, "CLOSED", "SYSTEM_CLOSE", False)]
    # pushed again: nothing new (rows already CLOSED, cases already have a CLOSED event)
    reports = push.push(conn, "public", push.plan(), dry_run=False)
    assert [r.get("updated", r.get("inserted")) for r in reports] == [0, 0, 0]
    assert reports[0]["already_same"] == 2 and reports[2]["already_closed_event"] == 2
    assert len(state(conn)[2]) == 2


def test_error_writes_nothing(files, conn):
    out = config.OUTPUT_DIR / LATEST / "dlm_status_event.csv"
    df = pd.read_csv(out, dtype=str, keep_default_na=False)
    df.loc[1, "defect_case_id"] = "00000000-0000-0000-0000-0000000000ff"          # no such case: foreign key error
    df.to_csv(out, index=False)
    before = state(conn)
    with pytest.raises(psycopg2.errors.ForeignKeyViolation):
        push.push(conn, "public", push.plan(), dry_run=False)
    assert state(conn) == before                                                    # the updates were rolled back too
