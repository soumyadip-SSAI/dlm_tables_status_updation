"""dlm-push on a real (throwaway) Postgres: UPDATE the closed references / cases, INSERT the CLOSED events; the dry run
rolls everything back. Skipped without pgserver / psycopg2 (pip install pgserver psycopg2-binary)."""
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


@pytest.fixture
def files(tmp_path, monkeypatch):
    """DB export + dlm-status output: R1 / R2 and their cases closed, one CLOSED event each (empty id)."""
    export, out = tmp_path / "export", tmp_path / "out"
    export.mkdir(), out.mkdir()
    monkeypatch.setattr(config, "DB_TABLES_DIR", export)
    monkeypatch.setattr(config, "OUTPUT_DIR", out)
    ref = pd.DataFrame({"id": [R1, R2, R3], "defect_id": ["a", "b", "c"], "defect_status": ["IN_PROGRESS"] * 3})
    case = pd.DataFrame({"id": [C1, C2, C3], "defect_reference_id": [R1, R2, R3],
                         "current_status": ["DEFECT_ASSIGNED"] * 3})
    event = pd.DataFrame({"id": ["e1", "e2"], "defect_case_id": [C1, C2], "from_status": ["", ""],
                          "to_status": ["DEFECT_ASSIGNED"] * 2, "action_code": ["ASSIGN"] * 2})
    ref.to_csv(export / "udm_defect_reference.csv", index=False)
    case.to_csv(export / "dlm_defect_case.csv", index=False)
    ref.assign(defect_status=["CLOSED", "CLOSED", "IN_PROGRESS"]).to_csv(out / "udm_defect_reference.csv", index=False)
    case.assign(current_status=["CLOSED", "CLOSED", "DEFECT_ASSIGNED"]).to_csv(out / "dlm_defect_case.csv", index=False)
    added = pd.DataFrame({"id": ["", ""], "defect_case_id": [C1, C2], "from_status": ["DEFECT_ASSIGNED", ""],
                          "to_status": ["CLOSED", "CLOSED"], "action_code": ["SYSTEM_CLOSE", ""]})   # C2: older output
    pd.concat([event, added]).to_csv(out / "dlm_status_event.csv", index=False)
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


def test_plan_finds_only_the_changes(files):
    rows = push.plan()
    assert rows["udm_defect_reference"]["id"].tolist() == [R1, R2]
    assert rows["dlm_defect_case"]["id"].tolist() == [C1, C2]
    assert rows["dlm_status_event"].to_dict("records") == [
        {"defect_case_id": C1, "from_status": "DEFECT_ASSIGNED", "to_status": "CLOSED", "action_code": "SYSTEM_CLOSE"},
        {"defect_case_id": C2, "from_status": None, "to_status": "CLOSED", "action_code": "SYSTEM_CLOSE"}]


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
    out = config.OUTPUT_DIR / "dlm_status_event.csv"
    df = pd.read_csv(out, dtype=str, keep_default_na=False)
    df.loc[3, "defect_case_id"] = "00000000-0000-0000-0000-0000000000ff"          # no such case: foreign key error
    df.to_csv(out, index=False)
    before = state(conn)
    with pytest.raises(psycopg2.errors.ForeignKeyViolation):
        push.push(conn, "public", push.plan(), dry_run=False)
    assert state(conn) == before                                                    # the updates were rolled back too
