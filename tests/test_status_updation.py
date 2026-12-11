"""The whole run on local files: silver keys -> udm_defect_reference (CLOSED) -> dlm_defect_case (CLOSED); only the
changed rows (and the dlm_status_event rows to insert) are saved."""
import logging
from pathlib import Path

import pandas as pd
import pytest

from dlm_status import config, pipeline
from dlm_status.cli import main
from dlm_status.io import read_columns
from dlm_status.matching import match_key, match_references
from dlm_status.surveys import read_surveys, survey_folder

SURVEY = {"Zone": "B", "Phase": "1", "Cycle": "1", "UPC": "N/1"}


def write(df, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    (df.to_parquet if path.suffix == ".parquet" else lambda p: df.to_csv(p, index=False))(path)


@pytest.fixture
def setup(tmp_path, monkeypatch):
    db, silver, out = tmp_path / "db", tmp_path / "silver", tmp_path / "out"
    monkeypatch.setattr(config, "DB_TABLES_DIR", db)
    monkeypatch.setattr(config, "SILVER_INPUT_DIR", silver)
    monkeypatch.setattr(config, "OUTPUT_DIR", out)
    folder = silver / survey_folder(SURVEY) / "dlm_kpi_new"
    # roughness parent: matched on defect_id (an empty one matches nothing)
    write(pd.DataFrame({"id": ["1", "2", "3"], "upc": ["N_1"] * 3, "defect_id": ["R-1", "", "R-9"]}),
          folder / "master_roughness_parent.parquet")
    write(pd.DataFrame({"id": ["1"], "upc": ["N_1"], "defect_id": ["R-1"]}),           # csv copy: not read
          folder / "master_roughness_parent.csv")
    # pothole: matched on the silver id; '7.0' = '7'
    write(pd.DataFrame({"id": ["7.0", "8"], "upc": ["N/1", "N/1"]}), folder / "master_pothole.csv")
    write(pd.DataFrame({"id": ["c1"], "upc": ["N/1"]}), silver / "Zone=B/Phase=1/Cycle=1/UPC=N_2/master_pothole.csv")

    write(pd.DataFrame({
        "id": ["ref-a", "ref-b", "ref-c", "ref-d", "ref-e", "ref-f"],
        "defect_collection": ["roughness_parent", "pothole_child_ca", "pothole_child_ca", "pothole_child_ca",
                              "rutting_parent", "roughness_parent"],
        "defect_id": ["R-1", "7", "8", "c1", "R-1", "R-1"],
        "upc": ["N/1", "N_1", "N/1", "N/1", "N/1", "N/2"],        # ref-f: same defect_id, other UPC
        "defect_status": ["OPEN", "OPEN", "CLOSED", "OPEN", "OPEN", "OPEN"],
        "other": ["", "x", "", "", "", ""]}), db / "udm_defect_reference.csv")
    write(pd.DataFrame({"id": ["case-1", "case-2", "case-3", "case-4"],
                        "defect_reference_id": ["ref-a", "ref-b", "ref-e", "ref-c"],
                        "current_status": ["OPEN", "IN_PROGRESS", "OPEN", "CLOSED"]}), db / "dlm_defect_case.parquet")
    # case-1: two events, the later one (action_at) gives from_status; case-2: no event
    write(pd.DataFrame({"id": ["e1", "e2", "e3"], "defect_case_id": ["case-1", "case-3", "case-1"],
                        "from_status": ["", "", "DEFECT_ASSIGNED"], "to_status": ["DEFECT_ASSIGNED", "DEFECT_ASSIGNED", "WORK_DONE"],
                        "action_code": ["ASSIGN", "ASSIGN", "DONE"],
                        "action_at": ["2026-12-09 08:00:00+00:00", "2026-12-09 08:00:00+00:00", "2026-12-09 09:00:00+00:00"]}),
          db / "dlm_status_event.csv")
    return tmp_path


def read(path):
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def test_run_saves_only_the_changes(setup, caplog):
    caplog.set_level(logging.INFO)
    summary = pipeline.run([SURVEY], setup / "logs" / "run_2026-12-11_100000")
    out = setup / "out" / "run_2026-12-11_100000"                                  # one folder per run
    # ref-a (roughness R-1 in N/1), ref-b (pothole 7); ref-c already CLOSED; ref-d (other survey's silver), ref-e
    # (rutting collection), ref-f (other UPC) untouched
    refs = read(out / "udm_defect_reference.csv")
    assert refs.columns.tolist() == ["id", "defect_status", "old_defect_status", "defect_collection", "defect_id",
                                     "upc"]
    assert refs["id"].tolist() == ["ref-a", "ref-b"] and set(refs["defect_status"]) == {"CLOSED"}
    assert refs["old_defect_status"].tolist() == ["OPEN", "OPEN"]
    cases = read(out / "dlm_defect_case.csv")
    assert cases.columns.tolist() == ["id", "current_status", "old_current_status", "defect_reference_id"]
    assert cases["id"].tolist() == ["case-1", "case-2"] and set(cases["current_status"]) == {"CLOSED"}
    assert cases["old_current_status"].tolist() == ["OPEN", "IN_PROGRESS"]
    # rows to insert: from_status = latest event (action_at) of the case; case-2 has no event
    assert read(out / "dlm_status_event.csv").to_dict("records") == [
        {"defect_case_id": "case-1", "from_status": "WORK_DONE", "to_status": "CLOSED", "action_code": "SYSTEM_CLOSE"},
        {"defect_case_id": "case-2", "from_status": "", "to_status": "CLOSED", "action_code": "SYSTEM_CLOSE"}]
    assert "1 closed case(s) have no event" in caplog.text
    # only the needed columns are read from the DB export ('other', from_status, ... are not)
    assert "(columns id, defect_collection, defect_id, defect_status, upc)" in caplog.text
    assert "(columns defect_case_id, to_status, action_at)" in caplog.text
    assert summary == {"references_matched": 3, "references_changed": 2, "cases_matched": 3, "cases_changed": 2,
                       "events_added": 2,
                       "saved": [out / "udm_defect_reference.csv", out / "dlm_defect_case.csv",
                                 out / "dlm_status_event.csv"]}
    logs = setup / "logs" / "run_2026-12-11_100000"
    assert read(logs / "dlm_defect_case_changes.csv")["old_current_status"].tolist() == ["OPEN", "IN_PROGRESS"]
    assert len(read(logs / "dlm_status_event_added.csv")) == 2
    report = pd.read_csv(logs / "match_report.csv")
    assert report.set_index("table").loc["master_roughness_parent", "keys_matched"] == 1
    assert not report.set_index("table").loc["master_ravelling", "file"]            # no file: reported


def test_dry_run_writes_nothing_and_every_run_starts_from_the_export(setup):
    pipeline.run([SURVEY], setup / "logs" / "dry-run_1", dry_run=True)
    assert not (setup / "out").exists()
    pipeline.run([SURVEY], setup / "logs" / "run_1")
    other = {"Zone": "B", "Phase": "1", "Cycle": "1", "UPC": "N/2"}
    pipeline.run([other], setup / "logs" / "run_2")
    assert read(setup / "out/run_2/udm_defect_reference.csv")["id"].tolist() == ["ref-d"]   # this run's survey only
    assert read(setup / "out/run_2/dlm_defect_case.csv").empty                    # ref-d has no case
    assert read(setup / "out/run_2/dlm_status_event.csv").columns.tolist() == config.EVENT_COLUMNS
    assert read(setup / "out/run_1/udm_defect_reference.csv")["id"].tolist() == ["ref-a", "ref-b"]   # kept


def test_read_columns(tmp_path):
    path = tmp_path / "t.csv"
    path.write_bytes(b'\xef\xbb\xbfid,a,b,c\n1,,"x,y",z\n2,"line\nbreak",,\n')    # BOM, quoted comma / newline
    df = read_columns(path, ["id", "b"], ["c", "missing"])
    assert df.columns.tolist() == ["id", "b", "c"]
    assert df.astype(object).values.tolist() == [["1", "x,y", "z"], ["2", "", ""]]   # empty stays ''
    assert read_columns(path, ["a"])["a"].tolist() == ["", "line\nbreak"]
    with pytest.raises(ValueError, match="no column.s. missing"):
        read_columns(path, ["id", "missing"])
    pd.DataFrame({"id": [1, 2], "a": ["p", None]}).to_parquet(tmp_path / "t.parquet")
    assert read_columns(tmp_path / "t.parquet", ["a"], ["zz"]).columns.tolist() == ["a"]


def test_output_folder_must_differ_from_the_db_export(setup, monkeypatch):
    monkeypatch.setattr(config, "OUTPUT_DIR", config.DB_TABLES_DIR)
    with pytest.raises(ValueError, match="never overwritten"):
        pipeline.run([SURVEY], setup / "logs")


def test_missing_status_column_is_refused(setup):
    write(pd.DataFrame({"id": ["a"], "defect_collection": ["x"], "defect_id": ["1"]}),
          setup / "db/udm_defect_reference.csv")
    with pytest.raises(ValueError, match="defect_status"):
        pipeline.run([SURVEY], setup / "logs")


def test_match_without_upc_and_one_key_several_references():
    refs = pd.DataFrame({"defect_collection": ["pothole_child_ca"] * 3, "defect_id": ["5", "5", "6"]})
    keys = pd.DataFrame({"upc": ["N/1"], "id": ["5.0"]})
    mask, report = match_references(keys, "id", refs, ["pothole_child_ca"])
    assert mask.tolist() == [True, True, False] and report["keys_matched"] == 1 and not report["matched_on_upc"]
    assert match_key(pd.Series([" 12.0 ", "", "a"])).tolist()[::2] == ["12", "a"]


def test_survey_list(tmp_path):
    path = tmp_path / "list.csv"
    path.write_text("UPC,Phase,Cycle,Zone\nN_01002_01001_GJ,1.0,1,Zone=B\nN/01002/01001/GJ,1,1,B\n")
    assert read_surveys(path) == [{"Zone": "B", "Phase": "1", "Cycle": "1", "UPC": "N/01002/01001/GJ"}]
    path.write_text("upc,phase,cycle,zone\nN/1,,1,B\n")
    with pytest.raises(ValueError, match="every row needs"):
        read_surveys(path)


def test_cli_dry_run(setup, monkeypatch, tmp_path):
    monkeypatch.setattr(config, "LOG_DIR", tmp_path / "cli_logs")
    listed = tmp_path / "list.csv"
    listed.write_text("upc,phase,cycle,zone\nN/1,1,1,B\n")
    main(["--upc-list", str(listed), "--dry-run", "--fresh"])                # --fresh: accepted, no effect
    [folder] = (tmp_path / "cli_logs").iterdir()
    assert folder.name.startswith("dry-run_") and "DRY RUN" in (folder / "run.log").read_text(encoding="utf-8")
    assert not (setup / "out").exists()
