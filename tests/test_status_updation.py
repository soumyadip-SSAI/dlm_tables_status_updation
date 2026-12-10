"""The whole run on local files: silver keys -> udm_defect_reference (CLOSED) -> dlm_defect_case (CLOSED)."""
from pathlib import Path

import pandas as pd
import pytest

from dlm_status import config, pipeline
from dlm_status.cli import main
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


def test_run_closes_matched_references_and_their_cases(setup, caplog):
    summary = pipeline.run([SURVEY], setup / "logs")
    events = pd.read_csv(setup / "out/dlm_status_event.csv", dtype=str, keep_default_na=False)
    assert len(events) == 5 and events.iloc[:3]["id"].tolist() == ["e1", "e2", "e3"]   # existing rows kept
    new = events.iloc[3:]
    assert new["defect_case_id"].tolist() == ["case-1", "case-2"]                  # the cases closed in this run
    assert new["from_status"].tolist() == ["WORK_DONE", ""]                       # latest event; case-2 has none
    assert new["to_status"].tolist() == ["CLOSED", "CLOSED"]
    assert new["action_code"].tolist() == ["SYSTEM_CLOSE", "SYSTEM_CLOSE"]
    assert (new[["id", "action_at"]] == "").all().all()                          # every other column empty
    assert "1 closed case(s) have no event" in caplog.text
    refs = pd.read_csv(setup / "out/udm_defect_reference.csv", dtype=str, keep_default_na=False)
    # ref-a (roughness R-1 in N/1), ref-b (pothole 7), ref-c already CLOSED; ref-d (other survey's silver), ref-e
    # (rutting collection), ref-f (other UPC) untouched
    assert refs["defect_status"].tolist() == ["CLOSED", "CLOSED", "CLOSED", "OPEN", "OPEN", "OPEN"]
    assert refs["other"].tolist() == ["", "x", "", "", "", ""]                      # other columns as read
    cases = pd.read_parquet(setup / "out/dlm_defect_case.parquet")                  # same name and format
    assert cases["current_status"].tolist() == ["CLOSED", "CLOSED", "OPEN", "CLOSED"]
    assert summary == {"references_matched": 3, "references_changed": 2, "cases_matched": 3, "cases_changed": 2,
                       "events_added": 2,
                       "saved": [setup / "out/udm_defect_reference.csv", setup / "out/dlm_defect_case.parquet",
                                 setup / "out/dlm_status_event.csv"]}
    changes = pd.read_csv(setup / "logs/dlm_defect_case_changes.csv")
    assert changes["old_current_status"].tolist() == ["OPEN", "IN_PROGRESS"]
    report = pd.read_csv(setup / "logs/match_report.csv")
    assert report.set_index("table").loc["master_roughness_parent", "keys_matched"] == 1
    assert not report.set_index("table").loc["master_ravelling", "file"]            # no file: reported


def test_dry_run_writes_nothing_and_next_run_builds_on_the_output(setup, monkeypatch):
    pipeline.run([SURVEY], setup / "logs", dry_run=True)
    assert not (setup / "out").exists()
    pipeline.run([SURVEY], setup / "logs")
    other = {"Zone": "B", "Phase": "1", "Cycle": "1", "UPC": "N/2"}
    pipeline.run([other], setup / "logs2")                    # reads the first run's output: both add up
    refs = pd.read_csv(setup / "out/udm_defect_reference.csv", dtype=str, keep_default_na=False)
    assert refs["defect_status"].tolist() == ["CLOSED", "CLOSED", "CLOSED", "CLOSED", "OPEN", "OPEN"]
    pipeline.run([SURVEY], setup / "logs4")                   # same survey again: nothing new, no second event
    assert len(pd.read_csv(setup / "out/dlm_status_event.csv")) == 5
    pipeline.run([other], setup / "logs3", fresh=True)        # --fresh: from the DB export again
    refs = pd.read_csv(setup / "out/udm_defect_reference.csv", dtype=str, keep_default_na=False)
    assert refs["defect_status"].tolist() == ["OPEN", "OPEN", "CLOSED", "CLOSED", "OPEN", "OPEN"]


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
    main(["--upc-list", str(listed), "--dry-run"])
    [folder] = (tmp_path / "cli_logs").iterdir()
    assert folder.name.startswith("dry-run_") and "DRY RUN" in (folder / "run.log").read_text(encoding="utf-8")
    assert not (setup / "out").exists()
