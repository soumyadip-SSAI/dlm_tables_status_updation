"""Command line: `dlm-status` (or `python -m dlm_status`).

    dlm-status --dry-run                 # every survey of upc_to_run.csv: match and report, nothing written
    dlm-status                           # match, set CLOSED, save to OUTPUT_DIR
    dlm-status --upc-list other.csv      # the surveys of another CSV (upc, phase, cycle, zone)
    dlm-status --fresh                   # start from the DB export, not from the previous run's output

Log: <LOG_DIR>/<run|dry-run>_<YYYY-MM-DD_HHMMSS>/run.log, with the match report and the changed rows next to it.
Exit code 1 when the run failed.
"""
import argparse
import logging
import sys
from datetime import datetime

from dlm_status import config

log = logging.getLogger("dlm_status")


def setup_logging(log_file):
    log_file.parent.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%Y-%m-%d %H:%M:%S")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(log_file, encoding="utf-8")):
        handler.setFormatter(fmt)
        root.addHandler(handler)
    for noisy in ("boto3", "botocore", "s3transfer", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def build_parser():
    parser = argparse.ArgumentParser(prog="dlm-status", description="Set udm_defect_reference.defect_status and "
                                     "dlm_defect_case.current_status to CLOSED for the defects of the listed surveys, "
                                     "and add a CLOSED dlm_status_event row per closed case.")
    parser.add_argument("--upc-list", metavar="CSV", help="survey list (default: UPC_LIST_FILE, upc_to_run.csv)")
    parser.add_argument("--dry-run", action="store_true", help="match and report only, nothing written to S3")
    parser.add_argument("--fresh", action="store_true",
                        help="read udm_defect_reference / dlm_defect_case from the DB export, not from the output "
                             "folder of a previous run")
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    from dlm_status.pipeline import run
    from dlm_status.surveys import describe, read_surveys

    run_folder = config.LOG_DIR / f"{'dry-run' if args.dry_run else 'run'}_{datetime.now():%Y-%m-%d_%H%M%S}"
    setup_logging(run_folder / "run.log")
    log.info("Log file: %s", run_folder / "run.log")
    try:
        surveys = read_surveys(args.upc_list or config.UPC_LIST_FILE)
        log.info("%s survey(s) from %s:\n  %s", len(surveys), args.upc_list or config.UPC_LIST_FILE,
                 "\n  ".join(describe(s) for s in surveys))
        summary = run(surveys, run_folder, dry_run=args.dry_run, fresh=args.fresh)
    except Exception:
        log.exception("FAILED")
        logging.shutdown()
        sys.exit(1)
    log.info("Done: %s reference(s) set to CLOSED (%s matched), %s case(s) set to CLOSED (%s matched), %s CLOSED "
             "event(s) added%s", summary["references_changed"], summary["references_matched"],
             summary["cases_changed"], summary["cases_matched"], summary["events_added"],
             " — DRY RUN, nothing saved" if args.dry_run else "")
    logging.shutdown()


if __name__ == "__main__":
    main()
