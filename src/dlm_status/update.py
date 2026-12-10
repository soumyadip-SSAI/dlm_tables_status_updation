"""Setting a status column to CLOSED on the selected rows, and the list of the rows that changed."""
import pandas as pd

from dlm_status import config
from dlm_status.matching import match_key


def close_rows(df, selected, column, closed, show):
    """df with `column` = closed on the selected rows that are not already closed (compared trimmed, any case).
    Returns (table, changes): changes has the `show` columns, old_<column> and new_<column> of the changed rows."""
    current = df[column].astype("string").str.strip().str.upper()
    change = (selected & (current != closed.upper()).fillna(True)).astype(bool)
    out = df.copy()
    out.loc[change, column] = closed
    changes = df.loc[change, [c for c in show if c in df.columns]].copy()
    changes[f"old_{column}"] = df.loc[change, column]
    changes[f"new_{column}"] = closed
    return out, changes.reset_index(drop=True)


def cases_of(cases, reference_ids):
    """Mask over dlm_defect_case: the cases whose defect_reference_id is one of reference_ids."""
    wanted = set(match_key(pd.Series(list(reference_ids), dtype="string")).dropna())
    return match_key(cases["defect_reference_id"]).isin(wanted).fillna(False).astype(bool)


def closing_events(events, case_ids, closed, order_column="action_at", action_code=None):
    """One new dlm_status_event row per case (dlm_defect_case.id = defect_case_id): from_status = to_status of the
    case's latest event (latest action_at; file order when equal or empty), to_status = closed, action_code =
    action_code (when given; the column is added when the table has none), every other column empty.
    Returns (new rows, case ids without any event: their from_status stays empty)."""
    case_ids = list(dict.fromkeys(case_ids))
    keys = match_key(events["defect_case_id"])
    own = events.assign(_key=keys)[keys.isin(set(match_key(pd.Series(case_ids, dtype="string")).dropna()))]
    if order_column in own.columns:
        own = own.assign(_t=pd.to_datetime(own[order_column], errors="coerce", utc=True))
        own = own.sort_values("_t", kind="mergesort", na_position="first")
    latest = own.drop_duplicates("_key", keep="last").set_index("_key")["to_status"]
    case_keys = match_key(pd.Series(case_ids, dtype="string"))
    new = pd.DataFrame(None, index=range(len(case_ids)), columns=events.columns, dtype=object)
    new["defect_case_id"] = case_ids
    new["from_status"] = [latest.get(k) if pd.notna(k) else None for k in case_keys]
    new["to_status"] = closed
    if action_code is not None:
        new[config.ACTION_CODE] = action_code
    without = [c for c, k in zip(case_ids, case_keys) if k not in latest.index]
    return new, without
