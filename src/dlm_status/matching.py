"""Silver keys -> udm_defect_reference rows (same rules as the RIS KPI status lookup).

A udm_defect_reference row is matched when
  - its defect_collection is one of the silver table's collections (config.SILVER_TABLES), and
  - its defect_id equals the silver key (roughness / rutting parent: defect_id, ravelling / pothole / cracking: id),
    compared as trimmed text ('123.0' = '123'; an empty key matches nothing), and
  - its upc equals the silver row's upc ('_' / '/' and case ignored), when udm_defect_reference has a upc column with
    values and the silver table has upc.
Every reference that matches is used (when one key matches several references, all of them; logged).
"""
import logging

import pandas as pd

log = logging.getLogger(__name__)


def match_key(series):
    """Trimmed text; a number read as float ('123.0') matches its text form ('123'); empty = null."""
    return (series.astype("string").str.strip().str.replace(r"^(-?\d+)\.0+$", r"\1", regex=True)
            .replace("", pd.NA))


def upc_key(series):
    return series.astype("string").str.strip().str.replace("_", "/", regex=False).str.upper().replace("", pd.NA)


def match_references(silver_keys, key, references, collections, label=""):
    """Boolean mask over `references` (udm_defect_reference): the rows matched by the silver keys.
    silver_keys: DataFrame [upc, key] (silver.load_keys). Returns (mask, report dict)."""
    in_collection = references["defect_collection"].astype("string").str.strip().isin(collections).fillna(False)
    ref_key = match_key(references["defect_id"])
    ref_upc = upc_key(references["upc"]) if "upc" in references.columns else pd.Series(pd.NA, index=references.index)
    keys = match_key(silver_keys[key])
    upcs = upc_key(silver_keys["upc"])
    scoped = bool(ref_upc[in_collection].notna().any() and upcs.notna().any())

    if scoped:
        wanted = set(zip(upcs[keys.notna()], keys[keys.notna()]))
        pairs = pd.Series(list(zip(ref_upc, ref_key)), index=references.index)
        mask = in_collection & pairs.isin(wanted) & ref_key.notna()
        found = set(pairs[mask])
        keys_matched = sum(1 for pair in wanted if pair in found)
        n_keys = len(wanted)
    else:
        wanted = set(keys.dropna())
        mask = in_collection & ref_key.isin(wanted).fillna(False)
        keys_matched = len(set(ref_key[mask]))
        n_keys = len(wanted)
    mask = mask.fillna(False).astype(bool)

    shared = int(mask.sum()) - keys_matched
    if shared > 0:
        log.warning("  %s: %s more reference(s) than matched keys — one key matches several references, all of "
                    "them are used", label, shared)
    report = {"silver_rows": len(silver_keys), "silver_keys": n_keys, "keys_matched": keys_matched,
              "keys_not_matched": n_keys - keys_matched, "references_matched": int(mask.sum()),
              "matched_on_upc": scoped}
    return mask, report
