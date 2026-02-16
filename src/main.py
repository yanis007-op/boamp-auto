import os
import requests
from datetime import datetime, timezone, date
from typing import List, Dict, Any, Optional

from supabase import create_client

ODSOFT_ENDPOINT = "https://boamp-datadila.opendatasoft.com/api/records/1.0/search/"
DATASET = "boamp"

# Limites pratiques
ODS_MAX_START = 10000          # Opendatasoft record start hard limit (souvent 10k)
ODS_ROWS = 1000               # rows par page (1000 max généralement)
SUPA_PAGE_SIZE = 1000         # pagination Supabase select
DELETE_CHUNK = 100            # delete par lot


def today_iso() -> str:
    # date du jour UTC (stable pour GitHub Actions)
    return datetime.now(timezone.utc).date().isoformat()


def parse_datelimitereponse(raw_record: Dict[str, Any]) -> Optional[date]:
    """
    Ex: "2015-03-12T11:00:00+00:00" -> date(2015, 3, 12)
    """
    fields = (raw_record.get("raw") or {}).get("fields") or {}
    dlr = fields.get("datelimitereponse")
    if not dlr:
        return None
    try:
        # ISO 8601 avec timezone
        dt = datetime.fromisoformat(dlr.replace("Z", "+00:00"))
        return dt.date()
    except Exception:
        return None


def fetch_boamp_open(rows: int = ODS_ROWS) -> List[Dict[str, Any]]:
    """
    Récupère les avis BOAMP encore ouverts : datelimitereponse >= aujourd'hui.
    Pagination via start, stop à ODS_MAX_START.
    """
    today = today_iso()
    where = f"datelimitereponse >= date'{today}'"

    all_records: List[Dict[str, Any]] = []
    start = 0

    while start < ODS_MAX_START:
        params = {
            "dataset": DATASET,
            "rows": rows,
            "start": start,
            "where": where,
            # les plus urgents d'abord
            "sort": "-datelimitereponse",
        }

        r = requests.get(ODSOFT_ENDPOINT, params=params, timeout=30)
        r.raise_for_status()
        data = r.json()
        records = data.get("records", []) or []

        if not records:
            break

        all_records.extend(records)
        start += rows

        # Si on atteint la limite ODS, on stop proprement
        if start >= ODS_MAX_START:
            print(f"⚠️ Stop pagination: reached ODS start limit ({ODS_MAX_START}).")

    return all_records


def supabase_client():
    supabase_url = os.getenv("SUPABASE_URL")
    supabase_key = os.getenv("SUPABASE_SERVICE_ROLE_KEY")

    if not supabase_url or not supabase_key:
        raise RuntimeError("Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY")

    return create_client(supabase_url, supabase_key)


def upsert_open_records(supabase, open_records: List[Dict[str, Any]]) -> int:
    payload = []
    for rec in open_records:
        rid = rec.get("recordid")
        if rid:
            payload.append({"id": rid, "raw": rec})

    if not payload:
        print("⚠️ No open records found from Opendatasoft.")
        return 0

    # upsert => met à jour uniquement ce qui change + insère les nouveaux
    supabase.table("boamp_notices").upsert(payload).execute()
    print(f"✅ Imported/Upserted {len(payload)} OPEN records into boamp_notices")
    return len(payload)


def supabase_list_all_ids_and_raw(supabase) -> List[Dict[str, Any]]:
    """
    Récupère toute la table (id + raw) par pages.
    """
    out: List[Dict[str, Any]] = []
    offset = 0

    while True:
        resp = (
            supabase.table("boamp_notices")
            .select("id,raw")
            .range(offset, offset + SUPA_PAGE_SIZE - 1)
            .execute()
        )

        data = resp.data or []
        if not data:
            break

        out.extend(data)
        offset += SUPA_PAGE_SIZE

    return out


def delete_expired(supabase) -> int:
    """
    Supprime dans Supabase les notices expirées (datelimitereponse < aujourd'hui).
    On se base sur le champ dans raw.fields.datelimitereponse.
    """
    today = datetime.now(timezone.utc).date()
    rows = supabase_list_all_ids_and_raw(supabase)

    expired_ids: List[str] = []
    for row in rows:
        dlr_date = parse_datelimitereponse(row)
        if dlr_date is None:
            continue
        if dlr_date < today:
            expired_ids.append(row["id"])

    if not expired_ids:
        print("✅ No expired tenders to delete.")
        return 0

    deleted = 0
    for i in range(0, len(expired_ids), DELETE_CHUNK):
        chunk = expired_ids[i : i + DELETE_CHUNK]
        supabase.table("boamp_notices").delete().in_("id", chunk).execute()
        deleted += len(chunk)

    print(f"🧹 Deleted {deleted} expired records from boamp_notices")
    return deleted


def main():
    supabase = supabase_client()

    # 1) Fetch open tenders from BOAMP
    open_records = fetch_boamp_open(rows=ODS_ROWS)
    print(f"🔎 Open tenders fetched: {len(open_records)}")

    # 2) Upsert only open tenders (new + updated)
    upsert_open_records(supabase, open_records)

    # 3) Delete expired tenders from Supabase
    delete_expired(supabase)


if __name__ == "__main__":
    main()