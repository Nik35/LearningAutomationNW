"""Reverse ASN lookup: find AS numbers from a name or substring.

Public, key-less registry APIs:
  * ARIN Whois-RWS   https://whois.arin.net/rest
  * RIPEstat Data API https://stat.ripe.net/data
  * RIPE Database REST https://rest.db.ripe.net

Requires Python 3.9+ and `requests`.

Usage:
    python asn_lookup.py akamai
    python asn_lookup.py "Deutsche Telekom" --json
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from typing import Any, Iterable

import requests

ARIN_RWS = "https://whois.arin.net/rest"
RIPESTAT = "https://stat.ripe.net/data"
RIPE_DB = "https://rest.db.ripe.net"

# RIPEstat asks regular users to identify themselves with `sourceapp`.
SOURCEAPP = "asn-name-lookup"
USER_AGENT = "asn-name-lookup/1.0 (+https://github.com/Nik35/LearningAutomationNW)"
TIMEOUT = 15

_session = requests.Session()
_session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})


def _get(url: str, params: dict | None = None, retries: int = 2) -> requests.Response:
    """GET with a small retry on 429/5xx. 404 is returned, not raised."""
    for attempt in range(retries + 1):
        r = _session.get(url, params=params, timeout=TIMEOUT)
        if r.status_code in (429, 500, 502, 503, 504) and attempt < retries:
            time.sleep(int(r.headers.get("Retry-After", 2 ** attempt)))
            continue
        if r.status_code != 404:
            r.raise_for_status()
        return r
    return r  # pragma: no cover


def _as_list(x: Any) -> list:
    """Whois-RWS (BadgerFish JSON) returns one result as an object, many as a list."""
    if x is None:
        return []
    return x if isinstance(x, list) else [x]


def _asn_number(text: str) -> int | None:
    m = re.search(r"AS(\d+)", text, re.IGNORECASE)
    return int(m.group(1)) if m else None


# --------------------------------------------------------------------------- ARIN
def arin_asns_by_name(prefix: str) -> list[dict]:
    """ARIN ASNs whose ASN *name* starts with `prefix` (case-insensitive)."""
    # Matrix parameter (;name=) plus trailing wildcard. Keep ; and * unencoded.
    r = _get(f"{ARIN_RWS}/asns;name={prefix}*")
    if r.status_code == 404:
        return []
    out = []
    for ref in _as_list(r.json().get("asns", {}).get("asnRef")):
        out.append({
            "source": "ARIN",
            "asn": _asn_number(ref.get("@handle", "")),
            "handle": ref.get("@handle"),
            "name": ref.get("@name"),
            "url": ref.get("$"),
        })
    return out


def arin_asns_by_org_name(prefix: str) -> list[dict]:
    """ARIN orgs whose name starts with `prefix`, then every ASN each org holds."""
    r = _get(f"{ARIN_RWS}/orgs;name={prefix}*")
    if r.status_code == 404:
        return []
    out = []
    for org in _as_list(r.json().get("orgs", {}).get("orgRef")):
        handle = org.get("@handle")
        a = _get(f"{ARIN_RWS}/org/{handle}/asns")
        if a.status_code == 404:
            continue
        for ref in _as_list(a.json().get("asns", {}).get("asnRef")):
            out.append({
                "source": "ARIN",
                "asn": _asn_number(ref.get("@handle", "")),
                "handle": ref.get("@handle"),
                "name": ref.get("@name"),
                "org": org.get("@name"),
                "org_handle": handle,
                "url": ref.get("$"),
            })
    return out


def arin_asn_details(asn: int) -> dict:
    """Full ARIN record (startAsNumber, endAsNumber, orgRef, dates)."""
    r = _get(f"{ARIN_RWS}/asn/AS{asn}")
    return {} if r.status_code == 404 else r.json().get("asn", {})


# ----------------------------------------------------------------------- RIPEstat
def ripestat_search(term: str, limit: int = 50) -> list[dict]:
    """Free-text match across ASN names and descriptions (all RIRs, via RIPEstat)."""
    r = _get(f"{RIPESTAT}/searchcomplete/data.json",
             params={"resource": term, "limit": limit, "sourceapp": SOURCEAPP})
    if r.status_code == 404:
        return []
    out = []
    for cat in r.json().get("data", {}).get("categories", []):
        if cat.get("category") != "ASNs":
            continue
        for s in cat.get("suggestions", []):
            out.append({
                "source": "RIPEstat",
                "asn": _asn_number(s.get("value", "")),
                "handle": s.get("value"),
                "name": s.get("description"),
            })
    return out


# --------------------------------------------------------------------- RIPE DB
def ripe_db_aut_num(asn: int) -> dict:
    """RIPE Database aut-num object for one ASN, flattened to {attr: [values]}."""
    r = _get(f"{RIPE_DB}/search.json", params={
        "query-string": f"AS{asn}", "type-filter": "aut-num",
        "flags": "no-referenced", "source": "RIPE",
    })
    if r.status_code == 404:
        return {}
    for obj in r.json().get("objects", {}).get("object", []):
        attrs: dict[str, list[str]] = {}
        for a in obj.get("attributes", {}).get("attribute", []):
            attrs.setdefault(a["name"], []).append(a["value"])
        return attrs
    return {}


# ---------------------------------------------------------------------- combined
def find_asns(term: str, include_arin_orgs: bool = True) -> list[dict]:
    """Search every source and de-duplicate by ASN number."""
    results: list[dict] = []
    sources: Iterable = [ripestat_search, arin_asns_by_name]
    if include_arin_orgs:
        sources = [*sources, arin_asns_by_org_name]
    for fn in sources:
        try:
            results.extend(fn(term))
        except requests.RequestException as exc:
            print(f"warning: {fn.__name__} failed: {exc}", file=sys.stderr)

    merged: dict[int, dict] = {}
    for row in results:
        asn = row.get("asn")
        if asn is None:
            continue
        if asn in merged:
            merged[asn]["sources"].add(row["source"])
            for k, v in row.items():
                merged[asn].setdefault(k, v)
        else:
            merged[asn] = {**row, "sources": {row["source"]}}
    return [
        {**{k: v for k, v in row.items() if k != "source"},
         "sources": sorted(row["sources"])}
        for row in sorted(merged.values(), key=lambda r: r["asn"])
    ]


def main() -> None:
    p = argparse.ArgumentParser(description="Find AS numbers from a name or substring.")
    p.add_argument("term", help="name or substring, e.g. akamai")
    p.add_argument("--no-org", action="store_true", help="skip the ARIN org-name search")
    p.add_argument("--json", action="store_true", help="print JSON")
    args = p.parse_args()

    rows = find_asns(args.term, include_arin_orgs=not args.no_org)
    if args.json:
        print(json.dumps(rows, indent=2))
        return
    for r in rows:
        label = r.get("name") or ""
        if r.get("org"):
            label = f"{label} ({r['org']})"
        print(f"AS{r['asn']:<10} {','.join(r['sources']):<15} {label}")
    print(f"\n{len(rows)} ASN(s)")


if __name__ == "__main__":
    main()
