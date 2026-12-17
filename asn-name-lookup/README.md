# Reverse ASN lookup by name (ARIN + RIPE)

Find AS numbers from a name or substring, using free public registry APIs.
No API key or login is needed. Python 3.9+, one dependency (`requests`).

Typical flow: **search by name → collect AS numbers → call your existing ASN-details API for each one.**

## Quick start

```bash
cd asn-name-lookup
pip install -r requirements.txt
python asn_lookup.py akamai
python asn_lookup.py "deutsche telekom" --json
```

```python
from asn_lookup import find_asns, arin_asns_by_name, ripestat_search

for row in find_asns("akamai"):
    print(row["asn"], row["name"], row["sources"])
```

## Which API to use

| Registry | Endpoint | Match type | Returns |
| --- | --- | --- | --- |
| ARIN Whois-RWS | `https://whois.arin.net/rest/asns;name=<NAME>*` | ASN name, exact or trailing `*` prefix; case-insensitive | ASN handle, name, link |
| ARIN Whois-RWS | `https://whois.arin.net/rest/orgs;name=<NAME>*` then `/rest/org/<HANDLE>/asns` | Organisation name, then its ASNs | Org + ASNs |
| ARIN RDAP | `https://rdap.arin.net/registry/autnums?name=<NAME>*` | ASN name (RFC-standard JSON) | autnum objects |
| RIPEstat | `https://stat.ripe.net/data/searchcomplete/data.json?resource=<TERM>` | Free-text substring over ASN names/descriptions | Suggestions; category `ASNs` |
| RIPE Database REST | `https://rest.db.ripe.net/search.json?query-string=AS<N>&type-filter=aut-num` | Lookup by AS number | Full aut-num object (enrichment) |

ASN names are often short codes (e.g. `LVLT-8043`), not legal names. For a company name, search
both the ASN name and the organisation name. RIPEstat is the best single fuzzy search.

## Authentication and usage rules

None of these read-only lookups needs a key, token or login.

| Service | Auth | Send | Rules |
| --- | --- | --- | --- |
| ARIN Whois-RWS | None | `Accept: application/json` (or `.json` suffix) | [ARIN Whois Terms of Use](https://www.arin.net/resources/registry/whois/tou/); data refreshed about every 10 minutes |
| ARIN RDAP | None | `Accept: application/rdap+json` | Same terms; HTTPS |
| RIPEstat Data API | None | `sourceapp=<your-app-id>` query param on every call | Required for regular use; contact RIPE NCC for heavy commercial use |
| RIPE Database REST | None for queries | `Accept: application/json` | Excessive personal-data queries can be blocked; ASN lookups are fine |

Keys only matter for **writing** to registries (ARIN Reg-RWS API key; RIPE DB maintainer
password / API key). Not needed here.

Corporate proxy: set `HTTPS_PROXY`, and set `REQUESTS_CA_BUNDLE` to your CA file if TLS is intercepted.

## ARIN details

- `;name=` is a **matrix parameter** in the path, not `?name=`. Keep `;` and `*` unencoded.
- `*` is a trailing wildcard only, once per query.
- Lists are capped; `limitExceeded: true` in the response means results were cut. Narrow the prefix.
- JSON uses the BadgerFish convention: text under `"$"`, attributes under `"@name"`; one result comes
  back as an object, several as a list (the code normalises this).
- The ASN handle is `AS` + the first number of the registered range. `GET /rest/asn/AS<N>.json`
  gives `startAsNumber` / `endAsNumber`.

```bash
curl -s -H 'Accept: application/json' 'https://whois.arin.net/rest/asns;name=AKAMAI*'
curl -s -H 'Accept: application/json' 'https://whois.arin.net/rest/orgs;name=Akamai*'
curl -s -H 'Accept: application/json' 'https://whois.arin.net/rest/org/AKAMAI/asns'
```

## RIPEstat details

Parameters: `resource` (required, search term), `limit` (suggestions per category, default 6), `sourceapp`.

```bash
curl -s 'https://stat.ripe.net/data/searchcomplete/data.json?resource=akamai&limit=50&sourceapp=my-app'
```

Response shape:

```json
{"data": {"categories": [
  {"category": "ASNs", "suggestions": [
    {"label": "AS12222", "value": "AS12222", "description": "AKAMAI - Akamai Technologies, Inc."}
  ]},
  {"category": "Domains", "suggestions": []}
]}}
```

Results are not limited to the RIPE region; RIPEstat draws on all RIRs.

## RIPE Database details

Use it to enrich an AS number with its `as-name`, `org`, `descr` and contacts:

```bash
curl -s -H 'Accept: application/json' \
  'https://rest.db.ripe.net/search.json?query-string=AS3333&type-filter=aut-num&flags=no-referenced'
```

To list ASNs held by a RIPE organisation handle (inverse lookup):

```bash
curl -s -H 'Accept: application/json' \
  'https://rest.db.ripe.net/search.json?inverse-attribute=org&type-filter=aut-num&query-string=ORG-RIEN1-RIPE'
```

## Tips

- Cache results (org/ASN names change rarely); ARIN recommends caching `/rest/org` and `/rest/asn`.
- Retry only on 429/5xx with backoff; treat 404 as "no match".
- De-duplicate by AS number across sources (`find_asns` does this).

## Sources

- [ARIN Whois-RWS API documentation](https://www.arin.net/resources/registry/whois/rws/api/)
- [ARIN Whois/RDAP](https://www.arin.net/resources/registry/whois/rdap/)
- [ARIN RDAP search features (2025)](https://www.arin.net/blog/2025/06/24/updated-rdap-api/)
- [RIPEstat searchcomplete](https://stat.ripe.net/docs/data-api/api-endpoints/searchcomplete/)
- [RIPEstat Data API rules](https://stat.ripe.net/docs/data-api/ripestat-data-api/)
- [RIPE Database RESTful API queries](https://docs.db.ripe.net/How-to-Query-the-RIPE-Database/RESTful-API-Queries/)

> The live endpoints could not be called from the machine that wrote this, so test once from your
> network before relying on the parsing.
