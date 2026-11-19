"""
f5_irule_manager.py - LTM + GTM iRule lifecycle over iControl REST.

Covers:
  * iRule CRUD for both modules  (/mgmt/tm/ltm/rule, /mgmt/tm/gtm/rule)
  * Attach / detach / reorder on LTM virtual servers (/mgmt/tm/ltm/virtual)
  * Attach / detach / reorder on GTM wide IPs  (/mgmt/tm/gtm/wideip/<type>)
  * Reference lookup + safe delete (detach first, then delete)
  * Atomic changes via iControl REST transactions
  * save sys config + LTM config-sync

Requires: requests  (pip install requests)

Tested against the TMOS v13+ / v15 / v16 / v17 REST schema (wide IP types
a|aaaa|cname|mx|naptr|srv were introduced in v12).
"""
from __future__ import annotations

import argparse
import contextlib
import getpass
import json
import logging
import re
import sys
from typing import Iterator, Literal, Optional
from urllib.parse import quote

import requests

log = logging.getLogger("f5_irule_manager")

Module = Literal["ltm", "gtm"]
WIDEIP_TYPES = ("a", "aaaa", "cname", "mx", "naptr", "srv")


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
class F5Error(Exception):
    def __init__(self, status: int, message: str, path: str):
        super().__init__(f"[{status}] {path}: {message}")
        self.status = status
        self.message = message
        self.path = path


def full_path(name: str, partition: str = "Common") -> str:
    """'foo' -> '/Common/foo'; '/Prod/foo' stays as is."""
    return name if name.startswith("/") else f"/{partition}/{name}"


def uri_name(name: str, partition: str = "Common") -> str:
    """'/Common/app.example.com' -> '~Common~app.example.com' (URL-safe)."""
    return quote(full_path(name, partition).replace("/", "~"), safe="~")


def _qs(query: Optional[dict]) -> str:
    # Built by hand so '$select' / '$filter' keep their literal '$'.
    if not query:
        return ""
    return "?" + "&".join(f"{k}={quote(str(v), safe=',/')}" for k, v in query.items())


def _norm(body: str) -> str:
    return "\n".join(line.rstrip() for line in body.strip().splitlines())


# Managed-block markers. The Ansible playbooks use the SAME markers, so the
# Python client and Ansible can append to / update the same iRule safely.
MARK_BEGIN = "# BEGIN MANAGED BLOCK: {id}"
MARK_END = "# END MANAGED BLOCK: {id}"


def merge_block(existing: str, block_id: str, snippet: str) -> str:
    """
    Append `snippet` to an existing iRule body without touching the rest.

      * rule empty / new            -> body = block
      * block_id already present    -> replace only that block (idempotent re-run)
      * block_id not present        -> existing body + blank line + block
    """
    if not block_id or "\n" in block_id:
        raise ValueError("block_id must be a non-empty single-line string")
    b, e = MARK_BEGIN.format(id=block_id), MARK_END.format(id=block_id)
    block = f"{b}\n{snippet.strip()}\n{e}"
    if not existing.strip():
        return block
    if b in existing and e in existing:
        head, rest = existing.split(b, 1)
        _, tail = rest.split(e, 1)
        return head + block + tail
    return existing.rstrip() + "\n\n" + block


_WHEN_RE = re.compile(r"^\s*when\s+([A-Z_0-9]+)(?:\s+priority\s+(\d+))?", re.M)


def _event_clashes(existing: str, snippet: str) -> set[str]:
    """Events present in both bodies with the same (or default 500) priority."""
    have = {(m[0], m[1] or "500") for m in _WHEN_RE.findall(existing)}
    new = {(m[0], m[1] or "500") for m in _WHEN_RE.findall(snippet)}
    return {ev for ev, _ in have & new}


def remove_block(existing: str, block_id: str) -> str:
    """Strip one managed block (used to 'un-append')."""
    b, e = MARK_BEGIN.format(id=block_id), MARK_END.format(id=block_id)
    if b not in existing or e not in existing:
        return existing
    head, rest = existing.split(b, 1)
    _, tail = rest.split(e, 1)
    return (head.rstrip() + "\n\n" + tail.lstrip()).strip() + "\n"


# --------------------------------------------------------------------------- #
# Session
# --------------------------------------------------------------------------- #
class BigIP:
    """Token-authenticated iControl REST session."""

    def __init__(self, host: str, username: str, password: str,
                 verify: bool | str = True, login_provider: str = "tmos",
                 timeout: int = 30, token_timeout: int = 3600):
        self.base = f"https://{host}"
        self.timeout = timeout
        self.s = requests.Session()
        self.s.verify = verify
        self.s.headers.update({"Content-Type": "application/json"})
        self._token: Optional[str] = None
        self._login(username, password, login_provider, token_timeout)

    # -- auth --------------------------------------------------------------
    def _login(self, user, pwd, provider, token_timeout):
        r = self.s.post(f"{self.base}/mgmt/shared/authn/login",
                        json={"username": user, "password": pwd,
                              "loginProviderName": provider},
                        timeout=self.timeout)
        self._check(r, "/mgmt/shared/authn/login")
        self._token = r.json()["token"]["token"]
        self.s.headers["X-F5-Auth-Token"] = self._token
        # default token life is 1200s; extend for long runs
        self.patch(f"/mgmt/shared/authz/tokens/{self._token}",
                   json={"timeout": token_timeout})

    def logout(self):
        if self._token:
            with contextlib.suppress(Exception):
                self.s.delete(f"{self.base}/mgmt/shared/authz/tokens/{self._token}",
                              timeout=self.timeout)
            self._token = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.logout()

    # -- HTTP --------------------------------------------------------------
    @staticmethod
    def _check(r: requests.Response, path: str):
        if r.status_code >= 400:
            try:
                msg = r.json().get("message", r.text)
            except ValueError:
                msg = r.text
            raise F5Error(r.status_code, msg, path)

    def request(self, method: str, path: str, query: Optional[dict] = None, **kw) -> dict:
        url = self.base + path + _qs(query)
        r = self.s.request(method, url, timeout=self.timeout, **kw)
        self._check(r, path)
        return r.json() if r.content else {}

    def get(self, path, query=None, **kw):
        return self.request("GET", path, query, **kw)

    def post(self, path, **kw):
        return self.request("POST", path, **kw)

    def patch(self, path, **kw):
        return self.request("PATCH", path, **kw)

    def put(self, path, **kw):
        return self.request("PUT", path, **kw)

    def delete(self, path, **kw):
        return self.request("DELETE", path, **kw)

    # -- transactions --------------------------------------------------------
    @contextlib.contextmanager
    def transaction(self) -> Iterator[int]:
        """
        Every write inside the block is queued and committed atomically.
        Do all GETs BEFORE entering the block - reads inside a transaction
        do not see queued changes.
        """
        tid = self.post("/mgmt/tm/transaction", json={})["transId"]
        self.s.headers["X-F5-REST-Coordination-Id"] = str(tid)
        try:
            yield tid
        except Exception:
            self.s.headers.pop("X-F5-REST-Coordination-Id", None)
            with contextlib.suppress(Exception):
                self.delete(f"/mgmt/tm/transaction/{tid}")
            raise
        self.s.headers.pop("X-F5-REST-Coordination-Id", None)
        res = self.patch(f"/mgmt/tm/transaction/{tid}", json={"state": "VALIDATING"})
        if res.get("state") not in ("COMPLETED", None):
            raise F5Error(500, f"transaction {tid} ended in {res.get('state')}: "
                               f"{res.get('failureReason', '')}", "/mgmt/tm/transaction")

    # -- persistence ---------------------------------------------------------
    def save_config(self):
        return self.post("/mgmt/tm/sys/config", json={"command": "save"})

    def config_sync(self, device_group: str):
        """LTM device-group sync. GTM sync groups sync automatically
        when 'gtm global-settings general synchronization' is enabled."""
        return self.post("/mgmt/tm/cm", json={
            "command": "run",
            "utilCmdArgs": f"config-sync to-group {device_group}"})


# --------------------------------------------------------------------------- #
# iRule manager
# --------------------------------------------------------------------------- #
class IRuleManager:
    def __init__(self, bigip: BigIP):
        self.b = bigip

    # ---------------- CRUD -------------------------------------------------
    @staticmethod
    def _coll(module: Module) -> str:
        if module not in ("ltm", "gtm"):
            raise ValueError("module must be 'ltm' or 'gtm'")
        return f"/mgmt/tm/{module}/rule"

    def list(self, module: Module, partition: Optional[str] = None,
             include_body: bool = False) -> list[dict]:
        q = {}
        if not include_body:
            q["$select"] = "name,partition,fullPath"
        if partition:
            q["$filter"] = f"partition eq {partition}"
        return self.b.get(self._coll(module), q).get("items", [])

    def get(self, module: Module, name: str, partition: str = "Common") -> Optional[dict]:
        try:
            return self.b.get(f"{self._coll(module)}/{uri_name(name, partition)}")
        except F5Error as e:
            if e.status == 404:
                return None
            raise

    def create(self, module: Module, name: str, body: str,
               partition: str = "Common") -> dict:
        # The BIG-IP compiles the Tcl on POST; syntax errors come back as HTTP 400.
        return self.b.post(self._coll(module), json={
            "name": name, "partition": partition, "apiAnonymous": body})

    def update(self, module: Module, name: str, body: str,
               partition: str = "Common") -> dict:
        return self.b.patch(f"{self._coll(module)}/{uri_name(name, partition)}",
                            json={"apiAnonymous": body})

    def render_body(self, current: Optional[dict], body: str,
                    mode: str = "replace", block_id: Optional[str] = None) -> str:
        """Desired iRule body for a given mode."""
        if mode == "replace":
            return body
        if mode == "append":
            if not block_id:
                raise ValueError("mode='append' needs block_id")
            existing = (current or {}).get("apiAnonymous", "")
            merged = merge_block(existing, block_id, body)
            clash = _event_clashes(remove_block(existing, block_id), body)
            if clash:
                log.warning("append: event(s) %s already exist in the iRule with the same "
                            "priority - add 'when EVENT priority N' to the snippet so the "
                            "execution order is explicit", sorted(clash))
            return merged
        raise ValueError("mode must be 'replace' or 'append'")

    def upsert(self, module: Module, name: str, body: str,
               partition: str = "Common", mode: str = "replace",
               block_id: Optional[str] = None) -> str:
        """
        Idempotent create-or-update. Returns 'created' | 'updated' | 'unchanged'.

        mode='replace' : body becomes the whole iRule (default).
        mode='append'  : if the iRule exists, body is appended as a managed block
                         (identified by block_id) and existing code is kept;
                         re-running replaces only that block. If the iRule does
                         not exist it is created with just the block.
        BIG-IP compiles the merged result; invalid Tcl (e.g. a conflicting
        duplicate event) is rejected with HTTP 400 and nothing changes.
        """
        cur = self.get(module, name, partition)
        desired = self.render_body(cur, body, mode, block_id)
        if cur is None:
            self.create(module, name, desired, partition)
            return "created"
        if _norm(cur.get("apiAnonymous", "")) == _norm(desired):
            return "unchanged"
        self.update(module, name, desired, partition)
        return "updated"

    def append(self, module: Module, name: str, snippet: str, block_id: str,
               partition: str = "Common") -> str:
        """Shortcut for upsert(mode='append')."""
        return self.upsert(module, name, snippet, partition, "append", block_id)

    def remove_appended(self, module: Module, name: str, block_id: str,
                        partition: str = "Common") -> str:
        """Remove a previously appended block; the rest of the iRule stays."""
        cur = self.get(module, name, partition)
        if cur is None:
            return "absent"
        existing = cur.get("apiAnonymous", "")
        new = remove_block(existing, block_id)
        if _norm(new) == _norm(existing):
            return "unchanged"
        self.update(module, name, new, partition)
        return "updated"

    def delete(self, module: Module, name: str, partition: str = "Common",
               force_detach: bool = False) -> bool:
        """
        Safe delete. If the rule is attached anywhere, either refuse
        (default) or detach everywhere first (force_detach=True),
        all inside one transaction.
        """
        if self.get(module, name, partition) is None:
            return False
        refs = self.find_references(module, name, partition)
        if refs and not force_detach:
            raise F5Error(409, f"iRule still attached to: {refs}", self._coll(module))

        fp = full_path(name, partition)
        # Pre-compute new rule lists outside the transaction
        plans = []
        for r in refs:
            new_rules = [x for x in r["rules"] if x != fp]
            plans.append((r["selfPath"], new_rules))

        with self.b.transaction():
            for path, rules in plans:
                self.b.patch(path, json={"rules": rules})
            self.b.delete(f"{self._coll(module)}/{uri_name(name, partition)}")
        return True

    # ---------------- references -----------------------------------------
    def find_references(self, module: Module, name: str,
                        partition: str = "Common") -> list[dict]:
        """Objects whose 'rules' list contains this iRule."""
        fp = full_path(name, partition)
        out = []
        if module == "ltm":
            items = self.b.get("/mgmt/tm/ltm/virtual",
                               {"$select": "fullPath,rules"}).get("items", [])
            for i in items:
                if fp in i.get("rules", []):
                    out.append({"type": "ltm-virtual", "fullPath": i["fullPath"],
                                "rules": i["rules"],
                                "selfPath": f"/mgmt/tm/ltm/virtual/{uri_name(i['fullPath'])}"})
        else:
            for t in WIDEIP_TYPES:
                items = self.b.get(f"/mgmt/tm/gtm/wideip/{t}",
                                   {"$select": "fullPath,rules"}).get("items", [])
                for i in items:
                    if fp in i.get("rules", []):
                        out.append({"type": f"gtm-wideip-{t}", "fullPath": i["fullPath"],
                                    "rules": i["rules"],
                                    "selfPath": f"/mgmt/tm/gtm/wideip/{t}/{uri_name(i['fullPath'])}"})
        return out

    # ---------------- LTM virtual mapping ---------------------------------
    @staticmethod
    def _vs_path(vs: str, partition: str) -> str:
        return f"/mgmt/tm/ltm/virtual/{uri_name(vs, partition)}"

    def virtual_rules(self, vs: str, partition: str = "Common") -> list[str]:
        return self.b.get(self._vs_path(vs, partition), {"$select": "rules"}).get("rules", [])

    def set_virtual_rules(self, vs: str, rules: list[str], partition: str = "Common"):
        """Replaces the WHOLE list. Order = execution priority (unless 'priority' set in Tcl)."""
        return self.b.patch(self._vs_path(vs, partition), json={"rules": rules})

    def attach_to_virtual(self, vs: str, rule: str, vs_partition: str = "Common",
                          rule_partition: str = "Common",
                          position: Optional[int] = None) -> bool:
        cur = self.virtual_rules(vs, vs_partition)
        fp = full_path(rule, rule_partition)
        if fp in cur:
            return False
        cur.insert(len(cur) if position is None else position, fp)
        self.set_virtual_rules(vs, cur, vs_partition)
        return True

    def detach_from_virtual(self, vs: str, rule: str, vs_partition: str = "Common",
                            rule_partition: str = "Common") -> bool:
        cur = self.virtual_rules(vs, vs_partition)
        fp = full_path(rule, rule_partition)
        if fp not in cur:
            return False
        self.set_virtual_rules(vs, [r for r in cur if r != fp], vs_partition)
        return True

    # ---------------- GTM wide IP mapping ---------------------------------
    @staticmethod
    def _wip_path(wip: str, wtype: str, partition: str) -> str:
        if wtype not in WIDEIP_TYPES:
            raise ValueError(f"wide IP type must be one of {WIDEIP_TYPES}")
        return f"/mgmt/tm/gtm/wideip/{wtype}/{uri_name(wip, partition)}"

    def wideip_rules(self, wip: str, wtype: str = "a", partition: str = "Common") -> list[str]:
        return self.b.get(self._wip_path(wip, wtype, partition),
                          {"$select": "rules"}).get("rules", [])

    def set_wideip_rules(self, wip: str, rules: list[str], wtype: str = "a",
                         partition: str = "Common"):
        return self.b.patch(self._wip_path(wip, wtype, partition), json={"rules": rules})

    def attach_to_wideip(self, wip: str, rule: str, wtype: str = "a",
                         wip_partition: str = "Common", rule_partition: str = "Common",
                         position: Optional[int] = None) -> bool:
        cur = self.wideip_rules(wip, wtype, wip_partition)
        fp = full_path(rule, rule_partition)
        if fp in cur:
            return False
        cur.insert(len(cur) if position is None else position, fp)
        self.set_wideip_rules(wip, cur, wtype, wip_partition)
        return True

    def detach_from_wideip(self, wip: str, rule: str, wtype: str = "a",
                           wip_partition: str = "Common",
                           rule_partition: str = "Common") -> bool:
        cur = self.wideip_rules(wip, wtype, wip_partition)
        fp = full_path(rule, rule_partition)
        if fp not in cur:
            return False
        self.set_wideip_rules(wip, [r for r in cur if r != fp], wtype, wip_partition)
        return True

    # ---------------- one-shot deploy ---------------------------------------
    def deploy_and_attach(self, module: Module, name: str, body: str,
                          targets: list[str], partition: str = "Common",
                          target_partition: str = "Common", wtype: str = "a",
                          mode: str = "replace", block_id: Optional[str] = None) -> dict:
        """
        Create/update (replace or append) the iRule and attach it to N virtuals
        (ltm) or wide IPs (gtm) atomically. Attach always APPENDS to the target's
        existing iRule list. Reads happen first, writes in one transaction.
        """
        existing = self.get(module, name, partition)
        body = self.render_body(existing, body, mode, block_id)
        fp = full_path(name, partition)
        plans = []
        for t in targets:
            if module == "ltm":
                path, cur = self._vs_path(t, target_partition), self.virtual_rules(t, target_partition)
            else:
                path, cur = (self._wip_path(t, wtype, target_partition),
                             self.wideip_rules(t, wtype, target_partition))
            if fp not in cur:
                plans.append((path, cur + [fp]))

        body_changed = existing is None or _norm(existing.get("apiAnonymous", "")) != _norm(body)
        if not body_changed and not plans:
            return {"irule": "unchanged", "attached": []}

        with self.b.transaction():
            if existing is None:
                self.create(module, name, body, partition)
            elif body_changed:
                self.update(module, name, body, partition)
            for path, rules in plans:
                self.b.patch(path, json={"rules": rules})
        return {"irule": "created" if existing is None else ("updated" if body_changed else "unchanged"),
                "attached": [p for p, _ in plans]}


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def _cli():
    p = argparse.ArgumentParser(description="F5 LTM/GTM iRule manager")
    p.add_argument("--host", required=True)
    p.add_argument("--user", required=True)
    p.add_argument("--password", help="omit to be prompted")
    p.add_argument("--ca-bundle", help="path to CA bundle (default: system trust)")
    p.add_argument("--module", choices=["ltm", "gtm"], required=True)
    p.add_argument("--partition", default="Common")
    p.add_argument("--save", action="store_true", help="save sys config after change")
    p.add_argument("--sync-group", help="LTM device group to config-sync after change")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("list")
    g = sub.add_parser("get"); g.add_argument("name")
    a = sub.add_parser("apply"); a.add_argument("name"); a.add_argument("file")
    a.add_argument("--mode", choices=["replace", "append"], default="replace",
                   help="append = keep existing iRule code, add this file as a managed block")
    a.add_argument("--block-id", help="managed block id (required for --mode append)")
    ra = sub.add_parser("remove-block", help="remove a previously appended block")
    ra.add_argument("name"); ra.add_argument("block_id")
    d = sub.add_parser("delete"); d.add_argument("name")
    d.add_argument("--force-detach", action="store_true")
    r = sub.add_parser("refs"); r.add_argument("name")
    for c in ("attach", "detach"):
        x = sub.add_parser(c)
        x.add_argument("name")
        x.add_argument("target", help="virtual server (ltm) or wide IP (gtm)")
        x.add_argument("--target-partition", default="Common")
        x.add_argument("--wideip-type", default="a", choices=WIDEIP_TYPES)
        if c == "attach":
            x.add_argument("--position", type=int)

    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    pwd = args.password or getpass.getpass("BIG-IP password: ")

    with BigIP(args.host, args.user, pwd, verify=args.ca_bundle or True) as b:
        m = IRuleManager(b)
        changed, out = False, None
        if args.cmd == "list":
            out = m.list(args.module, args.partition)
        elif args.cmd == "get":
            out = m.get(args.module, args.name, args.partition)
        elif args.cmd == "refs":
            out = m.find_references(args.module, args.name, args.partition)
        elif args.cmd == "apply":
            with open(args.file, encoding="utf-8") as fh:
                res = m.upsert(args.module, args.name, fh.read(), args.partition,
                               args.mode, args.block_id)
            out, changed = {"result": res}, res != "unchanged"
        elif args.cmd == "remove-block":
            res = m.remove_appended(args.module, args.name, args.block_id, args.partition)
            out, changed = {"result": res}, res == "updated"
        elif args.cmd == "delete":
            changed = m.delete(args.module, args.name, args.partition, args.force_detach)
            out = {"deleted": changed}
        elif args.cmd in ("attach", "detach"):
            if args.module == "ltm":
                fn = m.attach_to_virtual if args.cmd == "attach" else m.detach_from_virtual
                kw = {"vs_partition": args.target_partition, "rule_partition": args.partition}
            else:
                fn = m.attach_to_wideip if args.cmd == "attach" else m.detach_from_wideip
                kw = {"wtype": args.wideip_type, "wip_partition": args.target_partition,
                      "rule_partition": args.partition}
            if args.cmd == "attach":
                kw["position"] = args.position
            changed = fn(args.target, args.name, **kw)
            out = {args.cmd + "ed": changed}

        if changed and args.save:
            b.save_config()
        if changed and args.sync_group and args.module == "ltm":
            b.config_sync(args.sync_group)
        print(json.dumps(out, indent=2))


if __name__ == "__main__":
    try:
        _cli()
    except F5Error as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)
