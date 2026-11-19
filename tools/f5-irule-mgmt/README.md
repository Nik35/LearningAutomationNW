# F5 LTM + GTM iRule Management (iControl REST + Ansible)

```
f5-irule-mgmt/
├── python/f5_irule_manager.py      # REST client + CLI (CRUD, attach/detach, safe delete, transactions)
├── ansible/
│   ├── requirements.yml            # f5networks.f5_modules
│   ├── inventory.ini
│   ├── group_vars/all.yml          # provider dict (password via Vault / AAP credential)
│   └── playbooks/
│       ├── tasks/irule_upsert.yml  # shared create/update, replace or append mode
│       ├── ltm_irule.yml           # LTM iRule CRUD + virtual server mapping
│       ├── gtm_irule.yml           # GTM iRule CRUD + wide IP mapping
│       └── irule_report.yml        # read-only: rules, mapping, unused rules
└── irules/{ltm,gtm}/*.tcl          # iRule source (one file per rule, name = file stem)
```

---

## 1. Authentication

| Step | Call |
|---|---|
| Get token | `POST /mgmt/shared/authn/login` `{"username","password","loginProviderName":"tmos"}` → `token.token` |
| Use token | Header `X-F5-Auth-Token: <token>` |
| Extend (default 1200 s) | `PATCH /mgmt/shared/authz/tokens/<token>` `{"timeout":3600}` |
| Logout | `DELETE /mgmt/shared/authz/tokens/<token>` |

Use `loginProviderName` = your RADIUS/TACACS/LDAP provider name for remote auth. Basic auth works for local accounts only.

---

## 2. iRule CRUD

The two modules use the same schema. Only the collection path changes.

| Operation | LTM | GTM |
|---|---|---|
| List | `GET /mgmt/tm/ltm/rule` | `GET /mgmt/tm/gtm/rule` |
| List (light) | `?$select=name,partition,fullPath` | same |
| Filter by partition | `?$filter=partition eq Prod` | same |
| Get one | `GET /mgmt/tm/ltm/rule/~Common~my_rule` | `GET /mgmt/tm/gtm/rule/~Common~my_rule` |
| Create | `POST /mgmt/tm/ltm/rule` | `POST /mgmt/tm/gtm/rule` |
| Update body | `PATCH …/rule/~Common~my_rule` `{"apiAnonymous": "..."}` | same |
| Delete | `DELETE …/rule/~Common~my_rule` | same |

Create payload:
```json
{ "name": "irule_health_respond", "partition": "Common",
  "apiAnonymous": "when HTTP_REQUEST {\n  if { [HTTP::path] eq \"/f5-health\" } { HTTP::respond 200 content OK }\n}" }
```
- `apiAnonymous` holds the Tcl body. Build the JSON with a JSON library (`json.dumps` or `requests json=`). Don't build it by string concatenation, because `\`, `"` and newlines need escaping.
- The BIG-IP compiles the rule on POST/PATCH. A syntax error comes back as **HTTP 400** with the TCL error message, so a bad rule never gets saved.
- Object names in the URL use `~Partition~name`. Percent-encode special characters, e.g. `*` in `*.example.com` becomes `%2A`.

### 2a. Create/update modes: `replace` vs `append`

| Mode | iRule doesn't exist | iRule exists |
|---|---|---|
| `replace` (default) | Created with the file content | Whole body replaced (only if it differs) |
| `append` | Created with just the managed block | **Existing code kept**; the file is appended as a managed block |

`append` wraps the new code in markers so that re-running is idempotent and the block can be updated or removed later:
```tcl
# ...existing iRule code, untouched...

# BEGIN MANAGED BLOCK: CHG123456_hdr
when HTTP_RESPONSE priority 600 {
    HTTP::header insert X-Frame-Options "DENY"
}
# END MANAGED BLOCK: CHG123456_hdr
```
- Re-running with the same `block_id`: **only that block is replaced**. Nothing is duplicated.
- A different `block_id` adds a second block.
- `remove-block` (Python) / `remove_appended()` strips one block and leaves everything else.
- The Python client and Ansible use the **same markers**, so either tool can manage the same iRule.
- The flow is always read → merge → PATCH `apiAnonymous` with the full merged body. The REST API has no server-side "append" operation.
- **Duplicate events:** if the snippet uses an event the iRule already has (e.g. a second `when HTTP_REQUEST`), give it an explicit `priority` (1–1000; default 500; lower runs first). F5 community guidance is to always set priorities when an event repeats. The Python client logs a warning on a same-priority clash. Either way, BIG-IP compiles the merged body and rejects invalid Tcl with HTTP 400, so a bad merge never gets saved.
- **Use a change or ticket ID as the `block_id`** (e.g. `CHG123456_hdr`). That makes every block traceable to a change.

Python:
```python
m.upsert("ltm", "irule_app_common", snippet, mode="append", block_id="CHG123456_hdr")
m.append("gtm", "gtm_steer", snippet, block_id="CHG123457_dr")           # shortcut
m.remove_appended("ltm", "irule_app_common", "CHG123456_hdr")
m.deploy_and_attach("ltm", "irule_app_common", snippet, ["vs_app_https"],
                    mode="append", block_id="CHG123456_hdr")             # append + attach, atomic
```
CLI:
```bash
python3 $P --host ltm01 --user admin --module ltm apply irule_app_common hdr.tcl --mode append --block-id CHG123456_hdr --save
python3 $P --host ltm01 --user admin --module ltm remove-block irule_app_common CHG123456_hdr --save
```
Ansible (both playbooks, via `tasks/irule_upsert.yml`):
```bash
ansible-playbook playbooks/ltm_irule.yml -e irule_name=irule_app_common \
  -e irule_src=/path/hdr.tcl -e irule_mode=append -e irule_block_id=CHG123456_hdr \
  -e '{"vs_names":["vs_app_https"]}'
```

---

## 3. Mapping

### LTM: iRule → virtual server
| Operation | Call |
|---|---|
| Read | `GET /mgmt/tm/ltm/virtual/~Common~vs_app?$select=rules` |
| Set | `PATCH /mgmt/tm/ltm/virtual/~Common~vs_app` `{"rules":["/Common/r1","/Common/r2"]}` |
| Clear all | `PATCH … {"rules":[]}` |

### GTM: iRule → wide IP
| Operation | Call |
|---|---|
| Read | `GET /mgmt/tm/gtm/wideip/a/~Common~app.example.com?$select=rules` |
| Set | `PATCH /mgmt/tm/gtm/wideip/a/~Common~app.example.com` `{"rules":["/Common/gtm_rule"]}` |
| Types | `a`, `aaaa`, `cname`, `mx`, `naptr`, `srv` (separate collections, v12+) |

**Key rules**
0. **Attach always appends.** An iRule you attach is added to the iRules already on the virtual server or wide IP, at the end by default or at `position` / `irule_position`. Existing iRules are never removed.
1. `rules` is **replace-whole-list**. To attach one rule: GET the current list, insert the rule, then PATCH the full list. A PATCH with only your rule silently removes the others. Both the Python client and the playbooks do the read-modify-write for you.
2. **Order = execution order** for the same event, unless the Tcl sets `priority`.
3. GTM iRules (`/gtm/rule`) attach **only to wide IPs**. They handle `DNS_REQUEST`, `LB_SELECTED`, `LB_FAILED`.
4. LTM iRules that use `DNS_REQUEST`/`DNS_RESPONSE` live in `/ltm/rule` and attach to the **DNS listener virtual server**, not the wide IP.

---

## 4. Safe delete

You can't delete an iRule that is still attached. TMOS returns 400 with a message like *"…is referenced by one or more virtual servers"*. Use this order:
1. Find references:
   - LTM: `GET /mgmt/tm/ltm/virtual?$select=fullPath,rules`
   - GTM: `GET /mgmt/tm/gtm/wideip/<type>?$select=fullPath,rules` for all 6 types
2. PATCH each referencing object without the rule.
3. DELETE the rule.

Do steps 2–3 in one transaction so the change is atomic. `IRuleManager.delete(..., force_detach=True)` does exactly this. Note that these REST lookups won't find calls from one iRule into another (`call /Common/lib::proc`). Search your rule source with grep for those.

---

## 5. Transactions (atomic multi-object change)

```
POST  /mgmt/tm/transaction            {}                    -> {"transId": 1700000000}
...   every write with header  X-F5-REST-Coordination-Id: 1700000000   (queued, not applied)
PATCH /mgmt/tm/transaction/1700000000 {"state":"VALIDATING"} -> commits all or nothing
DELETE /mgmt/tm/transaction/<id>                             -> discard
```
Do all your GETs **before** you open the transaction. Reads don't see queued writes.

## 6. Persist and sync

| Action | Call |
|---|---|
| Save config | `POST /mgmt/tm/sys/config` `{"command":"save"}` |
| LTM HA sync | `POST /mgmt/tm/cm` `{"command":"run","utilCmdArgs":"config-sync to-group <dg>"}` |
| GTM | Syncs automatically across the GTM sync group when `gtm global-settings general synchronization enabled`. Make changes on one member only. |

---

## 7. Ansible module mapping (`f5networks.f5_modules`)

| Need | Module | Key params |
|---|---|---|
| Create/update/delete LTM iRule | `bigip_irule` | `module: ltm`, `name`, `partition`, `src` or `content`, `state` |
| Create/update/delete GTM iRule | `bigip_irule` | `module: gtm` (same module) |
| Attach to virtual | `bigip_virtual_server` | `name`, `partition`, `irules: [...]` (full list; `''` clears all) |
| Attach to wide IP | `bigip_gtm_wide_ip` | `name`, `type` (required), `irules: [...]` |
| Read mapping / inventory | `ansible.builtin.uri` → REST, or `bigip_device_info` (`gather_subset: irules, virtual-servers, gtm-a-wide-ips …`) |
| Save | `bigip_config` | `save: true` |
| HA sync | `bigip_configsync_action` | `device_group`, `sync_device_to_group: true` |

`bigip_irule` is idempotent: it compares content and only reports `changed` on a real diff. `irules` on both mapping modules **replaces** the list, so the playbooks read the current list first and add or remove your rule while keeping the order.

### Run
```bash
ansible-galaxy collection install -r ansible/requirements.yml
cd ansible

# LTM: create/update + attach (append)
ansible-playbook -i inventory.ini playbooks/ltm_irule.yml --ask-vault-pass \
  -e irule_name=irule_health_respond -e '{"vs_names":["vs_app_https"]}' -e sync_device_group=dg_ltm_ha

# LTM: put it first in the list
... -e irule_position=0

# LTM: detach + delete
... -e irule_state=absent -e '{"vs_names":["vs_app_https"]}'

# GTM: create/update + attach to A wide IP
ansible-playbook -i inventory.ini playbooks/gtm_irule.yml --ask-vault-pass \
  -e irule_name=gtm_internal_steer -e '{"wideips":["app.example.com"]}' -e wideip_type=a

# Report
ansible-playbook -i inventory.ini playbooks/irule_report.yml --ask-vault-pass
```
The delete path asserts that no other virtual or wide IP still uses the rule. It fails with the list of objects instead of breaking traffic.

---

## 8. Python CLI

```bash
pip install requests
P=python/f5_irule_manager.py

python3 $P --host ltm01 --user admin --module ltm list
python3 $P --host ltm01 --user admin --module ltm apply irule_health_respond irules/ltm/irule_health_respond.tcl --save
python3 $P --host ltm01 --user admin --module ltm attach irule_health_respond vs_app_https --position 0 --save --sync-group dg_ltm_ha
python3 $P --host ltm01 --user admin --module ltm refs irule_health_respond
python3 $P --host ltm01 --user admin --module ltm delete irule_health_respond --force-detach --save

python3 $P --host gtm01 --user admin --module gtm apply gtm_internal_steer irules/gtm/gtm_internal_steer.tcl
python3 $P --host gtm01 --user admin --module gtm attach gtm_internal_steer app.example.com --wideip-type a --save
```

As a library (e.g. inside a FastAPI service / Celery task):
```python
from f5_irule_manager import BigIP, IRuleManager
with BigIP("ltm01", "svc_auto", pwd, verify="/etc/pki/ca.pem") as b:
    m = IRuleManager(b)
    m.deploy_and_attach("ltm", "irule_health_respond", body, ["vs_app_https", "vs_app_http"])
    b.save_config(); b.config_sync("dg_ltm_ha")
```

---

## 9. Verification against official sources (checked 2026-11-19)

| Claim | Status | Source |
|---|---|---|
| `bigip_irule`: `module` ltm/gtm (required), `name`, `content`/`src` (one required), `partition` default Common, `state` present/absent | ✅ Official | docs.ansible.com – f5networks.f5_modules.bigip_irule (collection 1.43.0) |
| `bigip_virtual_server` `irules` applied in priority order; single empty value `""` clears all | ✅ Official | docs.ansible.com – bigip_virtual_server |
| `bigip_gtm_wide_ip` `type` required (a/aaaa/cname/mx/naptr/srv); `irules` list, `""` clears; `pool_lb_method` optional (round-robin/ratio/topology/global-availability) | ✅ Official | docs.ansible.com – bigip_gtm_wide_ip |
| `/mgmt/tm/gtm/wideip/a/~id` supports GET/PUT/PATCH/DELETE; `rules` evaluated in listed order | ✅ Official | clouddocs.f5.com – APIRef_tm_gtm_wideip_a |
| `/mgmt/tm/gtm/rule` collection + resource endpoints | ✅ Official | clouddocs.f5.com – APIRef_tm_gtm_rule |
| Transactions: `POST /mgmt/tm/transaction`, `X-F5-REST-Coordination-Id` header (exact casing), commit with `{"state":"VALIDATING"}`, **120 s lifespan** | ✅ F5 DevCentral (F5 staff articles) + F5 Bug ID 468710 | |
| `apiAnonymous` = iRule body for POST/PATCH | ⚠️ Not listed in the auto-generated APIRef page. It's documented through F5 DevCentral examples by F5 staff and is the field the BIG-IP itself returns on GET. | DevCentral |
| Delete-in-use error text, token endpoints, `$select`/`$filter`, `config-sync` via `/mgmt/tm/cm` | ⚠️ From established practice, not re-checked this pass. Validate on a lab box. | |

Known issue: F5 Bug ID 712919. Removing an iRule from a virtual server, especially one with an explicit high `priority`, can stop other iRules on that virtual from running until the config is reloaded. Check your TMOS version against the bug's fixed-in list before you run mass detaches.

## 10. Gotchas

- **Partitions:** rules in `/Prod` can be attached to `/Prod` virtuals and can also reference `/Common`. Always use full paths in `rules`.
- **In-flight connections** keep the old rule version. An update applies to new connections only.
- **Rule in use + body update** is fine. A PATCH to `apiAnonymous` doesn't need a detach.
- **`$select`/`$filter`** must keep the literal `$`. Some HTTP libraries encode it as `%24`. The client builds the query string by hand to avoid that.
- **AS3-managed tenants:** if a virtual belongs to an AS3 declaration, change the iRule through AS3 (`iRules` / `iRule` class). Direct REST edits get overwritten on the next AS3 POST.
- **Pre-check on a lab box:** a failed POST gives you a free syntax check before production.
