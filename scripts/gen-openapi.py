#!/usr/bin/env python3
"""Generate the dashboard's OpenAPI 3.1 document.

    python3 scripts/gen-openapi.py           # writes crates/indimq-dashboard/src/openapi.json
    python3 scripts/gen-openapi.py --check   # fails if it is out of date (CI)

Config-shaped bodies (listeners, cluster, rules, connectors, ACL rules) reuse
the JSON Schema that indimqd derives from its config structs
(schemas/indimq.schema.json), so the API docs and the config reference agree.
A test in indimqd checks that every route the dashboard serves is documented
here and the other way round.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "crates" / "indimq-dashboard" / "src" / "openapi.json"
VERSION = re.search(r'^version = "([^"]+)"', (ROOT / "Cargo.toml").read_text(), re.M).group(1)
cfg_schema = json.loads((ROOT / "schemas" / "indimq.schema.json").read_text())


def rewrite(o):
    if isinstance(o, dict):
        return {k: (v.replace("#/$defs/", "#/components/schemas/") if k == "$ref" else rewrite(v)) for k, v in o.items()}
    if isinstance(o, list):
        return [rewrite(x) for x in o]
    return o


S = {k: rewrite(v) for k, v in cfg_schema["$defs"].items()}
settings_schema = json.loads((ROOT / "schemas" / "indimq-settings.schema.json").read_text())
for k, v in settings_schema.get("$defs", {}).items():
    S[k] = rewrite(v)
S["MqttSettings"] = rewrite({k: v for k, v in settings_schema.items() if k not in ("$schema", "$defs", "title")})


def ref(n):
    return {"$ref": f"#/components/schemas/{n}"}


def obj(props, required=(), desc=None, extra=True):
    o = {"type": "object", "properties": props}
    if required:
        o["required"] = list(required)
    if desc:
        o["description"] = desc
    return o


I, N, STR, B = {"type": "integer"}, {"type": "number"}, {"type": "string"}, {"type": "boolean"}
NSTR = {"type": ["string", "null"]}
NINT = {"type": ["integer", "null"]}


def arr(x):
    return {"type": "array", "items": x}


S.update({
    "Error": obj({"error": STR}, ["error"], "Every error response."),
    "Ok": obj({"ok": B, "saved": {**B, "description": "Written to the runtime file (`runtime.json`)."}}),
    "Me": obj({"username": STR, "role": {"enum": ["admin", "viewer"]}}),
    "Stats": obj({**{k: I for k in ["connected", "connections_total", "sessions", "subscriptions", "msgs_in", "msgs_out", "bytes_in", "bytes_out",
                                    "dropped", "no_subscribers", "delayed", "slow_subscribers", "refused_banned"]},
                  "retained": {**I, "description": "Retained messages, not counting the broker's own `$SYS/...` status topics."},
                  "retained_sys": {**I, "description": "Retained `$SYS/...` status topics published by the broker."}}),
    "Rates": obj({**{k: {**N, "description": "per second"} for k in ["msgs_in", "msgs_out", "bytes_in", "bytes_out", "dropped", "no_subscribers"]},
                  "drops": {"type": "object", "additionalProperties": N, "description": "Per drop reason, per second."}}),
    "ListenerLive": obj({"name": STR, "scheme": STR, "address": STR, "connections": I, "max_connections": NINT, "proxy_protocol": B}),
    "Peer": obj({"address": STR, "node": NSTR, "connected": B, "routes": I, "forwarded": I, "dropped": I, "queued": I}),
    "ClusterLive": obj({"node": NSTR, "peers": arr(ref("Peer"))}),
    "Overview": obj({"version": STR, "node": NSTR, "uptime_secs": I, "persistence": B, "tls": obj({"key_exchange": {"enum": ["classic", "hybrid", "pq_only"], "description": "TLS key exchange of this broker: hybrid and pq_only use the post-quantum X25519MLKEM768."}, "pq_available": {**B, "description": "Built with post-quantum support (the pq feature)."}}), "stats": ref("Stats"), "rates": ref("Rates"), "bans": I,
                     "listeners": arr(ref("ListenerLive")), "cluster": ref("ClusterLive"),
                     "features": obj({"acl": B, "sparkplug": B, "rules": B})}),
    "MetricsPoint": obj({"t": {**I, "description": "Start of the bucket, unix ms."}, "connected": I, "connected_max": I, "sessions": I, "subscriptions": I, "retained": I,
                         **{k: {**N, "description": "Average per second over the bucket."} for k in ["msgs_in", "msgs_out", "bytes_in", "bytes_out", "dropped", "no_subscribers"]},
                         "dropped_total": I, "msgs_in_total": I, "msgs_out_total": I,
                         "drops": {"type": "object", "additionalProperties": N, "description": "Per reason, per second."},
                         "drops_total": {"type": "object", "additionalProperties": I, "description": "Per reason, count in the bucket."}}),
    "Metrics": obj({"range": STR, "range_ms": I, "from": I, "to": I, "tier": {"enum": ["raw", "1m", "5m"]}, "step_secs": I, "interval_secs": I, "days_kept": I,
                    "stored": {**B, "description": "History is kept on disk (`metrics_path`)."}, "points": arr(ref("MetricsPoint"))}),
    "DropReason": obj({"reason": {"enum": ["no_subscribers", "queue_full", "offline", "expired", "too_large", "not_authorized", "plugin", "cluster_buffer", "retained_full"]},
                       "label": STR, "about": STR, "fix": STR, "total": I, "rate": N,
                       "counts_as_dropped": {**B, "description": "False only for `no_subscribers`, which is not an error."}}),
    "Drops": obj({"dropped": I, "msgs_in": I, "reasons": arr(ref("DropReason")),
                  "clients": arr(obj({"client_id": STR, "username": NSTR, "connected": B, "dropped": I, "pending": I, "max_queued": I, "inflight": I, "inflight_max": I})),
                  "peers": arr(obj({"address": STR, "node": NSTR, "dropped": I, "queued": I, "connected": B}))}),
    "Client": obj({"client_id": STR, "username": NSTR, "connected": B, "protocol": {**I, "description": "3, 4 (3.1.1) or 5"}, "listener": NSTR, "peer": NSTR,
                   "subscriptions": arr(STR), "subscriptions_count": I, "queued": I, "session_expiry": {**NINT, "description": "Seconds; null = never"},
                   "keep_alive": I, "clean_start": B, "msgs_in": I, "msgs_out": I, "bytes_in": I, "bytes_out": I, "dropped": I,
                   "created_at": NINT, "connected_at": NINT, "disconnected_at": NINT, "inflight": I, "inflight_max": I, "pending": I, "max_queued": I,
                   "awaiting_rel": I, "receive_maximum": I}),
    "Subscription": obj({"filter": STR, "qos": I, "no_local": B, "retain_as_published": B, "retain_handling": I, "subscription_id": NINT, "shared": B}),
    "ClientDetail": {"allOf": [ref("Client"), obj({"subscription_details": arr(ref("Subscription")), "now": I})]},
    "Message": obj({"topic": STR, "qos": I, "retain": B, "from": STR, "size": I, "payload": STR, "encoding": {"enum": ["utf8", "base64"]}, "truncated": B,
                    "age_secs": I, "ts": I, "content_type": NSTR, "user_properties": arr(arr(STR))}),
    "Ban": obj({"target": STR, "reason": STR, "seconds_left": NINT}),
    "UserSummary": obj({"username": STR, "superuser": B}),
    "ListenerSpecView": {"allOf": [ref("ListenerSpec"), obj({"running": B, "enabled": B, "live": {"oneOf": [ref("ListenerLive"), {"type": "null"}]}})]},
    "Listeners": obj({"items": arr(ref("ListenerLive")), "specs": arr(ref("ListenerSpecView")), "editable": B, "saved_to": NSTR}),
    "Cluster": {"allOf": [ref("ClusterLive"), obj({"running": B, "editable": B, "settings": {"description": "Saved settings; `secret` is masked.", "oneOf": [ref("ClusterSpec"), {"type": "null"}]},
                                                   "running_settings": {"oneOf": [ref("ClusterSpec"), {"type": "null"}]}, "restart_required": B, "saved_to": NSTR})]},
    "RuleView": {"allOf": [ref("RuleConfig"), obj({"matched": I, "passed": I, "actions_ok": I, "actions_failed": I})]},
    "RuleTest": obj({"sql": STR, "topic": STR, "payload": {**STR, "description": "Message payload as text (JSON or not)."}, "clientid": STR, "username": NSTR, "qos": I, "retain": B,
                     "actions": arr(ref("ActionConfig"))}, ["sql", "topic"]),
    "RuleTestResult": obj({"matched": {**B, "description": "The topic matched FROM."}, "passed": {**B, "description": "WHERE held."},
                           "output": {"description": "What actions receive."}, "actions": arr(STR)}),
    "LogLine": obj({"ts": I, "level": {"enum": ["error", "warn", "info", "debug", "trace"]}, "target": STR, "message": STR}),
    "Settings": obj({"settings": ref("MqttSettings"), "defaults": ref("MqttSettings"), "saved_to": NSTR}),
    "DashboardLogin": obj({"username": STR, "role": {"enum": ["admin", "viewer"]}, "you": B, "from_config": B}),
    "Backup": obj({"format": {"const": "indimq-backup"}, "version": I, "created_at": STR, "broker_version": STR, "node": NSTR,
                   "runtime": {"type": "object", "description": "Listeners, cluster (with secret), rules, connectors, settings, dashboard logins (hashes), log filter."},
                   "auth": {"description": "MQTT users (hashes) and ACL rules, or null.", "type": ["object", "null"]},
                   "bans": arr(obj({"kind": STR, "value": STR, "reason": STR, "seconds": NINT})),
                   "retained": arr(obj({"topic": STR, "qos": I, "payload": {**STR, "description": "base64"}})), "retained_included": B}, ["format", "runtime"]),
    "RestoreSection": obj({"id": {"enum": ["settings", "auth", "rules", "dashboard_users", "network", "bans", "retained", "logs"]}, "title": STR, "detail": STR,
                           "when": STR, "available": B, "selected": B}),
    "RestorePlan": obj({"created_at": STR, "broker_version": STR, "node": NSTR, "sections": arr(ref("RestoreSection"))}),
    "ConnectorView": obj({"name": STR, "type": NSTR, "config": {"description": "Secrets (password, header values) are shown as `********`; send that back to keep them.",
                                                                 "oneOf": [ref("ConnectorConfig"), {"type": "null"}]},
                          "editable": B, "sent": I, "failed": I, "dropped": I, "used_by": arr(STR)}),
})

E = {"$ref": "#/components/responses/Error"}


def op(tag, summary, ok=None, body=None, params=(), desc=None, admin=False, errors=(400,), status=200):
    o = {"tags": [tag], "summary": summary, "responses": {}}
    if desc:
        o["description"] = desc
    if admin:
        o["description"] = (o.get("description", "") + "\n\nAdmin role.").strip()
    if params:
        o["parameters"] = list(params)
    if body:
        o["requestBody"] = {"required": True, "content": {"application/json": {"schema": body}}}
    o["responses"][str(status)] = {"description": "OK", **({"content": {"application/json": {"schema": ok}}} if ok else {})}
    for e in errors:
        o["responses"][str(e)] = E
    return o


def q(name, desc, schema=STR, required=False):
    return {"name": name, "in": "query", "required": required, "description": desc, "schema": schema}


def p(name, desc):
    return {"name": name, "in": "path", "required": True, "description": desc, "schema": STR}


OK = ref("Ok")
paths = {
    "/api/login": {"post": {**op("Session", "Log in (sets the session cookie)", obj({"username": STR, "role": STR}), obj({"username": STR, "password": STR}, ["username", "password"]),
                                 errors=(401, 429)), "security": []}},
    "/api/logout": {"post": op("Session", "Log out", errors=(), status=204)},
    "/api/me": {"get": op("Session", "Who is calling", ref("Me"), errors=(401,))},
    "/api/overview": {"get": op("Monitoring", "Counters, current rates, listeners and cluster links", ref("Overview"))},
    "/api/metrics": {"get": op("Monitoring", "Chart history", ref("Metrics"), params=[q("range", "`1h`, `1d`, `3d`, `7d`, `15d`, `30d` (any `<n>m|h|d`)", {"type": "string", "default": "1h"}),
                                                                                    q("points", "Most points returned", {"type": "integer", "default": 720})])},
    "/api/drops": {"get": op("Monitoring", "Dropped messages by reason, and the clients and peers dropping them", ref("Drops"),
                             desc="Like EMQX's `messages.dropped.*`. `no_subscribers` is reported but not counted as dropped.")},
    "/api/clients": {"get": op("Clients", "List clients and sessions", obj({"total": I, "offset": I, "items": arr(ref("Client"))}),
                               params=[q("q", "Filter by client id, username or address"), q("connected", "`1` for connected only"), q("offset", "", I), q("limit", "At most 500", I)])},
    "/api/clients/{id}": {"get": op("Clients", "One client: metrics and subscriptions", ref("ClientDetail"), params=[p("id", "Client id")], errors=(404,)),
                          "delete": op("Clients", "Disconnect a client", obj({"kicked": STR}), params=[p("id", "Client id")], admin=True, errors=(404,))},
    "/api/subscriptions": {"get": op("Clients", "List subscriptions", obj({"total": I, "items": arr(obj({"filter": STR, "client_id": STR, "connected": B, "shared": B}))}),
                                     params=[q("q", "Filter by topic filter or client id"), q("limit", "At most 5000", I)])},
    "/api/retained": {"get": op("Messages", "Retained messages", obj({"filter": STR, "items": arr(ref("Message"))}), params=[q("filter", "Topic filter", {"type": "string", "default": "#"}), q("limit", "At most 2000", I)]),
                      "delete": op("Messages", "Delete a retained message", obj({"deleted": STR}), params=[q("topic", "Topic", required=True)], admin=True, errors=(404,))},
    "/api/publish": {"post": op("Messages", "Publish a message (as `$dashboard`, through ACL and plugins)", obj({"published": B, "topic": STR}),
                                obj({"topic": STR, "payload": STR, "qos": {"enum": [0, 1, 2]}, "retain": B}, ["topic"]), admin=True, errors=(400, 403))},
    "/api/live": {"get": op("Messages", "Collect messages on a filter for a short window", obj({"filter": STR, "window_ms": I, "items": arr(ref("Message"))}),
                            params=[q("filter", "Topic filter", {"type": "string", "default": "#"}), q("max", "Most messages", I), q("ms", "Window in milliseconds", I)])},
    "/api/bans": {"get": op("Access", "Active bans", obj({"items": arr(ref("Ban"))})),
                  "post": op("Access", "Ban a client id, username or IP", obj({"banned": STR}),
                             obj({"kind": {"enum": ["client_id", "username", "ip"]}, "value": STR, "seconds": {**I, "description": "Omit for a permanent ban"}, "reason": STR}, ["kind", "value"]), admin=True),
                  "delete": op("Access", "Lift a ban", obj({"unbanned": STR}), params=[q("kind", "`client_id`, `username` or `ip`", required=True), q("value", "", required=True)], admin=True, errors=(400, 404))},
    "/api/acl": {"get": op("Access", "Users, ACL rules and the default decision", obj({"users": arr(ref("UserSummary")), "rules": arr(ref("AclRule")), "default": ref("Permission")}), errors=(404,))},
    "/api/acl/rules": {"post": op("Access", "Add an ACL rule", obj({"id": STR}), {"allOf": [ref("AclRule"), obj({"position": {**I, "description": "Insert at this index (default: end)"}})]}, admin=True)},
    "/api/acl/rules/{id}": {"delete": op("Access", "Delete an ACL rule", obj({"removed": B}), params=[p("id", "Rule id")], admin=True, errors=(404,))},
    "/api/auth/users": {"get": op("Access", "MQTT users", obj({"items": arr(ref("UserSummary")), "default": ref("Permission")}), errors=(404,)),
                        "post": op("Access", "Add a user or change a password", obj({"saved": STR}), obj({"username": STR, "password": {**STR, "minLength": 8}, "superuser": B}, ["username", "password"]), admin=True)},
    "/api/auth/users/{username}": {"patch": op("Access", "Make a user superuser or not", obj({"superuser": B}), obj({"superuser": B}, ["superuser"]), params=[p("username", "")], admin=True, errors=(400, 404)),
                                   "delete": op("Access", "Delete a user (disconnects its clients)", obj({"removed": B}), params=[p("username", "")], admin=True, errors=(404,))},
    "/api/listeners": {"get": op("Listeners", "Listeners: running ones and saved definitions", ref("Listeners")),
                       "post": op("Listeners", "Add a listener (starts it unless `enabled = false`)", obj({"address": NSTR, "running": B, "saved": B}), ref("ListenerSpec"), admin=True)},
    "/api/listeners/{name}": {"put": op("Listeners", "Replace a listener's settings", obj({"address": NSTR, "running": B, "saved": B}), ref("ListenerSpec"), params=[p("name", "")], admin=True,
                                        desc="Open connections stay up. If the new settings fail, the old listener is restored."),
                              "delete": op("Listeners", "Delete a listener", obj({"removed": B}), params=[p("name", ""), q("disconnect", "`1` to also disconnect its clients")], admin=True, errors=(404,))},
    "/api/listeners/{name}/enable": {"post": op("Listeners", "Start a disabled listener", obj({"enabled": B, "address": NSTR}), params=[p("name", "")], admin=True)},
    "/api/listeners/{name}/disable": {"post": op("Listeners", "Stop a listener but keep it defined", obj({"enabled": B, "address": NSTR}), params=[p("name", ""), q("disconnect", "`1` to also disconnect its clients")], admin=True)},
    "/api/cluster": {"get": op("Cluster", "Cluster links and settings", ref("Cluster")),
                     "put": op("Cluster", "Save cluster settings for the next start", obj({"saved": B, "restart_required": B}),
                               {"oneOf": [ref("ClusterSpec"), obj({"enabled": {"const": False}}, ["enabled"])]}, admin=True,
                               desc="An empty `secret` keeps the current one; omitted `peers` keep the current list. `{\"enabled\": false}` turns clustering off at the next start.")},
    "/api/cluster/peers": {"post": op("Cluster", "Add a peer (connects now)", obj({"added": B}), obj({"address": STR}, ["address"]), admin=True),
                           "delete": op("Cluster", "Remove a peer", obj({"removed": B}), params=[q("address", "host:port", required=True)], admin=True, errors=(404,))},
    "/api/rules": {"get": op("Rule engine", "Rules with their counters", obj({"items": arr(ref("RuleView")), "queue_dropped": {**I, "description": "Events lost because `rule_queue` was full."}, "saved_to": NSTR})),
                   "post": op("Rule engine", "Add a rule", OK, ref("RuleConfig"), admin=True)},
    "/api/rules/test": {"post": op("Rule engine", "Dry-run SQL and action templates on one message", ref("RuleTestResult"), ref("RuleTest"), desc="Nothing is published or sent. Viewers may call it.")},
    "/api/rules/{name}": {"put": op("Rule engine", "Replace a rule", OK, ref("RuleConfig"), params=[p("name", "")], admin=True),
                          "delete": op("Rule engine", "Delete a rule", OK, params=[p("name", "")], admin=True, errors=(404,))},
    "/api/rules/{name}/enable": {"post": op("Rule engine", "Enable a rule", OK, params=[p("name", "")], admin=True, errors=(404,))},
    "/api/rules/{name}/disable": {"post": op("Rule engine", "Disable a rule", OK, params=[p("name", "")], admin=True, errors=(404,))},
    "/api/rules/{name}/reset": {"post": op("Rule engine", "Zero a rule's counters", OK, params=[p("name", "")], admin=True, errors=(404,))},
    "/api/connectors": {"get": op("Rule engine", "Connectors with their counters", obj({"items": arr(ref("ConnectorView"))})),
                        "post": op("Rule engine", "Add a connector (starts it)", OK, ref("ConnectorConfig"), admin=True)},
    "/api/connectors/{name}": {"put": op("Rule engine", "Replace a connector (rules switch over)", OK, ref("ConnectorConfig"), params=[p("name", "")], admin=True),
                               "delete": op("Rule engine", "Delete a connector no rule uses", OK, params=[p("name", "")], admin=True)},
    "/api/settings": {"get": op("Settings", "MQTT settings (current and defaults)", ref("Settings")),
                      "put": op("Settings", "Change MQTT settings", OK, ref("MqttSettings"), admin=True,
                                desc="New connections and sessions use them at once; connected clients keep theirs. Saved to `runtime.json`, which then overrides `[broker]` and `[protection]`.")},
    "/api/logs": {"get": op("Settings", "Recent log lines and the log filter", obj({"filter": STR, "file": NSTR, "lines": arr(ref("LogLine"))}),
                            params=[q("limit", "At most 5000", I), q("level", "Lowest level shown: error, warn, info, debug, trace"), q("q", "Text to search for")], errors=(404,))},
    "/api/logs/download": {"get": {**op("Settings", "Recent log lines as a text file", errors=(404,)), "responses": {"200": {"description": "text/plain", "content": {"text/plain": {"schema": STR}}}, "404": E}}},
    "/api/logs/settings": {"put": op("Settings", "Change the log filter (live)", obj({"filter": STR, "saved": B}), obj({"filter": {**STR, "description": "e.g. `info` or `info,indimq::conn=debug`"}}, ["filter"]), admin=True)},
    "/api/me/password": {"put": op("Session", "Change your own password", OK, obj({"current": STR, "new": {**STR, "minLength": 10}}, ["current", "new"]), errors=(400, 403))},
    "/api/dashboard/users": {"get": op("Settings", "Dashboard logins and API tokens", obj({"items": arr(ref("DashboardLogin")), "tokens": arr(obj({"name": STR, "role": STR})), "saved_to": NSTR})),
                             "post": op("Settings", "Add a dashboard login", OK, obj({"username": STR, "password": {**STR, "minLength": 10}, "role": {"enum": ["admin", "viewer"]}}, ["username", "password"]), admin=True)},
    "/api/dashboard/users/{username}": {"patch": op("Settings", "Change a login's role or password (ends its sessions)", OK, obj({"role": {"enum": ["admin", "viewer"]}, "password": {**STR, "minLength": 10}}),
                                                    params=[p("username", "")], admin=True, errors=(400, 404)),
                                        "delete": op("Settings", "Delete a login", OK, params=[p("username", "")], admin=True, errors=(400, 404))},
    "/api/backup": {"get": op("Settings", "Download a backup", ref("Backup"), params=[q("retained", "`0` to leave out retained messages")], admin=False,
                              desc="Settings, listeners, cluster, rules, connectors, MQTT users and ACL, dashboard logins, bans and retained messages. Contains secrets (hashes, cluster secret, connector passwords): keep it safe.")},
    "/api/restore": {"post": op("Settings", "Preview or restore a backup", {"oneOf": [ref("RestorePlan"), obj({"restored": arr(STR), "plan": ref("RestorePlan")})]}, ref("Backup"),
                                params=[q("dry_run", "`1` to only preview"), q("sections", "Comma-separated section ids to restore (default: all available)")], admin=True,
                                desc="Listeners and cluster are saved for the next restart; everything else applies at once.")},
    "/api/sparkplug": {"get": op("Sparkplug", "Edge nodes and devices by `group/edge`", {"type": "object", "additionalProperties": {"type": "object"}}, errors=(404,))},
}

doc = {
    "openapi": "3.1.0",
    "info": {
        "title": "IndiMQ dashboard API",
        "version": VERSION,
        "description": "REST API served by the IndiMQ dashboard (`[dashboard]`).\n\n"
                       "**Authentication:** log in with `POST /api/login` (session cookie), or send `Authorization: Bearer <api token>` "
                       "(`[[dashboard.api_tokens]]`).\n\n"
                       "**CSRF:** requests that change something and use the cookie must send `X-Requested-With: indimq`.\n\n"
                       "**Roles:** `viewer` tokens and users can read; changes need `admin`.\n\n"
                       "**Errors** are `{\"error\": \"...\"}` with a 4xx/5xx status.",
        "license": {"name": "MIT OR Apache-2.0"},
    },
    "servers": [{"url": "/"}],
    "security": [{"bearer": []}, {"cookie": []}],
    "tags": [{"name": t} for t in ["Session", "Monitoring", "Clients", "Messages", "Access", "Listeners", "Cluster", "Rule engine", "Settings", "Sparkplug"]],
    "paths": paths,
    "components": {
        "securitySchemes": {
            "bearer": {"type": "http", "scheme": "bearer", "description": "An API token from `[[dashboard.api_tokens]]`."},
            "cookie": {"type": "apiKey", "in": "cookie", "name": "indimq_sid", "description": "Set by `POST /api/login`."},
        },
        "responses": {"Error": {"description": "Error", "content": {"application/json": {"schema": ref("Error")}}}},
        "schemas": dict(sorted(S.items())),
    },
}

text = json.dumps(doc, indent=1, ensure_ascii=False) + "\n"
if "--check" in sys.argv:
    if not OUT.exists() or OUT.read_text() != text:
        sys.exit("crates/indimq-dashboard/src/openapi.json is out of date: run python3 scripts/gen-openapi.py")
else:
    OUT.write_text(text)
    print(f"wrote {OUT.relative_to(ROOT)}: {sum(len(v) for v in paths.values())} operations")
