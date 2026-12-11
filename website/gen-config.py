#!/usr/bin/env python3
"""Generate the configuration reference from the JSON Schema.

    indimqd --print-schema > schemas/indimq.schema.json
    python3 website/gen-config.py           # writes website/configuration.html and docs/configuration.md
    python3 website/gen-config.py --check   # fails if either file is out of date (CI)
    python3 website/gen-config.py --validate my.toml ...   # check config files (pip install jsonschema)

The schema comes from the config structs and their doc comments, so the
reference cannot drift from what indimqd accepts.
"""
import html
import json
import re
import sys
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import sitekit  # noqa: E402  shared website header, footer, CSS and script

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "schemas" / "indimq.schema.json"
OUT_MD = ROOT / "docs" / "configuration.md"
REPO = "https://github.com/kovaiedge/IndiMQ"
SCHEMA_URL = "https://raw.githubusercontent.com/kovaiedge/IndiMQ/main/schemas/indimq.schema.json"

schema = json.loads(SCHEMA.read_text())
DEFS = schema.get("$defs", {})


def deref(s):
    """Follow $ref and unwrap Option (anyOf [X, null])."""
    optional = False
    while True:
        if "$ref" in s and "properties" not in s and "oneOf" not in s:
            base = DEFS[s["$ref"].split("/")[-1]]
            s = {**base, **{k: v for k, v in s.items() if k not in ("$ref",)}}
            continue
        if "anyOf" in s and len(s["anyOf"]) == 2 and {"type": "null"} in s["anyOf"]:
            optional = True
            inner = [x for x in s["anyOf"] if x != {"type": "null"}][0]
            rest = {k: v for k, v in s.items() if k != "anyOf"}
            s = {**deref(inner)[0], **rest}
            continue
        return s, optional


def is_table(s):
    s, _ = deref(s)
    return (s.get("type") == "object" and "properties" in s) or ("oneOf" in s and any("properties" in v or "$ref" in v for v in s["oneOf"]))


def one_line(text):
    """Join wrapped doc-comment lines."""
    return re.sub(r"\s*\n\s*", " ", (text or "").strip())


def toml_value(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return f"{v:,}".replace(",", "_") if isinstance(v, int) and abs(v) >= 10_000 else str(v)
    if isinstance(v, str):
        return json.dumps(v)
    if isinstance(v, list):
        return "[" + ", ".join(toml_value(x) or '""' for x in v) + "]"
    if isinstance(v, dict):
        return "{}" if not v else "{ " + ", ".join(f"{k} = {toml_value(x)}" for k, x in v.items()) + " }"
    return str(v)


RANGES = {"uint8": "0–255", "uint16": "0–65 535", "uint32": "0–4 294 967 295"}


def value_range(s):
    """Allowed values as text, from minimum/maximum or the integer format."""
    lo, hi, fmt = s.get("minimum"), s.get("maximum"), s.get("format")
    if hi is None and lo in (None, 0):
        return RANGES.get(fmt)
    num = lambda v: f"{v:,}".replace(",", " ") if isinstance(v, int) else str(v)
    if lo is not None and hi is not None:
        return f"{num(lo)}–{num(hi)}"
    return f"≥ {num(lo)}" if lo is not None else f"≤ {num(hi)}"


def type_name(s):
    s, optional = deref(s)
    t = s.get("type")
    if isinstance(t, list):
        optional = optional or "null" in t
        t = [x for x in t if x != "null"][0]
    if "enum" in s:
        name = " | ".join(json.dumps(e) for e in s["enum"])
    elif "oneOf" in s and all("const" in v for v in s["oneOf"]):
        name = " | ".join(json.dumps(v["const"]) for v in s["oneOf"])
    elif t == "integer":
        name = "integer"
    elif t == "array":
        items, _ = deref(s.get("items", {}))
        name = f"array of {type_name(s['items'])[0]}s" if not is_table(items) else "array of tables"
    elif t == "object" and isinstance(s.get("additionalProperties"), dict):
        name = f"table of {type_name(s['additionalProperties'])[0]}s"
    else:
        name = t or "value"
    return name, optional


class Section:
    def __init__(self, path, header, schema, desc):
        self.path, self.header, self.schema, self.desc = path, header, schema, desc
        self.rows = []  # (key, type, optional, required, default, desc, deprecated, link)
        self.variants = []  # (title, desc, rows)
        self.children = []


def rows_of(s, path, parent):
    out = []
    req = set(s.get("required", []))
    for key, p in s.get("properties", {}).items():
        if key == "type" and "const" in p:
            continue
        r, _ = deref(p)
        desc = one_line(p.get("description") or r.get("description"))
        link = None
        sub = f"{path}.{key}" if path else key
        if is_table(p) or (r.get("type") == "array" and is_table(r.get("items", {}))):
            arr = r.get("type") == "array"
            target = r["items"] if arr else p
            child = build(sub, f"[[{sub}]]" if arr else f"[{sub}]", target, desc)
            parent.children.append(child)
            link = child
        tn, opt = type_name(p)
        out.append(dict(key=key, type=tn, optional=opt, required=key in req, default=p["default"] if "default" in p else r.get("default"),
                        has_default="default" in p or "default" in r, desc=desc, deprecated=p.get("deprecated") or r.get("deprecated"), link=link,
                        range=value_range(r), path=sub))
    return out


def build(path, header, s, desc=""):
    r, _ = deref(s)
    sec = Section(path, header, r, desc or one_line(r.get("description")))
    sec.rows = rows_of(r, path, sec)
    if "oneOf" in r:
        for v in r["oneOf"]:
            vv = DEFS[v["$ref"].split("/")[-1]] if "$ref" in v else deref(v)[0]
            tag = v.get("properties", {}).get("type", {}).get("const") or vv.get("properties", {}).get("type", {}).get("const")
            merged = {"properties": {**vv.get("properties", {}), **v.get("properties", {})}, "required": list(set(vv.get("required", [])) | set(v.get("required", [])))}
            title = f'type = "{tag}"' if tag else "variant"
            vdesc = one_line(v.get("description") or vv.get("description"))
            vdesc = re.sub(r"^`type = \"[a-z]+\"`:\s*", "", vdesc)
            sec.variants.append((title, vdesc, rows_of(merged, path, sec)))
    return sec


root = Section("", "", schema, one_line(schema.get("description")))
for key, p in schema["properties"].items():
    r, _ = deref(p)
    arr = r.get("type") == "array"
    root.children.append(build(key, f"[[{key}]]" if arr else f"[{key}]", r["items"] if arr else p, one_line(p.get("description"))))


def walk(sec, depth=0):
    for c in sec.children:
        yield c, depth
        yield from walk(c, depth + 1)


ALL = list(walk(root))


def anchor(sec):
    return "s-" + sec.path.replace(".", "-")


def md_inline(text):
    return text.replace("|", "\\|")


def html_inline(text):
    parts = re.split(r"(`[^`]+`)", text)
    return "".join(f"<code>{html.escape(p[1:-1])}</code>" if p.startswith("`") and p.endswith("`") and len(p) > 1 else html.escape(p) for p in parts)


def default_text(row):
    if not row["has_default"]:
        # serde(default) booleans that schemars leaves out (skip_serializing_if)
        return "false" if row["type"] == "boolean" and not row["required"] else None
    v = row["default"]
    if v is None or v == [] and row["type"].startswith("array of tables"):
        return None
    return toml_value(v)


# ------------------------------------------------------------------ markdown
def render_md():
    out = ["<!-- Generated by website/gen-config.py from schemas/indimq.schema.json. Do not edit. -->", "", "# Configuration reference", "",
           "Every key `indimqd` reads from its TOML file, generated from the code. Unknown keys are rejected, "
           "so `indimqd -c indimq.toml --check` catches typos. A complete example is in "
           "[`indimq.example.toml`](../indimq.example.toml).", "",
           "Editors with TOML schema support (Taplo, *Even Better TOML* for VS Code) complete and check keys when the file starts with:", "",
           "```toml", f"#:schema {SCHEMA_URL}", "```", "",
           "or point them at [`schemas/indimq.schema.json`](../schemas/indimq.schema.json). `indimqd --print-schema` prints the schema of your build.", "",
           "## Environment variables", "",
           "Any key can be set as `INDIMQ__<SECTION>__<KEY>`, with `__` between levels and names in any case. Pick an element "
           "of a list such as `[[listeners]]` or `[[auth.users]]` by its `name`, `username` or `id` (write `-` as `_`), or by its "
           "index; a new name adds an element. Values are TOML (`true`, `5000`, `[\"a:7883\"]`); text that is not TOML stays text. "
           "Add `__FILE` to read the value from a file (Docker and Kubernetes secrets). `INDIMQ_CONFIG` names the config file "
           "when `-c` is not given. indimqd logs which keys were overridden, never their values.", "",
           "```sh", "INDIMQ__BROKER__MAX_CONNECTIONS=50000", "INDIMQ__LISTENERS__MQTTS__BIND=0.0.0.0:8883",
           "INDIMQ__CLUSTER__PEERS='[\"node2:7883\", \"node3:7883\"]'", "INDIMQ__CLUSTER__SECRET__FILE=/run/secrets/cluster_secret", "```", "",
           "Precedence: built-in defaults, then the file, then `INDIMQ__*` variables, then `runtime.json` (dashboard edits), then `RUST_LOG` for the log filter.", "",
           "## Sections", ""]
    for sec, d in ALL:
        out.append(f"{'  ' * d}- [`{sec.header}`](#{anchor(sec)})")
    out.append("")

    def table(rows):
        t = ["| Key | Type | Default | Description |", "| --- | --- | --- | --- |"]
        for r in rows:
            key = f"`{r['key']}`" + (" **required**" if r["required"] else "") + (" *(deprecated)*" if r["deprecated"] else "")
            ty = md_inline(r["type"]) + (", optional" if r["optional"] else "")
            dv = default_text(r)
            de = md_inline(r["desc"])
            if r["link"]:
                de += f" See [`{r['link'].header}`](#{anchor(r['link'])})."
            t.append(f"| {key} | {ty} | {'`' + md_inline(dv) + '`' if dv else '–'} | {de} |")
        return t

    for sec, d in ALL:
        out += [f'<a id="{anchor(sec)}"></a>', "", f"{'#' * min(2 + d, 4)} `{sec.header}`", ""]
        if sec.desc:
            out += [sec.desc, ""]
        if sec.rows:
            out += table(sec.rows) + [""]
        for title, vdesc, rows in sec.variants:
            out += [f"**`{title}`**" + (f": {vdesc}" if vdesc else ""), ""]
            if rows:
                out += table(rows) + [""]
    return "\n".join(out).rstrip() + "\n"


# ------------------------------------------------------------------ html
# A docs site like the EMQX and NanoMQ references: configuration.html is the
# overview, config/<section>.html has one page per top-level section with an
# annotated example from indimq.example.toml and every key with its type,
# default and allowed values. Left: grouped menu; right: "On this page";
# search across all pages with / or Ctrl+K.

TITLES = {
    "broker": "Broker", "listeners": "Listeners", "cluster": "Cluster", "auth": "Authentication and ACL", "sparkplug": "Sparkplug B",
    "mcp": "MCP server", "connectors": "Connectors", "rules": "Rules", "persistence": "Persistence", "protection": "Protection",
    "redirect": "Server redirect", "delayed": "Delayed publish", "rewrite": "Topic rewrite", "auto_subscribe": "Auto subscribe",
    "mqttsn": "MQTT-SN gateway", "dashboard": "Dashboard", "api": "REST API (standalone)", "tls": "TLS and post-quantum",
}
GROUPS = [
    ("Broker", ["broker", "listeners", "persistence", "delayed", "redirect"]),
    ("Security", ["auth", "protection", "tls"]),
    ("Topics and routing", ["rewrite", "auto_subscribe"]),
    ("Cluster", ["cluster"]),
    ("Integration", ["rules", "connectors", "sparkplug", "mcp"]),
    ("Gateways", ["mqttsn"]),
    ("Management", ["dashboard", "api"]),
]
SETTINGS_SCHEMA = ROOT / "schemas" / "indimq-settings.schema.json"


def live_keys():
    """Config keys that the dashboard's MQTT settings page also edits."""
    try:
        st = json.loads(SETTINGS_SCHEMA.read_text())
    except (OSError, ValueError):
        return set()
    out = {f"broker.{k}" for k in st.get("properties", {})}
    for sub in ("flapping", "auth_failures", "slow_subscriber"):
        p = st["properties"].get(sub, {})
        d = st.get("$defs", {}).get(p.get("$ref", "").split("/")[-1], p) if "$ref" in p else p
        out |= {f"protection.{sub}.{k}" for k in d.get("properties", {})}
    return out


LIVE = live_keys()


def example_blocks():
    """Blocks of indimq.example.toml grouped by top-level section, comments kept."""
    lines = (ROOT / "indimq.example.toml").read_text().splitlines()
    head = re.compile(r"^#?\s*\[\[?([a-z_.]+)\]\]?")
    blocks, cur, key = {}, [], None
    for ln in lines:
        m = head.match(ln)
        if m and not ln.startswith("#:"):
            lead = []  # comment lines just above a header belong to it
            while cur and cur[-1].startswith("#"):
                lead.insert(0, cur.pop())
            if key:
                blocks.setdefault(key, []).append(cur)
            key, cur = m.group(1).split(".")[0], [x for x in lead if not re.match(r"^#\s*-{3,}", x)] + [ln]
        elif key:
            cur.append(ln)
    if key:
        blocks.setdefault(key, []).append(cur)
    out = {}
    for k, bs in blocks.items():
        text = "\n\n".join("\n".join(b).strip("\n") for b in bs)
        out[k] = re.sub(r"\n{3,}", "\n\n", text).strip()
    return out


def toml_html(text):
    """Light TOML highlighting: comments, headers, keys, strings."""
    out = []
    for ln in text.split("\n"):
        code, _, com = ln.partition(" #") if not ln.lstrip().startswith("#") else ("", "", ln)
        if ln.lstrip().startswith("#"):
            out.append(f'<span class="tc">{html.escape(ln)}</span>')
            continue
        h = html.escape(code)
        h = re.sub(r"^(\s*)(\[\[?[a-z_.]+\]\]?)", r'\1<span class="th">\2</span>', h)
        h = re.sub(r"^(\s*)([a-z_0-9]+)(\s*=)", r'\1<span class="tk">\2</span>\3', h)
        h = re.sub(r"(&quot;.*?&quot;)", r'<span class="ts">\1</span>', h)
        out.append(h + (f'<span class="tc"> #{html.escape(com)}</span>' if com else ""))
    return "\n".join(out)


CUR = ' aria-current="page"'


def kid(path):
    return "k-" + path.replace(".", "-")


def render_site():
    fav = (ROOT / "assets/brand/favicon.svg").read_text().strip()
    from urllib.parse import quote

    examples = example_blocks()
    tops = {s.path: s for s, d in ALL if d == 0}
    order = [k for _, ks in GROUPS for k in ks if k in tops] + [k for k in tops if k not in {x for _, ks in GROUPS for x in ks}]
    page_of = {}  # section path -> top-level page key
    for s, d in ALL:
        page_of[s.path] = s.path.split(".")[0]

    def count_keys(top):
        return sum(len(s.rows) + sum(len(v[2]) for v in s.variants) for s, d in ALL if page_of[s.path] == top)

    def href(top, frm):
        """Link to a section page from the overview ('') or a section page ('config/')."""
        return (f"config/{top}.html" if frm == "" else f"{top}.html") if top else ("configuration.html" if frm == "" else "../configuration.html")

    # search index: every key and section, across pages
    index = []
    for s, d in ALL:
        top = page_of[s.path]
        index.append({"k": s.header, "t": TITLES.get(top, top), "d": s.desc[:140], "u": f"{top}.html#{anchor(s)}"})
        rows = s.rows + [r for _, _, rs in s.variants for r in rs]
        seen = set()
        for r in rows:
            if r["path"] in seen or r["link"]:
                continue
            seen.add(r["path"])
            index.append({"k": r["path"], "t": TITLES.get(top, top), "d": r["desc"][:140], "u": f"{top}.html#{kid(r['path'])}"})
    index_js = json.dumps(index, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")

    def sidebar(cur, frm):
        h = ['<nav class="dnav" aria-label="Configuration">',
             f'<a class="top{" on" if cur is None else ""}" href="{href(None, frm)}"{CUR if cur is None else ""}>Overview</a>']
        for g, keys in GROUPS:
            keys = [k for k in keys if k in tops]
            h.append(f'<h5>{html.escape(g)}</h5>')
            for k in keys:
                on = k == cur
                h.append(f'<a class="top{" on" if on else ""}" href="{href(k, frm)}"{CUR if on else ""}>{html.escape(TITLES.get(k, k))}</a>')
                if on:
                    for s, d in ALL:
                        if d >= 1 and page_of[s.path] == k:
                            h.append(f'<a class="sub d{d}" href="#{anchor(s)}"><code>{html.escape(s.header)}</code></a>')
        h.append("</nav>")
        return "".join(h)

    def key_html(r, level):
        dv = default_text(r)
        badges = ('<span class="bd req">required</span>' if r["required"] else "") + ('<span class="bd dep">deprecated</span>' if r["deprecated"] else "") \
            + ('<span class="bd live" title="Also editable in the dashboard under MQTT settings">live in dashboard</span>' if r["path"] in LIVE else "")
        meta = [f'<span><i>Type</i><code>{html.escape(r["type"])}</code>{" <em>optional</em>" if r["optional"] else ""}</span>']
        meta.append(f'<span><i>Default</i>{"<code>" + html.escape(dv) + "</code>" if dv else "<em>none</em>"}</span>')
        if r["range"]:
            meta.append(f'<span><i>Range</i><code>{html.escape(r["range"])}</code></span>')
        link = f'<p class="see">Settings: <a href="#{anchor(r["link"])}"><code>{html.escape(r["link"].header)}</code></a></p>' if r["link"] else ""
        i = kid(r["path"])
        return (f'<article class="key" id="{i}" data-k="{html.escape(r["path"])}"><div class="kh"><h{level}><a href="#{i}">{html.escape(r["key"])}</a></h{level}>{badges}'
                f'<button class="cl" type="button" data-link="{i}" aria-label="Copy link to {html.escape(r["path"])}" title="Copy link">#</button></div>'
                f'<code class="kp">{html.escape(r["path"])}</code><div class="km">{"".join(meta)}</div>'
                f'{"<p>" + html_inline(r["desc"]) + "</p>" if r["desc"] else ""}{link}</article>')

    def shell(title, desc, body, toc, cur, frm, crumbs):
        root = "" if frm == "" else "../"
        page = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{html.escape(title)} · IndiMQ configuration</title>
{sitekit.THEME_BOOT}
<link rel="icon" href="data:image/svg+xml,{quote(fav)}">
<meta name="description" content="{html.escape(desc)}">
<!-- Generated by website/gen-config.py from schemas/indimq.schema.json and indimq.example.toml. Do not edit. -->
{sitekit.FONTS}
<style>
/* site:css */
X
/* /site:css */
{DOCS_CSS}
</style>
</head>
<body>
<!-- site:header -->
X
<!-- /site:header -->
<div class="wrap docs">
  <aside class="side-l" id="sidel"><button class="sbtn" type="button" data-search><svg viewBox="0 0 24 24"><circle cx="11" cy="11" r="7"/><path d="M20 20l-4-4"/></svg><span>Search settings</span><kbd>/</kbd></button><button class="mtoggle" type="button" aria-expanded="false" aria-controls="sidel-in">Configuration menu</button><div id="sidel-in">{sidebar(cur, frm)}</div></aside>
  <main class="doc" id="doc">
    <nav class="crumbs" aria-label="Breadcrumb"><a href="{root}index.html">IndiMQ</a><i>/</i><span>Docs</span><i>/</i>{crumbs}</nav>
    {body}
  </main>
  <aside class="side-r">{toc}</aside>
</div>
<div class="sdlg" id="sdlg" hidden role="dialog" aria-modal="true" aria-label="Search settings"><div class="sbox">
  <div class="sin"><svg viewBox="0 0 24 24"><circle cx="11" cy="11" r="7"/><path d="M20 20l-4-4"/></svg><input id="sq" type="search" placeholder="Search keys and sections, e.g. max_inflight" autocomplete="off" aria-controls="sres"><kbd>Esc</kbd></div>
  <ul id="sres" role="listbox"></ul><p class="shint"><kbd>↑</kbd><kbd>↓</kbd> to move, <kbd>Enter</kbd> to open</p></div></div>
<!-- site:footer -->
X
<!-- /site:footer -->
<script>
window.CFG_INDEX = {index_js}; window.CFG_BASE = {json.dumps("config/" if frm == "" else "")};
{DOCS_JS}
</script>
<script>/* site:js */
X
/* /site:js */</script>
</body>
</html>
"""
        return sitekit.apply(page, root).replace("IndiMQ", "IndiMQ")

    pages = {}
    # ---- section pages
    for n, top in enumerate(order):
        sec = tops[top]
        secs = [(s, d) for s, d in ALL if page_of[s.path] == top]
        live = any(r["path"] in LIVE for s, _ in secs for r in s.rows)
        b = [f'<header class="dhead"><span class="eyebrow">Configuration</span><h1>{html.escape(TITLES.get(top, top))}</h1>'
             f'<div class="chips"><code class="hdr">{html.escape(sec.header)}</code><span>{count_keys(top)} settings</span>'
             f'{"<span>" + str(len(secs) - 1) + " sub-sections</span>" if len(secs) > 1 else ""}</div>'
             f'{"<p class=lead>" + html_inline(sec.desc) + "</p>" if sec.desc else ""}</header>']
        if live:
            b.append('<div class="tip"><b>Tip</b><span>Settings marked <span class="bd live">live in dashboard</span> can also be changed in the dashboard under '
                     '<i>MQTT settings</i> without a restart. Those values are saved in <code>runtime.json</code> and take precedence over this file.</span></div>')
        toc = ['<p class="toch">On this page</p><nav class="toc" aria-label="On this page">']
        if top in examples:
            b.append(f'<section id="example"><h2><a href="#example">Example</a></h2><p>From <code>indimq.example.toml</code>, the annotated example shipped with IndiMQ.</p>'
                     f'<div class="code"><div class="ch"><span>indimq.toml</span><button class="copy" type="button">Copy</button></div><pre>{toml_html(examples[top])}</pre></div></section>')
            toc.append('<a href="#example" class="t1">Example</a>')
        for s, d in secs:
            sid = anchor(s)
            b.append(f'<section class="grp" id="{sid}"><h2><a href="#{sid}">{"Settings" if d == 0 else "<code>" + html.escape(s.header) + "</code>"}</a></h2>')
            if d and s.desc:
                b.append(f"<p>{html_inline(s.desc)}</p>")
            toc.append(f'<a href="#{sid}" class="t1">{"Settings" if d == 0 else "<code>" + html.escape(s.header) + "</code>"}</a>')
            for r in s.rows:
                b.append(key_html(r, 3))
                toc.append(f'<a href="#{kid(r["path"])}" class="t2">{html.escape(r["key"])}</a>')
            for vt, vd, rows in s.variants:
                b.append(f'<div class="variant"><h3><code>{html.escape(vt)}</code></h3>{"<p>" + html_inline(vd) + "</p>" if vd else ""}')
                b.append("".join(key_html(r, 4) for r in rows) if rows else '<p class="no">No further settings.</p>')
                b.append("</div>")
            b.append("</section>")
        toc.append("</nav>")
        prev_k = order[n - 1] if n else None
        next_k = order[n + 1] if n + 1 < len(order) else None
        b.append('<nav class="pn" aria-label="Previous and next">'
                 + (f'<a href="{href(prev_k, "config/")}"><small>Previous</small>{html.escape(TITLES.get(prev_k, prev_k))}</a>' if prev_k else '<a href="../configuration.html"><small>Previous</small>Overview</a>')
                 + (f'<a class="nx" href="{href(next_k, "config/")}"><small>Next</small>{html.escape(TITLES.get(next_k, next_k))}</a>' if next_k else "")
                 + "</nav>")
        b.append(f'<p class="gen">Generated from the code: each description is a doc comment in the config structs. <a href="{REPO}/blob/main/schemas/indimq.schema.json">JSON Schema</a></p>')
        pages[f"config/{top}.html"] = shell(TITLES.get(top, top), f"IndiMQ {sec.header} settings: " + sec.desc, "".join(b), "".join(toc), top, "config/",
                                            f'<a href="../configuration.html">Configuration</a><i>/</i><span>{html.escape(TITLES.get(top, top))}</span>')

    # ---- overview
    keys = sum(count_keys(t) for t in tops)
    cards = []
    for g, ks in GROUPS:
        ks = [k for k in ks if k in tops]
        cards.append(f'<h3 class="gh">{html.escape(g)}</h3><div class="cards">' + "".join(
            f'<a class="card" href="config/{k}.html"><b>{html.escape(TITLES.get(k, k))}</b><code>{html.escape(tops[k].header)}</code><span>{html_inline(tops[k].desc)}</span><small>{count_keys(k)} settings</small></a>'
            for k in ks) + "</div>")
    body = f"""<header class="dhead"><span class="eyebrow">Docs</span><h1>Configuration</h1>
<p class="lead">indimqd reads one TOML file. Every key below is generated from the code, so the reference matches what the broker accepts: {keys} settings in {len(tops)} sections. Unknown keys are rejected, so a typo fails <code>--check</code> instead of being ignored.</p></header>
<section id="files"><h2><a href="#files">Files</a></h2>
<div class="tw"><table><thead><tr><th>File</th><th>What it holds</th></tr></thead><tbody>
<tr><td><code>/etc/indimq/indimq.toml</code></td><td>The configuration file. Packages install a commented one and the systemd unit starts <code>indimqd -c /etc/indimq/indimq.toml</code>.</td></tr>
<tr><td><code>runtime.json</code></td><td>Changes made in the dashboard: MQTT settings, listeners, cluster, rules and connectors, dashboard logins, log filter. Next to the <code>[persistence]</code> database unless <a href="config/broker.html#k-broker-runtime_file"><code>broker.runtime_file</code></a> says otherwise.</td></tr>
<tr><td><code>acl_file</code></td><td>Optional users and ACL rules, reloaded when it changes. See <a href="config/auth.html#k-auth-acl_file"><code>auth.acl_file</code></a>.</td></tr>
<tr><td><code>indimq.example.toml</code></td><td>Every section with comments: <a href="{REPO}/blob/main/indimq.example.toml">view on GitHub</a>.</td></tr>
</tbody></table></div></section>
<section id="precedence"><h2><a href="#precedence">Which value wins</a></h2>
<ol class="steps"><li><b>Defaults</b><span>built into indimqd, shown for every key in this reference.</span></li><li><b>indimq.toml</b><span>overrides the defaults.</span></li><li><b><code>INDIMQ__*</code> variables</b><span>override single keys of the file (containers, Kubernetes).</span></li><li><b>runtime.json</b><span>dashboard changes override the matching parts of the file at start.</span></li><li><b><code>RUST_LOG</code></b><span>overrides the log filter.</span></li></ol></section>
<section id="env"><h2><a href="#env">Environment variables</a></h2>
<p>Any key can be set as <code>INDIMQ__&lt;SECTION&gt;__&lt;KEY&gt;</code>, with <code>__</code> between levels and names in any case. Pick an element of a list such as <code>[[listeners]]</code> or <code>[[auth.users]]</code> by its <code>name</code>, <code>username</code> or <code>id</code> (write <code>-</code> as <code>_</code>), or by its index; a new name adds an element. Values are TOML (<code>true</code>, <code>5000</code>, <code>["a:7883"]</code>); text that is not TOML stays text. Add <code>__FILE</code> to read the value from a file, for Docker and Kubernetes secrets. <code>INDIMQ_CONFIG</code> names the config file when <code>-c</code> is not given. indimqd logs which keys were overridden, never their values.</p>
<div class="code"><div class="ch"><span>shell</span><button class="copy" type="button">Copy</button></div><pre>INDIMQ_CONFIG=/etc/indimq/indimq.toml
INDIMQ__BROKER__MAX_CONNECTIONS=50000
INDIMQ__LISTENERS__MQTTS__BIND=0.0.0.0:8883
INDIMQ__CLUSTER__PEERS='["node2:7883", "node3:7883"]'
INDIMQ__CLUSTER__SECRET__FILE=/run/secrets/cluster_secret
INDIMQ__AUTH__USERS__SENSOR1__PASSWORD_HASH='SCRAM-SHA-256$4096:...'</pre></div></section>
<section id="check"><h2><a href="#check">Check before you restart</a></h2>
<div class="code"><div class="ch"><span>shell</span><button class="copy" type="button">Copy</button></div><pre><span class="tc"># validate a file: unknown keys, wrong types and bad values fail</span>
indimqd -c /etc/indimq/indimq.toml --check
<span class="tc"># the JSON Schema of your build</span>
indimqd --print-schema &gt; indimq.schema.json</pre></div>
<p>Editors with TOML schema support (Taplo, Even Better TOML for VS Code) complete and check keys when the file starts with:</p>
<div class="code"><div class="ch"><span>indimq.toml</span><button class="copy" type="button">Copy</button></div><pre><span class="tc">#:schema {html.escape(SCHEMA_URL)}</span></pre></div></section>
<section id="minimal"><h2><a href="#minimal">A minimal file</a></h2><p>Without any file IndiMQ listens on 127.0.0.1:1883 only. This opens it to the network with a login:</p>
<div class="code"><div class="ch"><span>indimq.toml</span><button class="copy" type="button">Copy</button></div><pre>{toml_html('''[[listeners]]
name = "plant"
type = "tcp"
bind = "0.0.0.0:1883"

[auth]
acl_default = "allow"

[[auth.users]]
username = "device"
password_hash = "..."        # indimqd --password-hash 'secret' ''')}</pre></div></section>
<section id="sections"><h2><a href="#sections">Sections</a></h2>{"".join(cards)}</section>
<nav class="pn" aria-label="Next"><a class="nx" href="config/{order[0]}.html"><small>Next</small>{html.escape(TITLES.get(order[0], order[0]))}</a></nav>"""
    toc = ('<p class="toch">On this page</p><nav class="toc" aria-label="On this page"><a class="t1" href="#files">Files</a><a class="t1" href="#precedence">Which value wins</a>'
           '<a class="t1" href="#check">Check before you restart</a><a class="t1" href="#minimal">A minimal file</a><a class="t1" href="#sections">Sections</a></nav>')
    pages["configuration.html"] = shell("Configuration", "Every setting of the IndiMQ MQTT broker's configuration file, with types, defaults and allowed values, generated from the code.",
                                        body, toc, None, "", '<span>Configuration</span>')
    return pages


DOCS_CSS = """
.wrap.docs{max-width:1480px;display:grid;grid-template-columns:260px minmax(0,1fr) 220px;gap:clamp(24px,3vw,48px);align-items:start}
.side-l,.side-r{position:sticky;top:84px;max-height:calc(100vh - 100px);overflow-y:auto;padding:28px 4px 40px 0;scrollbar-width:thin}
.mtoggle{display:none}
.sbtn{display:flex;align-items:center;gap:10px;width:100%;border:1px solid var(--line);background:var(--card);color:var(--mute);border-radius:10px;padding:9px 12px;font:15px Figtree,sans-serif;cursor:pointer;margin-bottom:14px}
.sbtn:hover{border-color:var(--indigo);color:var(--ink)}.sbtn svg,.sin svg{width:17px;height:17px;stroke:currentColor;fill:none;stroke-width:2;flex:none}.sbtn span{flex:1;text-align:left}
kbd{font:600 11.5px "JetBrains Mono",monospace;border:1px solid var(--line);border-bottom-width:2px;border-radius:5px;padding:1px 6px;color:var(--mute);background:var(--soft)}
.dnav{display:flex;flex-direction:column;gap:1px}
.dnav h5{font-size:12px;letter-spacing:.09em;text-transform:uppercase;color:var(--mute);margin:16px 10px 6px}
.dnav a{display:flex;justify-content:space-between;align-items:baseline;gap:8px;text-decoration:none;color:var(--ink);padding:6px 10px;border-radius:8px;font-size:15px;border-left:2px solid transparent}
.dnav a code{font-size:11.5px;color:var(--mute);white-space:nowrap}
.dnav a:hover{background:var(--soft)}
.dnav a.on{background:var(--indigo-s);color:var(--indigo);font-weight:600;border-left-color:var(--indigo)}
.dnav a.sub{font-size:13px;padding:3px 10px 3px 22px;color:var(--mute)}.dnav a.sub.d2{padding-left:34px}.dnav a.sub.d3{padding-left:46px}
.dnav a.sub code{color:inherit;font-size:12.5px}.dnav a.sub.cur{color:var(--indigo)}
.doc{padding:28px 0 80px;min-width:0}
.doc .crumbs{margin-bottom:18px}
.dhead{padding-bottom:22px;border-bottom:1px solid var(--line);margin-bottom:8px}
.dhead h1{font-size:clamp(34px,4vw,48px);margin:10px 0 12px}
.dhead .lead{color:var(--mute);font-size:18px;max-width:72ch}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:14px;align-items:center}
.chips span{font-size:13.5px;color:var(--mute);border:1px solid var(--line);border-radius:999px;padding:2px 10px}
.chips .hdr{font-size:14px;background:var(--indigo-s);color:var(--indigo);border-radius:7px;padding:3px 9px;font-weight:600}
.doc code{font-size:.88em}
.doc p code,.doc td code,.tip code{background:var(--soft);border:1px solid var(--line);padding:0 5px;border-radius:5px}
.doc section{scroll-margin-top:90px}
.doc h2{font-size:26px;margin:40px 0 12px;padding-top:6px}.doc h2 a{color:inherit;text-decoration:none}.doc h2 a:hover::after{content:" #";color:var(--indigo)}
.doc h2 code{font-size:.82em;background:none;border:0;padding:0}
.doc section>p,.variant>p{color:var(--mute);margin-bottom:14px;max-width:78ch}
.tip{display:flex;gap:12px;align-items:flex-start;border:1px solid light-dark(#c9cdfa,#343a7a);background:light-dark(#f3f4ff,#151938);border-radius:12px;padding:12px 16px;margin:22px 0 4px;font-size:15px;color:var(--ink)}
.tip>b{color:var(--indigo);flex:none}
.code{border-radius:12px;overflow:hidden;background:#0e1e3f;margin:12px 0 10px;border:1px solid #0e1e3f}
.code .ch{display:flex;justify-content:space-between;align-items:center;padding:7px 10px 7px 16px;background:#ffffff0d;color:#a9adf0;font:600 12.5px "JetBrains Mono",monospace;border-bottom:1px solid #ffffff14}
.code .copy{background:#ffffff1f;color:#fff;border:0;border-radius:7px;padding:5px 11px;font:600 12.5px Figtree,sans-serif;cursor:pointer}.code .copy:hover{background:#ffffff33}
.code pre{margin:0;padding:14px 16px;color:#e6e8ff;font:13.5px/1.7 "JetBrains Mono",monospace;overflow-x:auto;max-height:560px}
.tc{color:#8b90c8}.th{color:#ffb15e;font-weight:600}.tk{color:#9fd3ff}.ts{color:#8fe07c}
.key{border:1px solid var(--line);border-radius:12px;padding:14px 18px;margin:10px 0;background:var(--card);scroll-margin-top:90px;transition:border-color .2s,box-shadow .2s}
.key:target,.key.hit{border-color:var(--amber);box-shadow:0 0 0 3px color-mix(in srgb,var(--amber) 22%,transparent)}
.kh{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.kh h3,.kh h4{font:600 16.5px "JetBrains Mono",monospace;letter-spacing:0;margin:0}.kh a{color:var(--ink);text-decoration:none}
.cl{margin-left:auto;border:0;background:none;color:var(--mute);font:700 16px "JetBrains Mono",monospace;cursor:pointer;border-radius:6px;width:28px;height:28px;opacity:.4}
.key:hover .cl,.cl:focus-visible{opacity:1}.cl:hover{color:var(--indigo);background:var(--soft)}
.kp{display:block;color:var(--mute);font-size:12.5px;margin:2px 0 8px;overflow-wrap:anywhere}
.km{display:flex;flex-wrap:wrap;gap:6px 18px;font-size:13.5px;margin-bottom:6px}
.km span{display:inline-flex;gap:6px;align-items:baseline}.km i{font-style:normal;color:var(--mute);font-size:12px;text-transform:uppercase;letter-spacing:.05em}
.km code{background:var(--soft);border:1px solid var(--line);border-radius:5px;padding:0 6px;font-size:12.5px;overflow-wrap:anywhere}.km em{color:var(--mute);font-style:normal}
.key p{margin:4px 0 0;color:var(--ink);font-size:15.5px;max-width:80ch}
.key p.see{font-size:14px;color:var(--mute)}
.bd{font-size:11px;font-weight:700;border-radius:999px;padding:1px 8px;letter-spacing:.02em}
.bd.req{background:color-mix(in srgb,var(--amber) 22%,transparent);color:light-dark(#8a4b00,#ffc37f)}.bd.dep{background:var(--soft);color:var(--mute)}
.bd.live{background:color-mix(in srgb,var(--green) 16%,transparent);color:var(--green)}
.variant{border-left:3px solid var(--line);padding-left:16px;margin:22px 0}.variant h3{font-size:16px;margin:0 0 6px}.variant h3 code{background:none;border:0;font-size:15px;color:var(--indigo)}
.no{color:var(--mute)}
.pn{display:grid;grid-template-columns:1fr 1fr;gap:14px;margin-top:56px}
.pn a{border:1px solid var(--line);border-radius:12px;padding:14px 18px;text-decoration:none;color:var(--ink);font-weight:600;display:flex;flex-direction:column;gap:2px}
.pn a:hover{border-color:var(--indigo)}.pn small{color:var(--mute);font-weight:400;font-size:13px}.pn a.nx{grid-column:2;text-align:right}
.gen{color:var(--mute);font-size:13.5px;margin-top:22px}
.toch{font-size:12px;letter-spacing:.09em;text-transform:uppercase;color:var(--mute);font-weight:700;margin:0 0 8px}
.toc{display:flex;flex-direction:column;border-left:1px solid var(--line)}
.toc a{text-decoration:none;color:var(--mute);font-size:13.5px;padding:3px 0 3px 12px;margin-left:-1px;border-left:2px solid transparent;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.toc a.t1{color:var(--ink);font-weight:600;margin-top:6px}.toc a.t2{font:12.5px "JetBrains Mono",monospace;padding-left:22px}
.toc a code{font-size:12px;background:none;border:0;padding:0}
.toc a:hover{color:var(--indigo)}.toc a.on{color:var(--indigo);border-left-color:var(--indigo)}
.tw{overflow-x:auto;border:1px solid var(--line);border-radius:12px}
.tw table{border-collapse:collapse;width:100%;font-size:15px}.tw th{text-align:left;font-size:12px;text-transform:uppercase;letter-spacing:.06em;color:var(--mute);background:var(--soft);padding:10px 14px}
.tw td{padding:10px 14px;border-top:1px solid var(--line);vertical-align:top}.tw td:first-child{white-space:nowrap}
.steps{list-style:none;counter-reset:s;padding:0;margin:8px 0;display:grid;gap:10px}
.steps li{counter-increment:s;display:grid;grid-template-columns:32px minmax(0,1fr);gap:2px 12px;align-items:baseline}
.steps li::before{content:counter(s);grid-row:span 2;width:28px;height:28px;border-radius:50%;background:var(--indigo);color:#fff;font-weight:800;font-size:14px;display:grid;place-items:center}
.steps b{font-weight:700}.steps span{color:var(--mute);grid-column:2}
.gh{font-size:13px;letter-spacing:.09em;text-transform:uppercase;color:var(--mute);margin:26px 0 10px}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:12px}
.card{border:1px solid var(--line);border-radius:14px;padding:16px 18px;text-decoration:none;color:var(--ink);display:flex;flex-direction:column;gap:4px;background:var(--card);transition:border-color .15s,transform .15s}
.card:hover{border-color:var(--indigo);transform:translateY(-1px)}
.card b{font-size:17px}.card code{font-size:12.5px;color:var(--indigo)}.card span{color:var(--mute);font-size:14.5px;flex:1}.card small{color:var(--mute);font-size:12.5px}
.sdlg{position:fixed;inset:0;z-index:50;background:#0a0c1980;backdrop-filter:blur(2px);display:flex;justify-content:center;align-items:flex-start;padding:10vh 16px}
.sbox{width:min(680px,100%);background:var(--bg);border:1px solid var(--line);border-radius:16px;box-shadow:0 30px 80px #0006;overflow:hidden}
.sin{display:flex;align-items:center;gap:10px;padding:12px 16px;border-bottom:1px solid var(--line);color:var(--mute)}
.sin input::-webkit-search-cancel-button{display:none}.sin input{flex:1;border:0;outline:0;background:none;font:17px Figtree,sans-serif;color:var(--ink);min-height:36px}
#sres{list-style:none;margin:0;padding:6px;max-height:min(60vh,520px);overflow-y:auto}
#sres li a{display:block;padding:10px 12px;border-radius:10px;text-decoration:none;color:var(--ink)}
#sres li a b{font:600 14.5px "JetBrains Mono",monospace}#sres li a b mark{background:color-mix(in srgb,var(--amber) 35%,transparent);color:inherit;border-radius:3px}
#sres li a small{color:var(--indigo);font-size:12.5px;margin-left:8px}#sres li a span{display:block;color:var(--mute);font-size:13.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#sres li[aria-selected=true] a{background:var(--indigo-s)}
#sres .none{padding:22px;text-align:center;color:var(--mute)}
.shint{margin:0;padding:8px 16px;border-top:1px solid var(--line);font-size:12.5px;color:var(--mute);display:flex;gap:6px;align-items:center}
@media (max-width:1180px){.wrap.docs{grid-template-columns:240px minmax(0,1fr)}.side-r{display:none}}
@media (max-width:860px){.wrap.docs{grid-template-columns:minmax(0,1fr);gap:0}
 .side-l{position:static;max-height:none;padding:16px 0 0;overflow:visible}
 .mtoggle{display:flex;width:100%;justify-content:space-between;align-items:center;border:1px solid var(--line);background:var(--card);color:var(--ink);border-radius:10px;padding:11px 14px;font:600 15px Figtree,sans-serif;cursor:pointer}
 .mtoggle::after{content:"";width:8px;height:8px;border-right:2px solid currentColor;border-bottom:2px solid currentColor;transform:rotate(45deg);margin-top:-4px}
 .mtoggle[aria-expanded=true]::after{transform:rotate(225deg);margin-top:4px}
 #sidel-in{display:none;padding-top:12px}.side-l.open #sidel-in{display:block}
 .doc{padding-top:18px}.pn{grid-template-columns:minmax(0,1fr)}.pn a.nx{grid-column:1}}
"""

DOCS_JS = r"""
{
const $ = s => document.querySelector(s), $$ = s => [...document.querySelectorAll(s)];
/* old single-page links (configuration.html#s-broker-...) open the section's own page */
if (window.CFG_BASE === 'config/' && /^#s-[a-z_]+/.test(location.hash)) location.replace('config/' + location.hash.slice(3).split('-')[0] + '.html' + location.hash);
/* copy buttons and key links */
$$('.code .copy').forEach(b => b.onclick = async () => { const t = b.closest('.code').querySelector('pre').textContent; try { await navigator.clipboard.writeText(t); b.textContent = 'Copied'; } catch { b.textContent = 'Select and copy'; } setTimeout(() => b.textContent = 'Copy', 1600); });
$$('.cl').forEach(b => b.onclick = async () => { const u = location.href.split('#')[0] + '#' + b.dataset.link; history.replaceState(null, '', '#' + b.dataset.link); try { await navigator.clipboard.writeText(u); b.textContent = '✓'; } catch {} setTimeout(() => b.textContent = '#', 1400); });
/* phone menu */
const ml = $('.mtoggle'); ml.onclick = () => { const o = !$('#sidel').classList.contains('open'); $('#sidel').classList.toggle('open', o); ml.setAttribute('aria-expanded', String(o)); };
/* "On this page": highlight the heading or key being read, and keep it in view */
const toc = $$('.toc a'), targets = toc.map(a => document.getElementById(a.getAttribute('href').slice(1))).filter(Boolean);
const subs = $$('.dnav a.sub');
const spy = () => {
  let cur = targets[0]; for (const t of targets) { if (t.getBoundingClientRect().top < 140) cur = t; else break; }
  toc.forEach(a => a.classList.toggle('on', cur && a.getAttribute('href') === '#' + cur.id));
  const on = toc.find(a => a.classList.contains('on')); if (on) { const box = on.closest('.side-r'), r = on.getBoundingClientRect(), b = box.getBoundingClientRect(); if (r.top < b.top + 40 || r.bottom > b.bottom - 40) box.scrollTop += r.top - b.top - b.height / 2; }
  const grp = cur && (cur.closest('section') || cur); subs.forEach(a => a.classList.toggle('cur', grp && a.getAttribute('href') === '#' + grp.id));
};
addEventListener('scroll', () => requestAnimationFrame(spy), {passive: true}); spy();
/* search across every configuration page */
const IDX = window.CFG_INDEX, BASE = window.CFG_BASE, dlg = $('#sdlg'), q = $('#sq'), list = $('#sres');
let hits = [], sel = 0, last = null;
const escH = s => s.replace(/[&<>"]/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]));
const mark = (s, v) => { const i = s.toLowerCase().indexOf(v); return i < 0 ? escH(s) : escH(s.slice(0, i)) + '<mark>' + escH(s.slice(i, i + v.length)) + '</mark>' + escH(s.slice(i + v.length)); };
const run = () => {
  const v = q.value.trim().toLowerCase();
  hits = !v ? IDX.filter(x => !x.k.includes('.') || x.k.startsWith('[')).slice(0, 20) : IDX.map(x => { const k = x.k.toLowerCase(), last = k.split('.').pop(); const s = last === v ? 0 : last.startsWith(v) ? 1 : k.includes(v) ? 2 : x.d.toLowerCase().includes(v) ? 3 : 9; return [s, x]; }).filter(([s]) => s < 9).sort((a, b) => a[0] - b[0] || a[1].k.length - b[1].k.length).slice(0, 40).map(([, x]) => x);
  sel = 0;
  list.innerHTML = hits.length ? hits.map((x, i) => `<li role="option" aria-selected="${!i}"><a href="${BASE + x.u}"><b>${mark(x.k, v)}</b><small>${escH(x.t)}</small><span>${escH(x.d)}</span></a></li>`).join('') : '<li class="none">No setting matches.</li>';
};
const move = d => { const li = $$('#sres li[role=option]'); if (!li.length) return; sel = (sel + d + li.length) % li.length; li.forEach((l, i) => l.setAttribute('aria-selected', String(i === sel))); li[sel].scrollIntoView({block: 'nearest'}); };
const open = () => { last = document.activeElement; dlg.hidden = false; document.body.style.overflow = 'hidden'; q.value = ''; run(); q.focus(); };
const close = () => { dlg.hidden = true; document.body.style.overflow = ''; if (last) last.focus(); };
$$('[data-search]').forEach(b => b.onclick = open);
q.oninput = run;
q.onkeydown = e => { if (e.key === 'ArrowDown') { e.preventDefault(); move(1); } else if (e.key === 'ArrowUp') { e.preventDefault(); move(-1); } else if (e.key === 'Enter') { const a = $$('#sres li[role=option] a')[sel]; if (a) { e.preventDefault(); close(); location.href = a.href; } } };
list.addEventListener('click', e => { if (e.target.closest('a')) close(); });
dlg.addEventListener('click', e => { if (e.target === dlg) close(); });
addEventListener('keydown', e => {
  if (e.key === 'Escape' && !dlg.hidden) { close(); return; }
  const typing = /INPUT|TEXTAREA|SELECT/.test(document.activeElement.tagName);
  if ((e.key === 'k' && (e.metaKey || e.ctrlKey)) || (e.key === '/' && !typing)) { e.preventDefault(); dlg.hidden ? open() : close(); }
});
/* flash the key opened from a link */
const flash = () => { const t = location.hash && document.getElementById(location.hash.slice(1)); if (t && t.classList.contains('key')) { t.classList.add('hit'); setTimeout(() => t.classList.remove('hit'), 1800); } };
addEventListener('hashchange', flash); flash();
}
"""


def validate(files):
    """Check TOML files against the schema (needs `pip install jsonschema`)."""
    import tomllib
    import jsonschema

    v = jsonschema.Draft202012Validator(schema)
    bad = 0
    for f in files:
        errs = list(v.iter_errors(tomllib.loads(Path(f).read_text())))
        for e in errs[:5]:
            print(f"{f}: {'.'.join(map(str, e.path)) or '(root)'}: {e.message}")
        bad += bool(errs)
        if not errs:
            print(f"{f}: ok")
    sys.exit(1 if bad else 0)


def main():
    if "--validate" in sys.argv:
        validate(sys.argv[sys.argv.index("--validate") + 1:])
    outs = {OUT_MD: render_md(), **{ROOT / "website" / k: v for k, v in render_site().items()}}
    if "--check" in sys.argv:
        stale = [str(p.relative_to(ROOT)) for p, c in outs.items() if not p.exists() or p.read_text() != c]
        extra = [str(p.relative_to(ROOT)) for p in (ROOT / "website" / "config").glob("*.html") if p not in outs]
        if stale or extra:
            sys.exit("out of date: " + ", ".join(stale + extra) + "\nrun: indimqd --print-schema > schemas/indimq.schema.json && python3 website/gen-config.py")
        return
    for p in (ROOT / "website" / "config").glob("*.html"):
        if p not in outs:
            p.unlink()
    for p, c in outs.items():
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(c)
    print(f"wrote {OUT_MD.relative_to(ROOT)}, website/configuration.html and {len(outs) - 2} section pages in website/config/")

if __name__ == "__main__":
    main()
