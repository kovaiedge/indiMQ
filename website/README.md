# IndiMQ website

`index.html` is the project site, `api/index.html` the REST API reference
(Swagger UI), and `configuration.html` plus `config/*.html` the configuration
reference: an overview page and one page per top-level section, with the
section's annotated example from `indimq.example.toml`, every key with its
type, default and allowed values, a menu, "On this page" and search across
all pages (`/` or Ctrl+K).

## Shared header, footer and styles

Every page carries the same announcement bar, menu, footer, base CSS and
menu/theme script. They live once in `partials/` (`header.html`,
`footer.html`, `site.css`, `site.js`) and are copied into each page between
`site:` marker comments, so the pages stay plain static files with no build
step at serve time. After editing a partial, run:

```bash
python3 website/build-site.py   # index.html and api/index.html
python3 website/gen-config.py   # configuration.html and config/
```

CI fails if a page is out of date. `{{ROOT}}` in a partial becomes the path
back to the site root (`../` for pages in `api/`).

## Pages

`index.html` is the home page. `website/assemble.sh` copies the site to the
root of the `gh-pages` branch, next to the APT and RPM repositories, and adds
`demo/index.html`, the dashboard UI in demo mode, from
`crates/indimq-dashboard/src/ui.html`. The Pages workflow (`pages.yml`) runs it
on every push to the default branch that touches the site, and the release
workflow runs it again with each release. In the repository's Settings >
Pages, the source must be "Deploy from a branch", branch `gh-pages`, folder
`/ (root)`.

`configuration.html` and `config/` are the configuration reference. Do not
edit them: they are generated, with `docs/configuration.md`, from the JSON Schema that indimqd
derives from its config structs and their doc comments:

```bash
cargo run -p indimqd -- --print-schema > schemas/indimq.schema.json
python3 website/gen-config.py
```

CI fails when either is out of date, and validates every example config
against the schema.

Preview locally: open `index.html` in a browser. For the demo link to work
locally, run:

```bash
mkdir -p demo && sed 's/const DEMO_FORCE = false;/const DEMO_FORCE = true;/' \
  ../crates/indimq-dashboard/src/ui.html > demo/index.html
```

Replace `kovaiedge` with your GitHub organisation before publishing.
