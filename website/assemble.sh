#!/usr/bin/env bash
# Copy the project site into DEST, the root of the gh-pages branch: home page,
# configuration reference, REST API reference and the dashboard demo.
# Leaves everything else in DEST (the apt/ and rpm/ package repositories) alone.
# Run from the repository root: website/assemble.sh site
set -euo pipefail
dest=${1:?usage: website/assemble.sh DEST}
mkdir -p "$dest"
cp website/index.html website/configuration.html website/social.png "$dest/"
rm -rf "$dest/config" && cp -r website/config "$dest/config"
mkdir -p "$dest/api"
cp website/api/index.html crates/indimq-dashboard/src/openapi.json "$dest/api/"
gunzip -c crates/indimq-dashboard/assets/swagger-ui/swagger-ui-bundle.js.gz > "$dest/api/swagger-ui-bundle.js"
gunzip -c crates/indimq-dashboard/assets/swagger-ui/swagger-ui.css.gz > "$dest/api/swagger-ui.css"
{ printf "window.INDIMQ_OPENAPI = "; cat crates/indimq-dashboard/src/openapi.json; } > "$dest/api/openapi.js"
mkdir -p "$dest/schemas" && cp schemas/indimq.schema.json "$dest/schemas/"
mkdir -p "$dest/demo"
sed 's/const DEMO_FORCE = false;/const DEMO_FORCE = true;/' crates/indimq-dashboard/src/ui.html > "$dest/demo/index.html"
touch "$dest/.nojekyll"
