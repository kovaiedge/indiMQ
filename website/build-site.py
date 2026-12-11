#!/usr/bin/env python3
"""Copy the shared header, footer, CSS and script (website/partials/) into
every hand-written website page. configuration.html is refreshed by
gen-config.py. Usage: build-site.py [--check]"""
import sys
sys.dont_write_bytecode = True
from sitekit import HERE, apply

PAGES = {"index.html": "", "api/index.html": "../"}

stale = []
for page, root in PAGES.items():
    p = HERE / page
    old = p.read_text()
    new = apply(old, root)
    if new != old:
        if "--check" in sys.argv:
            stale.append(page)
        else:
            p.write_text(new)
            print("updated", page)
if stale:
    sys.exit("out of date: " + ", ".join(stale) + " (run website/build-site.py)")
