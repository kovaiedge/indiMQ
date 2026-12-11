"""Shared chrome for every website page: base CSS, announcement bar, menu,
footer and menu/theme script, kept in website/partials/ and copied into each
page between marker comments. build-site.py refreshes the pages;
gen-config.py uses the same functions for the configuration reference."""
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
PART = HERE / "partials"
FONTS = ('<link rel="preconnect" href="https://fonts.googleapis.com">\n'
         '<link href="https://fonts.googleapis.com/css2?family=Figtree:wght@400;500;600;800&family=JetBrains+Mono:wght@400;600&display=swap" rel="stylesheet">')
THEME_BOOT = "<script>try{const t=localStorage.getItem('indimq.theme');if(t==='light'||t==='dark')document.documentElement.dataset.theme=t}catch(e){}</script>"


def part(name: str, root: str = "") -> str:
    return (PART / name).read_text().replace("{{ROOT}}", root).rstrip("\n")


def blocks(root: str = "") -> dict:
    """Marker name -> content for a page whose path is `root` levels below the site ('' or '../')."""
    return {
        "css": part("site.css"),
        "header": part("header.html", root),
        "footer": part("footer.html", root),
        "js": part("site.js"),
    }


MARK = {  # how each block is delimited in a page
    "css": ("/* site:css */\n", "\n/* /site:css */"),
    "header": ("<!-- site:header -->\n", "\n<!-- /site:header -->"),
    "footer": ("<!-- site:footer -->\n", "\n<!-- /site:footer -->"),
    "js": ("<script>/* site:js */\n", "\n/* /site:js */</script>"),
}


def wrap(name: str, root: str = "") -> str:
    a, b = MARK[name]
    return a + blocks(root)[name] + b


def apply(html: str, root: str = "") -> str:
    """Replace every marked block in `html` with the current partials."""
    for name, (a, b) in MARK.items():
        pat = re.compile(re.escape(a) + r".*?" + re.escape(b), re.S)
        if not pat.search(html):
            raise SystemExit(f"missing site:{name} block")
        html = pat.sub(lambda _: wrap(name, root), html, count=1)
    return html
