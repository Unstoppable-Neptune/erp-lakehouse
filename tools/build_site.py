"""Build the GitHub Pages article: site/article.md -> site/index.html (Mermaid + highlighted code).

Usage: python tools/build_site.py --repo owner/name
The same article.md (front matter included) can be pasted into dev.to / Hashnode; Medium takes the HTML.
"""
from __future__ import annotations

import argparse
import html
import re
from pathlib import Path

import markdown

ROOT = Path(__file__).resolve().parents[1]
SITE = ROOT / "site"

PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<meta name="claude:search" content="Long-form technical article about building an ERP data lakehouse on Databricks and S3 Delta: tiered Spark ingestion, a Kimball star schema for three warehouses, Lakeflow declarative pipelines and testing. Reads like an engineering blog post with tables, Mermaid diagrams and code samples.">
<meta name="description" content="{description}">
<meta property="og:title" content="{title}">
<meta property="og:description" content="{description}">
<meta property="og:type" content="article">
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/highlight.js@11.10.0/styles/github.min.css">
<style>
  :root {{ --fg:#1f2328; --muted:#59636e; --line:#d1d9e0; --bg:#fff; --code:#f6f8fa; --accent:#0b5cad; }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; background:var(--bg); color:var(--fg);
         font:17px/1.65 -apple-system,BlinkMacSystemFont,"Segoe UI",Helvetica,Arial,sans-serif; }}
  header.top {{ border-bottom:1px solid var(--line); padding:12px 20px; font-size:14px; display:flex;
               justify-content:space-between; gap:12px; }}
  header.top a {{ color:var(--accent); text-decoration:none; }}
  main {{ max-width:860px; margin:0 auto; padding:24px 20px 80px; }}
  h1 {{ font-size:2.1rem; line-height:1.2; margin:0.6em 0 0.3em; }}
  h2 {{ font-size:1.45rem; margin-top:2.2em; padding-bottom:0.25em; border-bottom:1px solid var(--line); }}
  a {{ color:var(--accent); }}
  hr {{ border:0; border-top:1px solid var(--line); margin:2em 0; }}
  code {{ font:0.88em ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; background:var(--code);
         padding:0.1em 0.35em; border-radius:4px; }}
  pre {{ background:var(--code); border:1px solid var(--line); border-radius:8px; padding:14px 16px;
        overflow-x:auto; line-height:1.45; }}
  pre code {{ background:none; padding:0; font-size:0.84em; }}
  table {{ border-collapse:collapse; width:100%; margin:1.2em 0; font-size:0.9em; display:block; overflow-x:auto; }}
  th, td {{ border:1px solid var(--line); padding:7px 10px; text-align:left; vertical-align:top; }}
  th {{ background:var(--code); }}
  .mermaid {{ background:#fff; border:1px solid var(--line); border-radius:8px; padding:12px; margin:1.2em 0;
             text-align:center; overflow-x:auto; }}
  em {{ color:var(--muted); }}
  footer {{ color:var(--muted); font-size:14px; margin-top:3em; border-top:1px solid var(--line); padding-top:1em; }}
</style>
</head>
<body>
<header class="top"><span>Data engineering notes</span><a href="{repo_url}">Code on GitHub &rarr;</a></header>
<main>
{body}
<footer>Source, tests and generated SQL: <a href="{repo_url}">{repo}</a>.</footer>
</main>
<script src="https://cdn.jsdelivr.net/npm/highlight.js@11.10.0/lib/highlight.min.js"></script>
<script type="module">
  import mermaid from "https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.esm.min.mjs";
  mermaid.initialize({{ startOnLoad: true, theme: "neutral", securityLevel: "strict" }});
</script>
<script>document.querySelectorAll("pre code:not(.language-mermaid)").forEach(function (el) {{
  try {{ hljs.highlightElement(el); }} catch (e) {{}} }});</script>
</body>
</html>
"""


def front_matter(text: str) -> tuple[dict, str]:
    m = re.match(r"^---\n(.*?)\n---\n", text, re.S)
    if not m:
        return {}, text
    meta = {}
    for line in m.group(1).splitlines():
        k, _, v = line.partition(":")
        meta[k.strip()] = v.strip().strip('"')
    return meta, text[m.end():]


def render(repo: str) -> str:
    repo_url = f"https://github.com/{repo}"
    meta, body = front_matter((SITE / "article.md").read_text())
    body = body.replace("{{REPO_URL}}", repo_url).replace("{{REPO}}", repo)
    mermaid_blocks: list[str] = []

    def stash(m):
        mermaid_blocks.append(m.group(1))
        return f"\n\nMERMAIDBLOCK{len(mermaid_blocks) - 1}\n\n"

    body = re.sub(r"```mermaid\n(.*?)```", stash, body, flags=re.S)
    out = markdown.markdown(body, extensions=["fenced_code", "tables"])
    for i, src in enumerate(mermaid_blocks):
        out = out.replace(f"<p>MERMAIDBLOCK{i}</p>", f'<pre class="mermaid">{html.escape(src)}</pre>')
    return PAGE.format(title=html.escape(meta.get("title", "Article")),
                       description=html.escape(meta.get("description", "")),
                       body=out, repo=repo, repo_url=repo_url)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", required=True, help="owner/name of the GitHub repository")
    a = ap.parse_args()
    (SITE / "index.html").write_text(render(a.repo))
    print(f"wrote {SITE / 'index.html'}")
