"""Build the compact PDF report from docs/report/0*.md (Markdown -> HTML -> PDF).

python scripts/build_report.py [--output docs/report/NASA_ETL_Report.pdf]

Needs the `markdown` package and Microsoft Edge or Google Chrome (headless PDF
printing); no LaTeX. Set BROWSER to a browser executable to override the search.
"""
import argparse
import html
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import markdown

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT/"docs"/"report"
BROWSERS = [r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            "microsoft-edge", "google-chrome", "chromium", "chromium-browser"]
CSS = """
@page { size: A4; margin: 16mm 15mm; }
body { font: 10pt/1.42 "Segoe UI", Arial, sans-serif; color: #1b1b1b; }
h1 { font-size: 17pt; margin: 16pt 0 6pt; break-after: avoid; border-bottom: 1.5pt solid #444; padding-bottom: 3pt; }
h2 { font-size: 12.5pt; margin: 14pt 0 4pt; break-after: avoid; }
table, pre { break-inside: avoid; }
h3 { font-size: 10.5pt; margin: 10pt 0 3pt; }
p, li { margin: 3pt 0; }
code { font: 8.8pt Consolas, monospace; background: #f1f1f1; padding: 0 2pt; border-radius: 2pt; }
pre { font: 8.4pt/1.35 Consolas, monospace; background: #f4f4f4; padding: 6pt; overflow-wrap: anywhere; white-space: pre-wrap; border-radius: 3pt; }
pre code { background: none; padding: 0; }
table { border-collapse: collapse; margin: 6pt 0; font-size: 8.8pt; width: 100%; }
th, td { border: 0.6pt solid #999; padding: 2.5pt 4pt; vertical-align: top; overflow-wrap: anywhere; }
th { background: #ececec; }
.cover { text-align: left; margin-bottom: 14pt; }
.cover h1 { font-size: 21pt; border: none; }
.cover p { margin: 2pt 0; }
"""


def find_browser():
    for candidate in [os.environ.get("BROWSER"), *BROWSERS]:
        if candidate and (Path(candidate).is_file() or shutil.which(candidate)):
            return candidate
    raise SystemExit("error: no Edge/Chrome found; set BROWSER to a browser executable")


def build_html():
    chapters = sorted(REPORT.glob("0[1-8]_*.md"))
    if len(chapters) != 8:
        raise SystemExit(f"error: expected sections 01-08 in {REPORT}, found {len(chapters)}")
    md = markdown.Markdown(extensions=["tables", "fenced_code", "sane_lists"])
    body = ["""<div class="cover"><h1>Multi-Pipeline ETL and Reporting for NASA Web Server Logs</h1>
<p>DAS 839 NoSQL Systems, end-semester project: MongoDB, Hadoop MapReduce, Apache Pig and Apache Hive
on the same workload, with PostgreSQL storage and a separate SQL reporter.</p>
<p>Shrey (controller, parsing, Pig) &middot; Abhinav (MongoDB, verification, experiments) &middot;
Vishal (MapReduce, Hive) &middot; Yashaswini (PostgreSQL, reporting)</p></div>"""]
    for path in chapters:
        md.reset()
        body.append(f'<section class="chapter">{md.convert(path.read_text(encoding="utf-8"))}</section>')
    return (f"<!doctype html><html><head><meta charset='utf-8'><title>NASA ETL Report</title>"
            f"<style>{CSS}</style></head><body>{''.join(body)}</body></html>")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", type=Path, default=REPORT/"NASA_ETL_Report.pdf")
    args = parser.parse_args()
    output = args.output.resolve()
    browser = find_browser()
    with tempfile.TemporaryDirectory() as folder:
        page = Path(folder)/"report.html"
        page.write_text(build_html(), encoding="utf-8")
        command = [browser, "--headless", "--disable-gpu", "--no-pdf-header-footer",
                   f"--user-data-dir={Path(folder)/'profile'}", f"--print-to-pdf={output}", page.as_uri()]
        done = subprocess.run(command, capture_output=True, text=True, timeout=180)
    if not output.is_file() or output.stat().st_size == 0:
        raise SystemExit(f"error: PDF was not written\n{html.unescape(done.stderr)[-500:]}")
    print(f"wrote {output} ({output.stat().st_size/1024:.0f} KiB)")


if __name__ == "__main__":
    sys.exit(main())
