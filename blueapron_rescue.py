# blueapron_rescue.py
# Enumerate Blue Apron recipe PDFs from Wayback's index, verify which are still live,
# and download them. Requires: pip install aiohttp
#
# Usage (defaults are fine to start):
#   python blueapron_rescue.py --from-year 2014 --to-year 2025 --out blueapron_pdfs

import asyncio
import aiohttp
import argparse
import os
import re
import sys
import hashlib
from typing import List, Set, Tuple, Optional

CDX = "http://web.archive.org/cdx/search/cdx"

# Prefixes to crawl from Wayback (wildcard/prefix search handled by appending '*')
PREFIXES = [
    "media.blueapron.com/culinary/recipe/",  # .../recipe/<id>/recipe_card/<hash>.pdf (newer)
    "media.blueapron.com/recipes/",          # .../recipes/<id>/c_card_pdfs/.../*.pdf (older)
]

# Concurrency knobs
ENUM_CONCURRENCY = 2     # CDX queries are light; no need to hammer
VERIFY_CONCURRENCY = 40  # HEAD/GET checks
DL_CONCURRENCY = 12      # file downloads
TIMEOUT = aiohttp.ClientTimeout(total=60)

PDF_PATTERNS = (
    "/recipe_card/",   # newer path
    "/c_card_pdfs/",   # older path
)

def normalize_url(u: str) -> str:
    # Wayback may return http://, make it https:// to match current hosting
    if u.startswith("http://"):
        u = "https://" + u[len("http://"):]
    if not u.startswith("https://"):
        u = "https://" + u
    return u

def is_recipe_pdf(u: str) -> bool:
    return u.endswith(".pdf") and any(p in u for p in PDF_PATTERNS)

def safe_name(url: str) -> str:
    # Try to extract recipe id + hash or filename for nice names
    m = re.search(r"/recipe/(\d+)/recipe_card/([a-f0-9]{32})\.pdf", url)
    if m:
        rid, h = m.groups()
        return f"{rid}__{h}.pdf"
    m = re.search(r"/recipes/(\d+)/c_card_pdfs/.+?/([^/]+\.pdf)", url)
    if m:
        rid, fname = m.groups()
        return f"{rid}__{fname}"
    # Fallback: hash the URL
    h = hashlib.md5(url.encode("utf-8")).hexdigest()
    return f"unknown__{h}.pdf"

def cdx_params(prefix: str, start_year: int, end_year: int, resume_key: Optional[str]=None):
    # Use prefix search: url = "<prefix>*"
    params = {
        "url": prefix + "*",
        "output": "json",
        "fl": "original",
        "collapse": "urlkey",
        "from": str(start_year),
        "to": str(end_year),
        "showResumeKey": "true",
    }
    if resume_key:
        params["resumeKey"] = resume_key
    return params

async def cdx_list_prefix(session: aiohttp.ClientSession, prefix: str, start_year: int, end_year: int) -> List[str]:
    """Fetch *all* original URLs for a prefix using resumeKey pagination."""
    urls: List[str] = []
    resume_key: Optional[str] = None

    while True:
        params = cdx_params(prefix, start_year, end_year, resume_key)
        async with session.get(CDX, params=params, timeout=TIMEOUT) as r:
            if r.status == 400 and "matchType" in params:
                # (defensive) we don't send matchType, but keep a guard here
                params.pop("matchType", None)
            r.raise_for_status()
            data = await r.text()

        # The JSON output from CDX with showResumeKey=true can be a mixed stream:
        # multiple JSON arrays (rows) and a final line with the resume key in plain text.
        # Easiest path: split by lines, decode JSON rows, and detect the last line resume key.
        lines = [ln for ln in data.splitlines() if ln.strip()]
        new_resume: Optional[str] = None
        for i, ln in enumerate(lines):
            # Try to parse as JSON array row: ["original"]
            if ln.startswith('["'):
                try:
                    # minimal fast parse: expect ["<url>"]
                    start = ln.find('["') + 2
                    end = ln.rfind('"]')
                    if start >= 0 and end > start:
                        original = ln[start:end]
                        urls.append(original)
                    continue
                except Exception:
                    pass
            # Otherwise assume it might be the resume key (no quotes, not JSON)
            if i == len(lines) - 1 and not ln.startswith('['):
                new_resume = ln.strip()

        if new_resume and new_resume != resume_key:
            resume_key = new_resume
        else:
            break

    return urls

async def enumerate_all(start_year: int, end_year: int) -> Set[str]:
    """Enumerate candidate PDF URLs across all prefixes, filtered client-side."""
    out: Set[str] = set()
    async with aiohttp.ClientSession() as session:
        for prefix in PREFIXES:
            try:
                rows = await cdx_list_prefix(session, prefix, start_year, end_year)
                for u in rows:
                    u = normalize_url(u)
                    if is_recipe_pdf(u):
                        out.add(u)
            except Exception as e:
                print(f"[WARN] CDX failed for {prefix}: {e}", file=sys.stderr)
                continue
    return out

async def head_or_probe(session: aiohttp.ClientSession, url: str) -> bool:
    """HEAD check with GET(0 byte) fallback for servers that block HEAD."""
    try:
        async with session.head(url, allow_redirects=True, timeout=TIMEOUT) as r:
            if 200 <= r.status < 300:
                return True
            # Some hosts 403/405 on HEAD; try a tiny GET
    except Exception:
        pass
    try:
        headers = {"Range": "bytes=0-0"}
        async with session.get(url, headers=headers, allow_redirects=True, timeout=TIMEOUT) as r:
            return 200 <= r.status < 300
    except Exception:
        return False

async def verify_live(urls: List[str]) -> List[str]:
    """Return only the URLs that are live."""
    live: List[str] = []
    sem = asyncio.Semaphore(VERIFY_CONCURRENCY)
    async with aiohttp.ClientSession() as session:
        async def worker(u: str):
            async with sem:
                ok = await head_or_probe(session, u)
                if ok:
                    live.append(u)
                print(f"[VERIFY] {'OK ' if ok else 'BAD'} {u}", file=sys.stderr)

        await asyncio.gather(*(worker(u) for u in urls))
    live.sort()
    return live

async def download_file(session: aiohttp.ClientSession, url: str, path: str, retries: int = 3) -> bool:
    for attempt in range(retries):
        try:
            async with session.get(url, timeout=TIMEOUT) as r:
                if r.status == 200:
                    with open(path, "wb") as f:
                        while True:
                            chunk = await r.content.read(1 << 14)
                            if not chunk:
                                break
                            f.write(chunk)
                    return True
                elif 300 <= r.status < 400:
                    # Follow redirect manually if needed
                    loc = r.headers.get("Location")
                    if loc:
                        url = normalize_url(loc)
                        continue
                else:
                    return False
        except Exception:
            if attempt == retries - 1:
                return False
    return False

async def download_all(urls: List[str], outdir: str) -> None:
    os.makedirs(outdir, exist_ok=True)
    sem = asyncio.Semaphore(DL_CONCURRENCY)
    total = len(urls)
    done = 0
    async with aiohttp.ClientSession() as session:
        async def worker(u: str):
            nonlocal done
            fname = safe_name(u)
            path = os.path.join(outdir, fname)
            if os.path.exists(path) and os.path.getsize(path) > 0:
                done += 1
                print(f"[DL {done}/{total}] SKIP {fname}", file=sys.stderr)
                return
            async with sem:
                ok = await download_file(session, u, path)
                done += 1
                print(f"[DL {done}/{total}] {'OK  ' if ok else 'FAIL'} {fname}", file=sys.stderr)

        await asyncio.gather(*(worker(u) for u in urls))

async def main_async(args):
    print(f"[*] Enumerating from Wayback ({args.from_year}-{args.to_year})", file=sys.stderr)
    found = await enumerate_all(args.from_year, args.to_year)
    print(f"[*] Found {len(found)} candidate PDFs in archive index. Verifying live", file=sys.stderr)

    candidates = sorted(found)
    live = await verify_live(candidates)
    print(f"[*] {len(live)} URLs are live. Writing list to {args.list} ", file=sys.stderr)

    with open(args.list, "w", encoding="utf-8") as f:
        for u in live:
            f.write(u + "\n")

    if not live:
        print("[!] No live PDFs found. You can widen the year range.", file=sys.stderr)
        return

    print(f"[*] Downloading to {args.out} ", file=sys.stderr)
    await download_all(live, args.out)
    print("[*] Done.", file=sys.stderr)

def parse_args():
    p = argparse.ArgumentParser(description="Rescue Blue Apron recipe PDFs from Wayback index and download what's still live.")
    p.add_argument("--from-year", type=int, default=2014, dest="from_year", help="Start year (inclusive)")
    p.add_argument("--to-year", type=int, default=2025, dest="to_year", help="End year (inclusive)")
    p.add_argument("--out", type=str, default="blueapron_pdfs", help="Output directory for PDFs")
    p.add_argument("--list", type=str, default="ba_pdf_urls.txt", help="Where to write the list of live URLs")
    return p.parse_args()

if __name__ == "__main__":
    try:
        asyncio.run(main_async(parse_args()))
    except KeyboardInterrupt:
        print("\n[!] Interrupted.", file=sys.stderr)
