#!/usr/bin/env python3
"""
Crawler for nacionale.com via its public Strapi v5 API.

The site is a JS front end that pulls everything from
    https://api-nacionale.kabineti.net/api/articles
so we skip the HTML entirely and read the JSON API directly.

"""
from __future__ import annotations

import argparse
import json
import logging
import os
import random
import sys
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Iterator
import truststore
truststore.inject_into_ssl()

import requests

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

API_BASE = "https://api-nacionale.kabineti.net/api"
SITE_BASE = "https://www.nacionale.com"
SITEMAP_URL = f"{SITE_BASE}/sitemap.xml"
LOCALES = ("sq", "en", "de")
PAGE_SIZE = 100  # Strapi's default maxLimit; larger values get capped to 100

# Only the columns we actually use. Keeps responses ~10x smaller than populate=*.
ARTICLE_FIELDS = [
    "id", "documentId", "title", "slug", "excerpt", "content", "preTitle",
    "breaking", "featured", "priority", "readTime", "viewCount",
    "createdAt", "updatedAt", "publishedAt", "locale",
]
POPULATE = {
    "categories": ["Name", "slug"],
    "topics": ["title", "slug"],
    "coverImage": ["url", "width", "height", "alternativeText", "caption"],
}

log = logging.getLogger("nacionale")


# --------------------------------------------------------------------------- HTTP

class Api:
    def __init__(self, base: str = API_BASE, delay: float = 0.5, timeout: float = 30):
        self.base = base.rstrip("/")
        self.delay = delay
        self.timeout = timeout
        self.s = requests.Session()
        retry = Retry(
            total=6, backoff_factor=1.5, respect_retry_after_header=True,
            status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET",),
        )
        self.s.mount("https://", HTTPAdapter(max_retries=retry))
        self.s.mount("http://", HTTPAdapter(max_retries=retry))
        self.s.headers.update({
            "User-Agent": "nacionale-crawler/1.0 (+contact: you@example.com)",
            "Accept": "application/json",
        })
        self._last = 0.0

    def get(self, path: str, params: list[tuple[str, str]]) -> dict:
        wait = self.delay - (time.monotonic() - self._last)
        if wait > 0:
            time.sleep(wait + random.uniform(0, self.delay * 0.3))
        r = self.s.get(f"{self.base}/{path.lstrip('/')}", params=params, timeout=self.timeout)
        self._last = time.monotonic()
        if r.status_code == 400:  # Strapi explains bad filters/fields in the body
            raise RuntimeError(f"400 from API: {r.text[:500]}")
        r.raise_for_status()
        return r.json()


def base_params(locale: str, light: bool = True) -> list[tuple[str, str]]:
    """Strapi query string as a list of tuples (requests encodes the brackets)."""
    p: list[tuple[str, str]] = [("locale", locale), ("status", "published")]
    if light:
        p += [(f"fields[{i}]", f) for i, f in enumerate(ARTICLE_FIELDS)]
        for rel, fields in POPULATE.items():
            p += [(f"populate[{rel}][fields][{i}]", f) for i, f in enumerate(fields)]
    else:
        p.append(("populate", "*"))
    return p


# ------------------------------------------------------------------- parsing

def blocks_to_text(blocks: Any) -> str:
    """Flatten Strapi 'blocks' rich text (paragraph/heading/list/quote/...) to plain text."""
    if not blocks:
        return ""
    if isinstance(blocks, str):  # some older items may be markdown/HTML strings
        return blocks

    def inline(nodes: list) -> str:
        out = []
        for n in nodes or []:
            if n.get("type") == "text":
                out.append(n.get("text", ""))
            else:  # link, etc.
                out.append(inline(n.get("children", [])))
        return "".join(out)

    def block(b: dict) -> str:
        t = b.get("type")
        if t == "list":
            ordered = b.get("format") == "ordered"
            return "\n".join(
                (f"{i + 1}. " if ordered else "- ") + inline(it.get("children", []))
                for i, it in enumerate(b.get("children", []))
            )
        if t == "image":
            img = b.get("image") or {}
            return f"[image: {img.get('alternativeText') or img.get('url', '')}]"
        text = inline(b.get("children", []))
        if t == "heading":
            return "#" * int(b.get("level", 2)) + " " + text
        if t == "quote":
            return "> " + text
        return text

    return "\n\n".join(s for s in (block(b) for b in blocks) if s.strip())


def normalise(a: dict) -> dict:
    cover = a.get("coverImage") or {}
    return {
        "document_id": a["documentId"],
        "id": a["id"],
        "locale": a.get("locale"),
        "title": a.get("title"),
        "pre_title": a.get("preTitle"),
        "slug": a.get("slug"),
        "url": f"{SITE_BASE}/{a.get('locale')}/articles/{a.get('slug')}",
        "excerpt": a.get("excerpt"),
        "text": blocks_to_text(a.get("content")),
        "breaking": bool(a.get("breaking")),
        "featured": bool(a.get("featured")),
        "priority": a.get("priority"),
        "categories": [c.get("Name") for c in a.get("categories") or []],
        "category_slugs": [c.get("slug") for c in a.get("categories") or []],
        "topics": [t.get("title") for t in a.get("topics") or []],
        "cover_image": cover.get("url"),
        "published_at": a.get("publishedAt"),
        "updated_at": a.get("updatedAt"),
        "created_at": a.get("createdAt"),
        "raw": a,
    }


# ------------------------------------------------------------------- storage (MongoDB)

def _dt(s: str | None) -> datetime | None:
    """Strapi ISO string -> timezone-aware datetime (stored as a real BSON Date)."""
    return datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


def _iso(d: datetime | None) -> str | None:
    """datetime -> the exact ISO format Strapi filters expect."""
    if d is None:
        return None
    if d.tzinfo is None:  # pymongo returns naive UTC datetimes by default
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{d.microsecond // 1000:03d}Z"


class Store:
    """
    One document per (article, language) in `articles`, keyed _id = "<documentId>:<locale>".
    Crawl cursors live in `crawl_state`, so a crash or Ctrl-C can resume.
    """

    def __init__(self, uri: str = "mongodb://localhost:27017", db: str = "nacionale", client=None):
        if client is None:
            from pymongo import MongoClient
            client = MongoClient(uri, tz_aware=True)
        self.client = client
        self.db = client[db]
        self.col = self.db["articles"]
        self.state = self.db["crawl_state"]
        self.col.create_index([("locale", 1), ("published_at", -1)])
        self.col.create_index([("locale", 1), ("updated_at", -1)])
        self.col.create_index([("locale", 1), ("slug", 1)])
        self.col.create_index([("categories", 1)])
        self.col.create_index([("breaking", 1), ("published_at", -1)])

    def upsert(self, rows: Iterable[dict]) -> int:
        """Insert new articles, overwrite changed ones. Returns how many were brand new."""
        from pymongo import UpdateOne
        now = datetime.now(timezone.utc)
        ops = []
        for r in rows:
            doc = dict(r)
            for k in ("published_at", "updated_at", "created_at"):
                doc[k] = _dt(doc[k])
            doc["fetched_at"] = now
            ops.append(UpdateOne(
                {"_id": f"{doc['document_id']}:{doc['locale']}"},
                {"$set": doc, "$setOnInsert": {"first_seen_at": now}},
                upsert=True,
            ))
        if not ops:
            return 0
        res = self.col.bulk_write(ops, ordered=False)
        return res.upserted_count

    def get_state(self, key: str) -> str | None:
        d = self.state.find_one({"_id": key})
        return d["value"] if d else None

    def set_state(self, key: str, value: str | None) -> None:
        if value is None:
            self.state.delete_one({"_id": key})
        else:
            self.state.update_one({"_id": key}, {"$set": {"value": value}}, upsert=True)

    def max_col(self, locale: str, col: str) -> str | None:
        d = self.col.find_one({"locale": locale}, {col: 1}, sort=[(col, -1)])
        return _iso(d[col]) if d and d.get(col) else None

    def count(self, locale: str) -> int:
        return self.col.count_documents({"locale": locale})

    def existing_slugs(self, locale: str) -> set[str]:
        return set(self.col.distinct("slug", {"locale": locale}))


# ------------------------------------------------------------------- crawls

def backfill(api: Api, store: Store, locale: str, limit: int | None = None,
             breaking_only: bool = False, restart: bool = False) -> int:
    """
    Keyset pagination: always request page 1 of `publishedAt <= cursor`, sorted desc,
    then move the cursor to the oldest timestamp seen. Offset paging (page=1543...)
    would skip/duplicate items whenever new articles are published mid-crawl.
    """
    key = f"backfill_cursor:{locale}:{int(breaking_only)}"
    if restart:
        store.set_state(key, None)
    cursor = store.get_state(key)
    seen_at_cursor: set[int] = set()
    page, total = 1, 0
    log.info("[%s] backfill start, cursor=%s", locale, cursor or "(newest)")

    while True:
        p = base_params(locale) + [
            ("sort[0]", "publishedAt:desc"), ("sort[1]", "id:desc"),
            ("pagination[page]", str(page)), ("pagination[pageSize]", str(PAGE_SIZE)),
            ("pagination[withCount]", "false"),
        ]
        if cursor:
            p.append(("filters[publishedAt][$lte]", cursor))
        if breaking_only:
            p.append(("filters[breaking][$eq]", "true"))

        items = api.get("articles", p).get("data", [])
        fresh = [a for a in items if a["id"] not in seen_at_cursor]
        if fresh:
            store.upsert(normalise(a) for a in fresh)
            total += len(fresh)

        if len(items) < PAGE_SIZE:
            store.set_state(key, None)  # reached the oldest article; next run starts over
            log.info("[%s] backfill complete, %d stored this run", locale, total)
            return total

        oldest = min(a["publishedAt"] for a in items)
        if oldest == cursor:  # an entire page shares one timestamp: step pages instead
            seen_at_cursor |= {a["id"] for a in items}
            page += 1
        else:
            cursor, page = oldest, 1
            seen_at_cursor = {a["id"] for a in items if a["publishedAt"] == oldest}
            store.set_state(key, cursor)

        log.info("[%s] +%d (total %d), cursor=%s", locale, len(fresh), total, cursor)
        if limit and total >= limit:
            log.info("[%s] limit reached; resume later from cursor %s", locale, cursor)
            return total


def incremental(api: Api, store: Store, locale: str, breaking_only: bool = False,
                overlap_s: int = 120) -> int:
    """New + edited articles since the newest updatedAt we have (minus a small overlap)."""
    since = store.max_col(locale, "updated_at")
    if not since:
        log.info("[%s] empty DB: fetching the latest %d articles first", locale, PAGE_SIZE)
        return backfill(api, store, locale, limit=PAGE_SIZE, breaking_only=breaking_only)

    t = datetime.fromisoformat(since.replace("Z", "+00:00")) - timedelta(seconds=overlap_s)
    since_iso = t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")

    page, total, new = 1, 0, 0
    while True:
        p = base_params(locale) + [
            ("filters[updatedAt][$gte]", since_iso),
            ("sort[0]", "updatedAt:asc"), ("sort[1]", "id:asc"),
            ("pagination[page]", str(page)), ("pagination[pageSize]", str(PAGE_SIZE)),
        ]
        if breaking_only:
            p.append(("filters[breaking][$eq]", "true"))
        res = api.get("articles", p)
        items = res.get("data", [])
        new += store.upsert(normalise(a) for a in items)
        total += len(items)
        pg = res.get("meta", {}).get("pagination", {})
        if not items or page >= pg.get("pageCount", page):
            break
        page += 1
    if new:
        log.info("[%s] %d NEW article(s), %d changed/rechecked since %s", locale, new, total - new, since_iso)
    else:
        log.info("[%s] no new articles (%d rechecked) since %s", locale, total, since_iso)
    return new


def watch(api: Api, store: Store, locales: list[str], interval: int, breaking_only: bool) -> None:
    while True:
        for loc in locales:
            try:
                incremental(api, store, loc, breaking_only)
            except Exception as e:  # keep the loop alive through transient failures
                log.warning("[%s] poll failed: %s", loc, e)
        time.sleep(interval)


# ------------------------------------------------------------------- sitemap

NS = "{http://www.sitemaps.org/schemas/sitemap/0.9}"


def iter_sitemap(api: Api, url: str = SITEMAP_URL, depth: int = 0) -> Iterator[tuple[str, str | None]]:
    """Yields (loc, lastmod); follows <sitemapindex> children."""
    r = api.s.get(url, timeout=api.timeout, headers={"Accept": "application/xml"})
    r.raise_for_status()
    root = ET.fromstring(r.content)
    if root.tag == f"{NS}sitemapindex" and depth < 3:
        for sm in root.iter(f"{NS}sitemap"):
            yield from iter_sitemap(api, sm.findtext(f"{NS}loc").strip(), depth + 1)
        return
    for u in root.iter(f"{NS}url"):
        yield u.findtext(f"{NS}loc").strip(), u.findtext(f"{NS}lastmod")


def sitemap_check(api: Api, store: Store, locale: str, fetch_missing: bool) -> list[str]:
    prefix = f"{SITE_BASE}/{locale}/articles/"
    slugs = [loc[len(prefix):] for loc, _ in iter_sitemap(api) if loc.startswith(prefix)]
    have = store.existing_slugs(locale)
    missing = [s for s in slugs if s not in have]
    log.info("[%s] sitemap: %d article URLs, %d missing from DB", locale, len(slugs), len(missing))
    if fetch_missing:
        for i in range(0, len(missing), 25):  # batch with $in to save requests
            batch = missing[i:i + 25]
            p = base_params(locale) + [("pagination[pageSize]", str(PAGE_SIZE))]
            p += [(f"filters[slug][$in][{j}]", s) for j, s in enumerate(batch)]
            store.upsert(normalise(a) for a in api.get("articles", p).get("data", []))
    return missing


def export_jsonl(store: Store, locale: str, out: str) -> int:
    n = 0
    with open(out, "w", encoding="utf-8") as f:
        for d in store.col.find({"locale": locale}, {"raw": 0}).sort("published_at", -1):
            f.write(json.dumps(d, ensure_ascii=False, default=lambda o: _iso(o) if isinstance(o, datetime) else str(o)) + "\n")
            n += 1
    return n


# ------------------------------------------------------------------- CLI

def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", nargs="?", default="incremental",
                    choices=["backfill", "incremental", "watch", "sitemap", "export"])
    ap.add_argument("--locale", nargs="+", default=["sq"], choices=LOCALES)
    ap.add_argument("--mongo", default=os.environ.get("MONGO_URI", "mongodb://localhost:27017"),
                    help="MongoDB connection string (or set MONGO_URI)")
    ap.add_argument("--db", default="nacionale", help="MongoDB database name")
    ap.add_argument("--api", default=API_BASE)
    ap.add_argument("--delay", type=float, default=0.5, help="seconds between requests")
    ap.add_argument("--limit", type=int, help="backfill: stop after N articles (resumable)")
    ap.add_argument("--restart", action="store_true", help="backfill: ignore saved cursor")
    ap.add_argument("--breaking-only", action="store_true")
    ap.add_argument("--interval", type=int, default=60, help="watch: poll seconds")
    ap.add_argument("--fetch-missing", action="store_true", help="sitemap: fetch missing via API")
    ap.add_argument("--out", help="export: output .jsonl path")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    api, store = Api(a.api, delay=a.delay), Store(a.mongo, a.db)

    try:
        if a.mode == "watch":
            watch(api, store, a.locale, a.interval, a.breaking_only)
        for loc in a.locale:
            if a.mode == "backfill":
                backfill(api, store, loc, a.limit, a.breaking_only, a.restart)
            elif a.mode == "incremental":
                incremental(api, store, loc, a.breaking_only)
            elif a.mode == "sitemap":
                sitemap_check(api, store, loc, a.fetch_missing)
            elif a.mode == "export":
                n = export_jsonl(store, loc, a.out or f"nacionale_{loc}.jsonl")
                log.info("[%s] exported %d rows", loc, n)
            log.info("[%s] DB now holds %d articles", loc, store.count(loc))
    except KeyboardInterrupt:
        log.info("interrupted; progress is saved, rerun the same command to resume")
        sys.exit(130)


if __name__ == "__main__":
    main()