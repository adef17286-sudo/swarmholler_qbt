#!/usr/bin/env python3
"""Search available book databases by MD5 or name and use qBittorrent-nox.

Uses selective single-file download logic ported from tampermonkey.js:
  - Looks up torrents in qBittorrent by infohash (handles already-added torrents)
  - Adds new magnets paused, starts them to fetch metadata, pauses until file
    selection, deselects other files in chunks of 1000, then starts/resumes
  - Preserves the archive/.zip warning message before downloading

Interactive controls (TTY default; use --plain or --json to disable):
  Up/Down (or j/k)   Scroll results
  Enter              Download selected book to qBittorrent-nox
  s                  Seed a local file you already have via qBittorrent-nox
  /                  New search
  q / Esc            Quit

Examples:
    ./search_books.py "left hand of darkness"
    ./search_books.py 87b17fe29c0d2f1c49472cf3b218f9db
    ./search_books.py --md5 87b17fe29c0d2f1c49472cf3b218f9db
    ./search_books.py --seed ~/books/left-hand.epub
    ./search_books.py "darkness le guin" --format epub -n 25
    ./search_books.py --md5 87b17fe29c0d2f1c49472cf3b218f9db --json
    ./search_books.py "dune" --qb-url http://127.0.0.1:8080
"""

from __future__ import annotations

import argparse
import contextlib
import curses
import getpass
import hashlib
import http.cookiejar
import json
import os
import re
import shutil
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from time import monotonic
from typing import Callable

ROOT = Path(__file__).resolve().parent
BOOKS_TORRENTS_DB = ROOT / "books_torrents.db"
AA_FILES_DB = ROOT / "aa_files.db"
ZLIB3_DB = ROOT / "zlib3.db"
ZLIB3_FILES_DB = ROOT / "zlib3_files.db"
LIBGEN_DB = ROOT / "libgen.db"
TORRENTS_JSON = ROOT / "aa-index" / "torrents.json"
DEFAULT_QB_URL = os.environ.get("QB_URL", "http://127.0.0.1:8080")
DEFAULT_QB_USER = os.environ.get("QB_USER", "admin")

_MAGNET_CACHE: dict[str, str] | None = None


def _magnet_for(btih: str | None, name: str | None = None) -> str:
    global _MAGNET_CACHE
    if not btih:
        return ""
    h = btih.lower()
    if _MAGNET_CACHE is None:
        _MAGNET_CACHE = {}
        if TORRENTS_JSON.is_file():
            for entry in json.loads(TORRENTS_JSON.read_bytes()):
                eh = (entry.get("btih") or "").lower()
                ml = entry.get("magnet_link") or ""
                if eh and ml and eh not in _MAGNET_CACHE:
                    _MAGNET_CACHE[eh] = ml
    if h in _MAGNET_CACHE:
        return _MAGNET_CACHE[h]
    dn = f"&dn={urllib.parse.quote(name)}" if name else ""
    return f"magnet:?xt=urn:btih:{h}{dn}"


def _enrich_libgen(rows: list[dict]) -> list[dict]:
    from releases import libgen_release

    out = []
    for r in rows:
        mapped = libgen_release(r) or r
        btih = mapped.get("btih") or ""
        tname = mapped.get("name") or ""
        out.append(
            {
                "source": "libgen",
                "title": mapped.get("title") or "",
                "author": mapped.get("author") or "",
                "year": mapped.get("year") or "",
                "lang": mapped.get("lang") or "",
                "format": mapped.get("format") or "",
                "md5": (mapped.get("md5") or "").lower(),
                "torrent_location": mapped.get("md5") or mapped.get("source_id") or "",
                "torrent_name": tname,
                "btih": btih,
                "magnet": _magnet_for(btih, tname),
            }
        )
    return out


def _enrich_zlib3(rows: list[dict]) -> list[dict]:
    out = []
    for r in rows:
        btih = r.get("btih") or ""
        tname = r.get("name") or ""
        out.append(
            {
                "source": "zlib3",
                "title": r.get("title") or "",
                "author": r.get("author") or "",
                "year": r.get("year") or "",
                "lang": r.get("lang") or "",
                "format": r.get("format") or "",
                "md5": (r.get("md5") or "").lower(),
                "torrent_location": r.get("file_aacid") or r.get("record_id") or "",
                "torrent_name": tname,
                "btih": btih,
                "magnet": _magnet_for(btih, tname),
            }
        )
    return out


def _dedupe(rows: list[dict], limit: int) -> list[dict]:
    seen: dict[str, dict] = {}
    order: list[str] = []
    for r in rows:
        key = r.get("md5") or f"{r.get('source')}:{r.get('torrent_location')}:{r.get('title')}"
        if key not in seen:
            seen[key] = r
            order.append(key)
        elif not seen[key].get("btih") and r.get("btih"):
            seen[key] = r
    return [seen[k] for k in order][:limit]
MD5_RE = re.compile(r"^(?:md5:)?([0-9a-fA-F]{32})$")
TOKEN_RE = re.compile(r"[\w]+", re.UNICODE)
ARCHIVE_EXTS = {
    "zip",
    "fb2.zip",
    "tar",
    "tar.gz",
    "tgz",
    "tar.bz2",
    "tar.xz",
    "7z",
    "rar",
    "gz",
    "bz2",
    "xz",
}
ARCHIVE_WARNING = "⚠ WARNING:\nTHIS FILE IS BURIED INSIDE AN ARCHIVE"

BOOKS_TORRENTS_SELECT = """
    SELECT
        b.title,
        b.author,
        b.year,
        b.lang,
        b.format,
        b.md5,
        b.zlibrary_id AS torrent_location,
        t.name AS torrent_name,
        t.btih,
        t.magnet
"""

# ---------- Database search ----------


def _connect(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    deadline = monotonic() + 8.0
    conn.set_progress_handler(lambda: monotonic() > deadline, 10000)
    return conn


def _tokens(text: str) -> list[str]:
    return [t for t in TOKEN_RE.findall(text) if t]


def _fts_expr(text: str, mode: str, field: str | None = None) -> str:
    """Build a safe FTS5 MATCH expression for the requested looseness mode.

    - 'exact': exact whole words (AND, no prefix wildcard); filtered by substring
               in the SQL query so it works with detail=column FTS5 tables.
    - 'and':   all tokens must match; tokens >= 2 chars use prefix wildcard (*)
    - 'or':    any token >= 2 chars may match (BM25 ranks best matches first)
    """
    toks = _tokens(text)
    if not toks:
        return ""
    if mode == "exact":
        core = " AND ".join(toks)
    elif mode == "and":
        parts = [f"{t}*" if len(t) >= 2 else t for t in toks]
        core = " AND ".join(parts)
    elif mode == "or":
        parts = [f"{t}*" for t in toks if len(t) >= 2] or toks
        core = " OR ".join(parts)
    else:
        raise ValueError(f"Unknown mode: {mode}")
    return f"{field} : ({core})" if field else f"({core})"


def _has_fts(conn: sqlite3.Connection) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='books_fts'"
    ).fetchone()
    return row is not None


def _extra_filters(
    fmt: str | None = None, lang: str | None = None
) -> tuple[str, list[str]]:
    clauses: list[str] = []
    params: list[str] = []
    if fmt:
        clauses.append("lower(b.format) = ?")
        params.append(fmt.lower().lstrip("."))
    if lang:
        clauses.append("lower(b.lang) = ?")
        params.append(lang.lower())
    sql = (" AND " + " AND ".join(clauses)) if clauses else ""
    return sql, params


def _run_books_torrents_query(
    conn: sqlite3.Connection,
    expr: str,
    fmt: str | None,
    lang: str | None,
    limit: int,
    exact_phrase: str | None = None,
) -> list[dict]:
    extra_sql, extra_params = _extra_filters(fmt, lang)
    if exact_phrase:
        extra_sql += " AND (lower(b.title) LIKE ? OR lower(b.author) LIKE ?)"
        phrase = "%" + exact_phrase.lower() + "%"
        extra_params.extend([phrase, phrase])
    pool = max(limit * 20, 400)
    rows = conn.execute(
        BOOKS_TORRENTS_SELECT
        + f"""
        FROM (
            SELECT rowid, bm25(books_fts, 2.0, 1.0) AS score
            FROM books_fts
            WHERE books_fts MATCH ?
            ORDER BY score
            LIMIT ?
        ) hits
        JOIN books b ON b.id = hits.rowid
        JOIN torrents t ON t.id = b.torrent_id
        WHERE 1=1 {extra_sql}
        ORDER BY hits.score
        LIMIT ?
        """,
        [expr, pool, *extra_params, limit],
    ).fetchall()
    return [dict(row) for row in rows]


def is_archive(row: dict, matched_name: str | None = None) -> bool:
    fmt = (row.get("format") or "").strip().lower().lstrip(".")
    if fmt in ARCHIVE_EXTS or fmt.endswith(".zip"):
        return True
    if matched_name:
        low = matched_name.lower()
        if any(low.endswith("." + ext) for ext in ARCHIVE_EXTS):
            return True
    return False


def search_md5(
    md5: str,
    limit: int = 20,
) -> list[dict]:
    match = MD5_RE.fullmatch(md5.strip())
    if not match:
        raise ValueError(f"Expected a 32-character hex MD5, got: {md5!r}")
    digest = match.group(1).lower()
    results: list[dict] = []
    if AA_FILES_DB.is_file():
        with contextlib.closing(_connect(AA_FILES_DB)) as conn:
            rows = conn.execute(
                """
                SELECT
                    lower(hex(b.md5)) AS md5,
                    b.title,
                    b.author,
                    b.year,
                    b.lang,
                    b.format,
                    COALESCE(b.location, lower(hex(b.md5))) AS torrent_location,
                    t.name AS torrent_name,
                    t.btih,
                    t.magnet
                FROM books b
                LEFT JOIN torrents t ON t.id = b.torrent_id
                WHERE b.md5 = ?
                LIMIT ?
                """,
                (bytes.fromhex(digest), limit),
            ).fetchall()
        for r in rows:
            d = dict(r)
            d["source"] = "aa_files"
            results.append(d)
    if BOOKS_TORRENTS_DB.is_file():
        with contextlib.closing(_connect(BOOKS_TORRENTS_DB)) as conn:
            rows = conn.execute(
                BOOKS_TORRENTS_SELECT
                + """
                FROM books b
                JOIN torrents t ON t.id = b.torrent_id
                WHERE b.md5 = ?
                LIMIT ?
                """,
                (digest, limit),
            ).fetchall()
        for r in rows:
            d = dict(r)
            d["source"] = "books_torrents"
            results.append(d)
    if ZLIB3_DB.is_file():
        import zlib3

        results.extend(_enrich_zlib3(zlib3.search(digest, limit=limit)))
    if LIBGEN_DB.is_file():
        import libgen

        results.extend(_enrich_libgen(libgen.search(digest, limit=limit)))
    return _dedupe(results, limit)


def search_name(
    query: str = "",
    author: str = "",
    *,
    mode: str = "auto",
    fmt: str | None = None,
    lang: str | None = None,
    limit: int = 40,
) -> tuple[list[dict], str]:
    """Search books by name/author.

    Returns (results, mode_used).
    In 'auto' mode:
      1. Try prefix-AND matching (word order/case/diacritic insensitive).
      2. If nothing matched and there are >= 2 tokens, fall back to prefix-OR
         ranked by BM25 so typos/extra words still return the closest hits.
    """
    if not query.strip() and not author.strip():
        return [], "empty"

    hits: list[dict] = []
    mode_used = mode if mode in ("exact", "and", "or") else "and"

    if BOOKS_TORRENTS_DB.is_file():
        with contextlib.closing(_connect(BOOKS_TORRENTS_DB)) as conn:
            if not _has_fts(conn):
                raise RuntimeError(
                    "books_fts index is missing in books_torrents.db; rebuild it first."
                )

            def build_books_expr(search_mode: str) -> str:
                parts = []
                if query.strip():
                    p = _fts_expr(query, search_mode, field="title" if author.strip() else None)
                    if p:
                        parts.append(p)
                if author.strip():
                    p = _fts_expr(author, search_mode, field="author")
                    if p:
                        parts.append(p)
                return " AND ".join(parts)

            if mode in ("exact", "and", "or"):
                expr = build_books_expr(mode)
                phrase = query.strip() if mode == "exact" and query.strip() else None
                books_hits = _run_books_torrents_query(
                    conn, expr, fmt, lang, limit, exact_phrase=phrase
                ) if expr else []
                mode_used = mode
            else:
                expr = build_books_expr("and")
                books_hits = (
                    _run_books_torrents_query(conn, expr, fmt, lang, limit)
                    if expr
                    else []
                )
                if not books_hits and len(_tokens(query) + _tokens(author)) >= 2:
                    expr = build_books_expr("or")
                    if expr:
                        books_hits = _run_books_torrents_query(
                            conn, expr, fmt, lang, limit
                        )
                        if books_hits:
                            mode_used = "or (fallback)"
            for hit in books_hits:
                hit["source"] = "books_torrents"
            hits.extend(books_hits)

    # Also query zlib3.db and libgen.db when installed.
    def _matches_filters(r: dict) -> bool:
        if fmt and (r.get("format") or "").lower().lstrip(".") != fmt.lower().lstrip("."):
            return False
        if lang and (r.get("lang") or "").lower() != lang.lower():
            return False
        return True

    if AA_FILES_DB.is_file():
        try:
            with contextlib.closing(_connect(AA_FILES_DB)) as aconn:
                if _has_fts(aconn):
                    def build_expr(search_mode: str) -> str:
                        expr = (
                            _fts_expr(
                                query,
                                search_mode,
                                "title" if author.strip() else None,
                            )
                            if query.strip()
                            else ""
                        )
                        if author.strip():
                            aexpr = _fts_expr(author, search_mode, "author")
                            expr = f"{expr} AND {aexpr}" if expr else aexpr
                        return expr

                    def run_aa_query(
                        expr: str, exact_phrase: str | None = None
                    ) -> list[sqlite3.Row]:
                        extra_sql, extra_params = _extra_filters(fmt, lang)
                        if exact_phrase:
                            extra_sql += " AND (lower(b.title) LIKE ? OR lower(b.author) LIKE ?)"
                            phrase = "%" + exact_phrase.lower() + "%"
                            extra_params.extend([phrase, phrase])
                        pool = max(limit * 20, 400)
                        return aconn.execute(
                            f"""
                            SELECT
                                lower(hex(b.md5)) AS md5,
                                b.title,
                                b.author,
                                b.year,
                                b.lang,
                                b.format,
                                COALESCE(b.location, lower(hex(b.md5))) AS torrent_location,
                                t.name AS torrent_name,
                                t.btih,
                                t.magnet
                            FROM (
                                SELECT rowid, bm25(books_fts, 2.0, 1.0) AS score
                                FROM books_fts
                                WHERE books_fts MATCH ?
                                ORDER BY score
                                LIMIT ?
                            ) hits
                            JOIN books b ON b.id = hits.rowid
                            LEFT JOIN torrents t ON t.id = b.torrent_id
                            WHERE 1=1 {extra_sql}
                            ORDER BY hits.score
                            LIMIT ?
                            """,
                            [expr, pool, *extra_params, limit],
                        ).fetchall()

                    search_mode = mode if mode in ("exact", "and", "or") else "and"
                    expr = build_expr(search_mode)
                    if expr:
                        phrase = query.strip() if search_mode == "exact" else None
                        arows = run_aa_query(expr, phrase)
                        if (
                            not arows
                            and mode == "auto"
                            and len(_tokens(query) + _tokens(author)) >= 2
                        ):
                            or_expr = build_expr("or")
                            if or_expr:
                                arows = run_aa_query(or_expr)
                                if arows:
                                    mode_used = "or (fallback)"
                        for r in arows:
                            d = dict(r)
                            d["source"] = "aa_files"
                            hits.append(d)
        except (ValueError, sqlite3.Error):
            pass

    if ZLIB3_DB.is_file():
        import zlib3

        try:
            z_hits = _enrich_zlib3(zlib3.search(query, "", author, limit=limit))
            hits.extend(r for r in z_hits if _matches_filters(r))
        except (ValueError, sqlite3.Error):
            pass
    if LIBGEN_DB.is_file():
        import libgen

        try:
            l_hits = _enrich_libgen(libgen.search(query, "", author, limit=limit))
            hits.extend(r for r in l_hits if _matches_filters(r))
        except (ValueError, sqlite3.Error):
            pass

    return _dedupe(hits, limit), mode_used


# ---------- qBittorrent-nox client (ported from tampermonkey.js) ----------


class QBError(RuntimeError):
    """Error communicating with or authenticating against qBittorrent-nox."""


class QBClient:
    def __init__(
        self,
        base_url: str = DEFAULT_QB_URL,
        username: str | None = None,
        password: str | None = None,
        cred_prompt: Callable[[], tuple[str, str] | None] | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username or DEFAULT_QB_USER
        self.password = password or os.environ.get("QB_PASS")
        self.cred_prompt = cred_prompt
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(self.jar)
        )

    def _raw_request(
        self, method: str, path: str, data: dict[str, str] | None = None
    ) -> tuple[int, str]:
        url = self.base_url + path
        headers = {"Referer": self.base_url}
        body: bytes | None = None
        if data is not None:
            body = urllib.parse.urlencode(data).encode("utf-8")
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=120) as resp:
                return resp.status, resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            text = exc.read().decode("utf-8", errors="replace")
            return exc.code, text
        except urllib.error.URLError as exc:
            raise QBError(f"Network error reaching qBittorrent ({self.base_url}): {exc.reason}")
        except TimeoutError:
            raise QBError("qBittorrent request timed out")

    def login(self) -> None:
        if not self.username or self.password is None:
            if not self.cred_prompt:
                raise QBError(
                    "qBittorrent requires login. Set QB_USER/QB_PASS or enable localhost auth bypass."
                )
            creds = self.cred_prompt()
            if not creds:
                raise QBError("qBittorrent login cancelled")
            self.username, self.password = creds

        status, text = self._raw_request(
            "POST",
            "/api/v2/auth/login",
            {"username": self.username, "password": self.password},
        )
        body = text.strip()
        if status == 403:
            self.username = self.password = None
            raise QBError(
                "qBittorrent banned this IP after too many failed logins — wait and retry"
            )
        # Some qB versions return 204 (empty body), others return 200 "Ok."
        if status == 204 or (status == 200 and body == "Ok."):
            return
        if body.startswith(("<!DOCTYPE", "<html")):
            raise QBError(
                f"Got qBittorrent login PAGE instead of API reply (HTTP {status}). "
                "Check localhost auth bypass or Referer/Host settings."
            )
        self.username = self.password = None
        raise QBError(f'Login rejected (HTTP {status}): {body[:120] or "(empty)"}')

    def call(
        self, method: str, path: str, data: dict[str, str] | None = None
    ) -> str:
        # Try directly first (works immediately if localhost auth bypass is enabled).
        status, text = self._raw_request(method, path, data)
        if status in (401, 403):
            self.login()
            status, text = self._raw_request(method, path, data)
        if 300 <= status < 400:
            raise QBError(
                f"qBittorrent redirected (HTTP {status}) — likely a Referer/Host check."
            )
        if not (200 <= status < 300):
            raise QBError(
                f"qBittorrent API error {status}: {text[:150] or '(no body)'}"
            )
        return text

    def find_torrent_by_hash(self, infohash: str) -> dict | None:
        raw = self.call("GET", f"/api/v2/torrents/info?hashes={infohash}")
        items = json.loads(raw)
        return items[0] if items else None

    def add_magnet(self, magnet: str, extra: dict[str, str] | None = None) -> None:
        payload = {"urls": magnet}
        if extra:
            payload.update(extra)
        text = self.call("POST", "/api/v2/torrents/add", payload).strip()
        if re.fullmatch(r"fails\.?", text, re.I):
            raise QBError("qBittorrent refused the magnet (duplicate or invalid)")

    def wait_for_torrent(self, infohash: str, timeout: float = 45.0) -> dict | None:
        deadline = monotonic() + timeout
        while monotonic() < deadline:
            time.sleep(0.5)
            found = self.find_torrent_by_hash(infohash)
            if found:
                return found
        return None

    def wait_for_files(self, infohash: str, timeout: float = 60.0) -> list[dict]:
        deadline = monotonic() + timeout
        while monotonic() < deadline:
            raw = self.call("GET", f"/api/v2/torrents/files?hash={infohash}")
            files = json.loads(raw)
            if files:
                return files
            time.sleep(0.5)
        return []

    def set_file_prio(self, infohash: str, file_ids: list[int], priority: int) -> None:
        self.call(
            "POST",
            "/api/v2/torrents/filePrio",
            {
                "hash": infohash,
                "id": "|".join(str(i) for i in file_ids),
                "priority": str(priority),
            },
        )

    def start(self, infohash: str) -> None:
        # qBittorrent v5+ uses /start; older versions use /resume.
        try:
            self.call("POST", "/api/v2/torrents/start", {"hashes": infohash})
        except QBError:
            self.call("POST", "/api/v2/torrents/resume", {"hashes": infohash})

    def stop(self, infohash: str) -> None:
        # qBittorrent v5+ uses /stop; older versions use /pause.
        try:
            self.call("POST", "/api/v2/torrents/stop", {"hashes": infohash})
        except QBError:
            self.call("POST", "/api/v2/torrents/pause", {"hashes": infohash})

    def recheck(self, infohash: str) -> None:
        self.call("POST", "/api/v2/torrents/recheck", {"hashes": infohash})


def find_matching_file_index(files: list[dict], target_filename: str) -> int:
    """Match displayed/expected filename inside torrent files (same as tampermonkey.js)."""
    if not target_filename:
        return -1
    target = target_filename.strip().lower()
    for i, f in enumerate(files):
        if f["name"].split("/")[-1].lower() == target:
            return i
    for i, f in enumerate(files):
        if target in f["name"].lower():
            return i
    return -1


def download_via_qb(
    qb: QBClient,
    item: dict,
    on_status: Callable[[str], None] | None = None,
) -> tuple[bool, str]:
    """Queue a single book in qBittorrent-nox using tampermonkey.js logic.

    Returns (ok, status_message).
    """

    def status(msg: str) -> None:
        if on_status:
            on_status(msg)

    btih = item["btih"].lower()
    magnet = item["magnet"]
    target_name = str(item["torrent_location"])

    status("Checking qBittorrent...")
    torrent = qb.find_torrent_by_hash(btih)
    is_new = torrent is None

    if is_new:
        status("Adding magnet (paused)...")
        qb.add_magnet(magnet, {"paused": "true", "stopped": "true"})
        status("Waiting for qBittorrent to register the torrent...")
        torrent = qb.wait_for_torrent(btih, timeout=45.0)
        if not torrent:
            return False, "qBittorrent did not list the torrent within 45s."
        status("Starting torrent to fetch metadata...")
        qb.start(torrent["hash"])

    infohash = torrent["hash"]
    status("Reading torrent file list (waiting for metadata)...")
    files = qb.wait_for_files(infohash, timeout=60.0)
    if is_new:
        status("Pausing torrent until file selection...")
        qb.stop(infohash)
    if not files:
        return False, "Torrent has no file list yet (waiting for peers/metadata)."

    target_idx = find_matching_file_index(files, target_name)
    if target_idx == -1:
        note = "Added" if is_new else "Already in qB"
        return (
            False,
            f'⚠ {note} but could not match "{target_name}" — select it manually in qB.',
        )

    target = files[target_idx]
    short_name = target["name"].split("/")[-1]
    archived = is_archive(item, short_name)

    if not is_new and target.get("progress", 0) >= 1:
        return True, f"✓ Already downloaded: {short_name}"

    if is_new:
        # Fresh torrent: deselect everything except the target in chunks of 1000.
        skip_ids = [i for i in range(len(files)) if i != target_idx]
        chunk = 1000
        for i in range(0, len(skip_ids), chunk):
            done = min(i + chunk, len(skip_ids))
            status(f"Deselecting other files {done}/{len(skip_ids)}...")
            qb.set_file_prio(infohash, skip_ids[i : i + chunk], 0)
    # Existing torrent: leave other files alone so previous picks keep downloading.

    status(f"Selecting {short_name}...")
    qb.set_file_prio(infohash, [target_idx], 1)
    qb.start(infohash)

    prefix = "✓ Downloading" if is_new else "✓ Added to existing torrent"
    if archived:
        return True, f"{prefix} (⚠ ARCHIVE): {short_name}"
    return True, f"{prefix} only: {short_name}"


def _file_md5(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def seed_via_qb(
    qb: QBClient,
    item: dict,
    local_file: Path,
    save_path: Path | None = None,
    on_status: Callable[[str], None] | None = None,
) -> tuple[bool, str]:
    """Place a local file you already own at qBittorrent's expected torrent path,
    recheck it, and start seeding.

    Hard-links the file when on the same filesystem (falling back to copy) so
    the original file stays untouched.
    """

    def status(msg: str) -> None:
        if on_status:
            on_status(msg)

    src = local_file.expanduser().resolve()
    if not src.is_file():
        return False, f"File not found: {src}"

    status("Verifying local file MD5...")
    actual_md5 = _file_md5(src)
    expected_md5 = (item.get("md5") or "").lower()
    if expected_md5 and actual_md5 != expected_md5:
        return (
            False,
            f"MD5 mismatch! Local={actual_md5} vs catalog={expected_md5}. Refusing to seed wrong file.",
        )

    btih = item["btih"].lower()
    magnet = item["magnet"]
    target_name = str(item["torrent_location"])

    status("Checking qBittorrent...")
    torrent = qb.find_torrent_by_hash(btih)
    is_new = torrent is None

    if is_new:
        extra = {"paused": "true", "stopped": "true"}
        if save_path:
            extra["savepath"] = str(save_path.expanduser().resolve())
        status("Adding magnet (paused) for seeding...")
        qb.add_magnet(magnet, extra)
        status("Waiting for qBittorrent to register the torrent...")
        torrent = qb.wait_for_torrent(btih, timeout=45.0)
        if not torrent:
            return False, "qBittorrent did not list the torrent within 45s."
        status("Starting torrent to fetch metadata...")
        qb.start(torrent["hash"])

    infohash = torrent["hash"]
    qb_save_path = torrent.get("save_path")
    if not qb_save_path:
        return False, "qBittorrent did not report save_path for this torrent."

    status("Reading torrent file list (waiting for metadata)...")
    files = qb.wait_for_files(infohash, timeout=60.0)
    if is_new:
        status("Pausing torrent until file selection...")
        qb.stop(infohash)
    if not files:
        return False, "Torrent has no file list yet (waiting for peers/metadata)."

    target_idx = find_matching_file_index(files, target_name)
    if target_idx == -1:
        note = "Added" if is_new else "Already in qB"
        return (
            False,
            f'⚠ {note} but could not match "{target_name}" — place & recheck manually in qB.',
        )

    target = files[target_idx]
    short_name = target["name"].split("/")[-1]
    dest = Path(qb_save_path) / target["name"]

    if dest.resolve() != src:
        status(f"Linking file to {dest}...")
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest.exists():
            dest_md5 = _file_md5(dest)
            if dest_md5 != actual_md5:
                return False, f"Different file already exists at {dest} (MD5 mismatch)."
            link_mode = "already in place"
        else:
            try:
                os.link(src, dest)
                link_mode = "hard-linked"
            except OSError:
                shutil.copy2(src, dest)
                link_mode = "copied"
    else:
        link_mode = "already in place"

    if is_new:
        skip_ids = [i for i in range(len(files)) if i != target_idx]
        chunk = 1000
        for i in range(0, len(skip_ids), chunk):
            done = min(i + chunk, len(skip_ids))
            status(f"Deselecting other files {done}/{len(skip_ids)}...")
            qb.set_file_prio(infohash, skip_ids[i : i + chunk], 0)

    status(f"Selecting {short_name} and triggering recheck...")
    qb.set_file_prio(infohash, [target_idx], 1)
    qb.recheck(infohash)
    qb.start(infohash)

    return True, f"✓ Seeding ({link_mode}, recheck started): {short_name}"


# ---------- Formatting & plain output ----------


def format_hit(row: dict, index: int) -> str:
    meta = " · ".join(
        str(x) for x in (row.get("source"), row.get("year"), row.get("lang"), row.get("format")) if x
    )
    lines = [f"[{index}] {row.get('title') or '(untitled)'}"]
    if is_archive(row):
        lines.append("    " + ARCHIVE_WARNING.replace("\n", " "))
    if row.get("author"):
        lines.append(f"    Author:   {row['author']}")
    if meta:
        lines.append(f"    Details:  {meta}")
    lines.append(f"    MD5:      {row['md5']}")
    loc = row.get("torrent_location") or "-"
    tname = row.get("torrent_name") or "(no torrent mapped)"
    lines.append(f"    Location: {loc}  ({tname})")
    if row.get("magnet"):
        lines.append(f"    Magnet:   {row['magnet']}")
    return "\n".join(lines)


# ---------- Interactive curses UI ----------


def _prompt_line(stdscr: curses.window, prompt: str, secret: bool = False) -> str | None:
    h, w = stdscr.getmaxyx()
    try:
        curses.curs_set(1)
    except curses.error:
        pass
    buf: list[str] = []
    try:
        while True:
            stdscr.move(h - 1, 0)
            stdscr.clrtoeol()
            shown = "*" * len(buf) if secret else "".join(buf)
            line = (prompt + shown)[: w - 1]
            stdscr.addstr(h - 1, 0, line, curses.A_BOLD)
            stdscr.refresh()
            ch = stdscr.get_wch()
            if ch in ("\n", "\r", curses.KEY_ENTER):
                return "".join(buf)
            if ch == "\x1b":
                return None
            if ch in ("\x7f", "\b", curses.KEY_BACKSPACE):
                if buf:
                    buf.pop()
            elif isinstance(ch, str) and ch.isprintable():
                buf.append(ch)
    finally:
        try:
            curses.curs_set(0)
        except curses.error:
            pass


def _run_tui(
    stdscr: curses.window,
    results: list[dict],
    mode_used: str,
    initial_query: str,
    args: argparse.Namespace,
) -> None:
    try:
        curses.curs_set(0)
    except curses.error:
        pass
    if curses.has_colors():
        curses.start_color()
        curses.use_default_colors()
        curses.init_pair(1, curses.COLOR_BLACK, curses.COLOR_CYAN)    # selected row
        curses.init_pair(2, curses.COLOR_YELLOW, -1)                  # archive warning
        curses.init_pair(3, curses.COLOR_GREEN, -1)                   # success
        curses.init_pair(4, curses.COLOR_RED, -1)                     # error
        curses.init_pair(5, curses.COLOR_CYAN, -1)                    # headers
        C_SEL = curses.color_pair(1) | curses.A_BOLD
        C_WARN = curses.color_pair(2) | curses.A_BOLD
        C_OK = curses.color_pair(3) | curses.A_BOLD
        C_ERR = curses.color_pair(4) | curses.A_BOLD
        C_HDR = curses.color_pair(5) | curses.A_BOLD
    else:
        C_SEL = curses.A_REVERSE
        C_WARN = curses.A_BOLD
        C_OK = curses.A_BOLD
        C_ERR = curses.A_BOLD
        C_HDR = curses.A_BOLD

    def cred_prompt() -> tuple[str, str] | None:
        user = _prompt_line(
            stdscr, f"qBittorrent username [{DEFAULT_QB_USER}] (Esc cancels): "
        )
        if user is None:
            return None
        user = user.strip() or DEFAULT_QB_USER
        pw = _prompt_line(stdscr, "qBittorrent password (Esc cancels): ", secret=True)
        if pw is None:
            return None
        return user, pw

    qb = QBClient(base_url=args.qb_url, cred_prompt=cred_prompt)

    selected = 0
    scroll = 0
    status_msg = ""
    status_attr = 0
    query_label = initial_query

    def draw_status(msg: str, attr: int = 0) -> None:
        h, w = stdscr.getmaxyx()
        stdscr.move(h - 1, 0)
        stdscr.clrtoeol()
        stdscr.addstr(h - 1, 0, msg[: w - 1], attr)
        stdscr.refresh()

    while True:
        stdscr.erase()
        h, w = stdscr.getmaxyx()
        if h < 12 or w < 40:
            stdscr.addstr(0, 0, "Terminal too small (need >= 40x12). Press q.")
            stdscr.refresh()
            if stdscr.getch() in (ord("q"), 27):
                return
            continue

        fallback_note = "  [fallback: closest matches]" if mode_used == "or (fallback)" else ""
        hdr = f" books · {len(results)} result(s) · mode: {mode_used}{fallback_note} · q: {query_label}"
        stdscr.addstr(0, 0, hdr[: w - 1], C_HDR)
        stdscr.addstr(1, 0, "─" * (w - 1))

        detail_lines = 9
        list_top = 2
        list_height = max(1, h - list_top - detail_lines - 2)

        if results:
            if selected < scroll:
                scroll = selected
            elif selected >= scroll + list_height:
                scroll = selected - list_height + 1

            for idx in range(scroll, min(len(results), scroll + list_height)):
                row = results[idx]
                y = list_top + (idx - scroll)
                archived = is_archive(row)
                tag = "[⚠ ARCHIVE] " if archived else ""
                fmt = (row.get("format") or "").ljust(7)[:7]
                title = (row.get("title") or "(untitled)").replace("\n", " ")
                author = (row.get("author") or "").replace("\n", " ")
                line = f" {idx + 1:>2}. {fmt} {tag}{title}"
                if author:
                    line += f" — {author}"
                line = line[: w - 1].ljust(w - 1)
                if idx == selected:
                    attr = C_SEL
                elif archived:
                    attr = C_WARN
                else:
                    attr = 0
                stdscr.addstr(y, 0, line, attr)
        else:
            stdscr.addstr(list_top, 1, "No matches found. Press / to search again.")

        sep_y = list_top + list_height
        stdscr.addstr(sep_y, 0, "─" * (w - 1))
        dy = sep_y + 1
        if results:
            cur = results[selected]
            archived = is_archive(cur)
            if archived:
                stdscr.addstr(
                    dy,
                    1,
                    "⚠ WARNING: THIS FILE IS BURIED INSIDE AN ARCHIVE (.zip / container)"[: w - 2],
                    C_WARN,
                )
            else:
                stdscr.addstr(dy, 1, (cur.get("title") or "(untitled)")[: w - 2], C_HDR)
            stdscr.addstr(dy + 1, 1, f"Author:   {(cur.get('author') or '-')}"[: w - 2])
            details = " · ".join(
                str(x)
                for x in (cur.get("source"), cur.get("year"), cur.get("lang"), cur.get("format"))
                if x
            )
            stdscr.addstr(dy + 2, 1, f"Details:  {details or '-'}"[: w - 2])
            stdscr.addstr(dy + 3, 1, f"MD5:      {cur['md5']}"[: w - 2])
            loc = cur.get("torrent_location") or "-"
            tname = cur.get("torrent_name") or "(no torrent mapped)"
            stdscr.addstr(dy + 4, 1, f"Location: {loc}  ({tname})"[: w - 2])
            stdscr.addstr(dy + 5, 1, f"Magnet:   {cur.get('magnet') or '-'}"[: w - 2])

        help_y = h - 2
        help_text = " ↑/↓ or j/k: scroll · Enter: download · s: seed local file · /: new search · q: quit"
        stdscr.addstr(help_y, 0, help_text[: w - 1], curses.A_DIM)
        draw_status(status_msg, status_attr)

        ch = stdscr.getch()
        if ch in (ord("q"), 27):
            return
        if ch in (curses.KEY_UP, ord("k")):
            if results:
                selected = (selected - 1) % len(results)
        elif ch in (curses.KEY_DOWN, ord("j")):
            if results:
                selected = (selected + 1) % len(results)
        elif ch == curses.KEY_PPAGE:
            if results:
                selected = max(0, selected - list_height)
        elif ch == curses.KEY_NPAGE:
            if results:
                selected = min(len(results) - 1, selected + list_height)
        elif ch == ord("/"):
            new_q = _prompt_line(stdscr, "Search (MD5 or title/author): ")
            if new_q and new_q.strip():
                q = new_q.strip()
                try:
                    if MD5_RE.fullmatch(q):
                        results = search_md5(q, limit=max(1, args.limit))
                        mode_used = "md5"
                    else:
                        mode = "exact" if args.exact else "or" if args.loose else "auto"
                        results, mode_used = search_name(
                            q,
                            args.author,
                            mode=mode,
                            fmt=args.format,
                            lang=args.lang,
                            limit=max(1, args.limit),
                        )
                    query_label = q
                    selected = 0
                    scroll = 0
                    status_msg = f"Loaded {len(results)} result(s)."
                    status_attr = 0
                except (ValueError, RuntimeError, sqlite3.Error) as exc:
                    status_msg = f"Search error: {exc}"
                    status_attr = C_ERR
        elif ch == ord("s") and results:
            cur = results[selected]
            if not cur.get("btih"):
                status_msg = "No torrent/magnet mapped for this result."
                status_attr = C_ERR
                continue
            raw_path = _prompt_line(stdscr, "Path to local book file to seed (Esc cancels): ")
            if not raw_path or not raw_path.strip():
                status_msg = "Seeding cancelled."
                status_attr = C_WARN
                continue
            try:
                ok, msg = seed_via_qb(
                    qb,
                    cur,
                    Path(raw_path.strip()),
                    save_path=args.save_path,
                    on_status=lambda m: draw_status(m),
                )
                status_msg = msg
                status_attr = C_OK if ok else C_ERR
            except (QBError, OSError, ValueError, json.JSONDecodeError) as exc:
                status_msg = f"✗ {exc}"
                status_attr = C_ERR
        elif ch in (10, 13, curses.KEY_ENTER) and results:
            cur = results[selected]
            if not cur.get("btih"):
                status_msg = "No torrent/magnet mapped for this result."
                status_attr = C_ERR
                continue
            if is_archive(cur):
                ans = _prompt_line(
                    stdscr,
                    "⚠ WARNING: THIS FILE IS BURIED INSIDE AN ARCHIVE. Download anyway? [y/N]: ",
                )
                if not ans or ans.strip().lower() not in ("y", "yes"):
                    status_msg = "Cancelled."
                    status_attr = C_WARN
                    continue
            try:
                ok, msg = download_via_qb(qb, cur, on_status=lambda m: draw_status(m))
                status_msg = msg
                status_attr = C_OK if ok else C_WARN
            except (QBError, OSError, ValueError, json.JSONDecodeError) as exc:
                status_msg = f"✗ {exc}"
                status_attr = C_ERR


# ---------- CLI ----------


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Search available book databases by MD5 or name and download via qBittorrent-nox."
    )
    parser.add_argument(
        "query", nargs="*", help="32-char MD5 sum or book title/keywords"
    )
    parser.add_argument("--md5", help="Search by exact 32-char hex MD5")
    parser.add_argument("-a", "--author", default="", help="Filter/search by author")
    parser.add_argument("-f", "--format", help="Filter by file format (e.g. epub, pdf)")
    parser.add_argument("-l", "--lang", help="Filter by language (e.g. english)")
    parser.add_argument(
        "-n", "--limit", type=int, default=40, help="Max results (default: 40)"
    )
    parser.add_argument(
        "--qb-url",
        default=DEFAULT_QB_URL,
        help=f"qBittorrent-nox WebUI URL (default: {DEFAULT_QB_URL})",
    )
    parser.add_argument(
        "--seed",
        type=Path,
        metavar="FILE",
        help="Find the matching catalog entry by the file's MD5 and seed it (no query needed)",
    )
    parser.add_argument(
        "--save-path",
        type=Path,
        metavar="DIR",
        help="Optional save path when adding a new torrent for seeding",
    )
    parser.add_argument("--json", action="store_true", help="Output JSON (no TUI)")
    parser.add_argument(
        "--plain", action="store_true", help="Plain text output (no TUI)"
    )

    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--exact",
        action="store_true",
        help="Strict phrase match (ignores case/diacritics/punctuation)",
    )
    group.add_argument(
        "--loose",
        action="store_true",
        help="Match ANY query word (OR), ranked by relevance",
    )

    args = parser.parse_args()
    text = " ".join(args.query).strip()

    available_dbs = (
        BOOKS_TORRENTS_DB,
        AA_FILES_DB,
        ZLIB3_DB,
        LIBGEN_DB,
    )
    if not any(path.is_file() for path in available_dbs):
        print(
            "No searchable databases found. Run `python3 sync_aa_compact.py` "
            "to download the precompiled databases, or install a catalog database.",
            file=sys.stderr,
        )
        return 1

    try:
        if args.seed:
            seed_file = args.seed.expanduser().resolve()
            if not seed_file.is_file():
                print(f"File not found: {seed_file}", file=sys.stderr)
                return 1
            digest = _file_md5(seed_file)
            results = search_md5(digest, limit=max(1, args.limit))
            mode_used = "md5"
            query_label = digest
        elif args.md5 or (text and not args.author and MD5_RE.fullmatch(text)):
            digest = args.md5 or text
            results = search_md5(digest, limit=max(1, args.limit))
            mode_used = "md5"
            query_label = digest
        elif text or args.author:
            mode = "exact" if args.exact else "or" if args.loose else "auto"
            results, mode_used = search_name(
                text,
                args.author,
                mode=mode,
                fmt=args.format,
                lang=args.lang,
                limit=max(1, args.limit),
            )
            query_label = text or f"author:{args.author}"
        else:
            if sys.stdin.isatty() and sys.stdout.isatty() and not (args.json or args.plain):
                curses.wrapper(_run_tui, [], "empty", "", args)
                return 0
            parser.print_help()
            return 0
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
        print(f"Search error: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(results, indent=2, ensure_ascii=False))
        return 0

    if args.seed:
        if not results:
            print("No matching book found in database.", file=sys.stderr)
            return 1
        if len(results) > 1:
            print(
                f"Matched {len(results)} books; seeding first result:\n",
                file=sys.stderr,
            )
            print(format_hit(results[0], 1), file=sys.stderr)
            print(file=sys.stderr)

        def cli_creds() -> tuple[str, str] | None:
            user = input(f"qBittorrent username [{DEFAULT_QB_USER}]: ").strip()
            user = user or DEFAULT_QB_USER
            pw = getpass.getpass("qBittorrent password: ")
            return user, pw

        qb = QBClient(base_url=args.qb_url, cred_prompt=cli_creds)
        try:
            ok, msg = seed_via_qb(
                qb,
                results[0],
                args.seed,
                save_path=args.save_path,
                on_status=lambda m: print(m, flush=True),
            )
            print(msg)
            return 0 if ok else 1
        except (QBError, OSError, ValueError, json.JSONDecodeError) as exc:
            print(f"✗ {exc}", file=sys.stderr)
            return 1

    use_tui = sys.stdin.isatty() and sys.stdout.isatty() and not args.plain
    if use_tui:
        curses.wrapper(_run_tui, results, mode_used, query_label, args)
        return 0

    if not results:
        print("No matches found.")
        return 0

    if mode_used == "or (fallback)":
        print(
            "(No exact all-word match found — showing closest partial matches.)",
            file=sys.stderr,
        )
    print(f"Found {len(results)} result(s) [mode: {mode_used}]:\n")
    for i, row in enumerate(results, 1):
        print(format_hit(row, i))
        if i < len(results):
            print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
