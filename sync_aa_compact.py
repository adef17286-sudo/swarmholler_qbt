#!/usr/bin/env python3
"""Download precompiled databases or build aa_files.db from Anna's Archive shards.

By default, downloads the precompiled `.db` files from `sql.torrent` into the
repository root. Use `--from-shards` to build `aa_files.db` from source instead.

The shard path keeps only fields needed for book lookup and qBittorrent:
md5, title, author, year, lang, format, torrent_id, and location. It downloads
one ~14 GB shard at a time and deletes each shard after import.

Usage:
    python3 sync_aa_compact.py              # download precompiled databases
    python3 sync_aa_compact.py --from-shards # build aa_files.db from all shards
    python3 sync_aa_compact.py --from-shards --limit 1  # test with 1 shard
    python3 sync_aa_compact.py --status     # show progress & DB stats
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

try:
    from orjson import loads as json_loads
except ImportError:
    json_loads = json.loads

import aa_sync
import archive_map
import manifests
import native_aa

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "aa-index"
DB_PATH = ROOT / "aa_files.db"
TORRENTS_JSON = DATA / "torrents.json"
GIB = 1024**3
SQL_TORRENT_MAGNET = (
    "magnet:?xt=urn:btih:cf9a6fbdfe6fb195d8fcb8586c7d2d5973abd860"
    "&dn=sql"
    "&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce"
    "&tr=udp%3A%2F%2Fopen.stealth.si%3A80%2Fannounce"
    "&tr=udp%3A%2F%2Ftracker.torrent.eu.org%3A451%2Fannounce"
)
SQL_TORRENT_SIZE = 17_837_207_552
SQL_DOWNLOAD_DIR = ROOT / ".tmp-sql-torrent"
SQL_DOWNLOAD_MARKER = SQL_DOWNLOAD_DIR / ".managed-by-sync-aa-compact"
SQL_INSTALL_MANIFEST = ROOT / ".sql-torrent-installed.json"
SQL_TORRENT_BTIH = "cf9a6fbdfe6fb195d8fcb8586c7d2d5973abd860"

SCHEMA = """
CREATE TABLE IF NOT EXISTS shards (
    name TEXT PRIMARY KEY,
    records INTEGER NOT NULL,
    imported_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS torrents (
    id INTEGER PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    btih TEXT,
    magnet TEXT
);

CREATE TABLE IF NOT EXISTS books (
    id INTEGER PRIMARY KEY,
    md5 BLOB UNIQUE NOT NULL,
    title TEXT,
    author TEXT,
    year TEXT,
    lang TEXT,
    format TEXT,
    torrent_id INTEGER REFERENCES torrents(id),
    location TEXT
);
"""


def load_torrent_inventory() -> tuple[dict, dict[str, str]]:
    """Return (lookup_map, btih_to_magnet)."""
    entries = json.loads(TORRENTS_JSON.read_bytes())
    btih_to_magnet: dict[str, str] = {}
    for e in entries:
        h = (e.get("btih") or "").lower()
        m = e.get("magnet_link") or ""
        if h and m and h not in btih_to_magnet:
            btih_to_magnet[h] = m
    return archive_map.inventory(TORRENTS_JSON), btih_to_magnet


def first_str(value) -> str:
    if not value:
        return ""
    if isinstance(value, list):
        return ", ".join(str(x).strip() for x in value if x)
    return str(value).strip()


def pick_torrent_and_location(
    src: dict, data: dict, rid: bytes, inv: dict
) -> tuple[str | None, str | None, str | None]:
    """Return (torrent_name, btih, location) preferring unambiguous inventory matches."""
    _, aac_files = native_aa.source_links(src, rid)
    best: tuple[str | None, str | None, str | None] = (None, None, None)

    for entry in native_aa.release_paths(src, data):
        raw_path = entry.get("torrent_path")
        if not isinstance(raw_path, str) or not raw_path:
            continue
        base = raw_path.rsplit("/", 1)[-1]
        ref = inv.get(raw_path) or inv.get(base)
        loc = entry.get("file_level1") or ""
        if not loc and base in aac_files and len(aac_files[base]) == 1:
            loc = next(iter(aac_files[base]))
        if ref:
            btih, display_name, _, _ = ref
            # Best case: mapped release + explicit filename/aacid
            if loc:
                return display_name, btih, str(loc)
            if best[1] is None:
                best = (display_name, btih, None)
        elif best[0] is None:
            best = (base, None, str(loc) if loc else None)

    # Fallback: aac_files from source_records even if torrent_paths was empty
    if best[1] is None and aac_files:
        for base, ids in aac_files.items():
            ref = inv.get(base)
            if ref and len(ids) == 1:
                btih, display_name, _, _ = ref
                return display_name, btih, next(iter(ids))

    return best


def get_listing() -> dict[int, tuple[str, int]]:
    listing = manifests.verify(aa_sync.META, aa_sync.BTIH)
    return {
        int(i): (p.decode(), int(n.replace(b",", b"")))
        for i, p, n in re.findall(
            rb"^ *([0-9]+)\|\./([^\r\n]+)\r?\n *\|[^\r\n]*\(([0-9,]+)\)",
            listing,
            re.M,
        )
    }


def download_shard(idx: int, rel_path: str, expected_size: int) -> Path:
    folder = DATA / f"tmp-shard-{idx}"
    folder.mkdir(parents=True, exist_ok=True)
    headroom = 15 * GIB
    free = shutil.disk_usage(folder).free
    if free < expected_size + headroom:
        raise OSError(
            f"Need {(expected_size + headroom) / GIB:.1f} GiB free, have {free / GIB:.1f} GiB"
        )
    target = folder / rel_path
    if not (target.is_file() and target.stat().st_size == expected_size):
        subprocess.run(
            [
                "aria2c",
                "--no-conf",
                "--continue=true",
                "--auto-file-renaming=false",
                "--file-allocation=none",
                "--max-upload-limit=256K",
                "--seed-time=0",
                "--allow-overwrite=false",
                "--bt-stop-timeout=240",
                "--summary-interval=60",
                "--console-log-level=warn",
                f"--dir={folder}",
                f"--select-file={idx}",
                str(aa_sync.META),
            ],
            check=True,
        )
    if not target.is_file() or target.stat().st_size != expected_size:
        raise ValueError(f"Size mismatch for {target}")
    return target


def download_precompiled_databases() -> None:
    installed: dict[str, int] = {}
    if SQL_INSTALL_MANIFEST.is_file():
        manifest = json.loads(SQL_INSTALL_MANIFEST.read_text())
        files = manifest.get("files") if isinstance(manifest, dict) else None
        if (
            not isinstance(manifest, dict)
            or manifest.get("btih") != SQL_TORRENT_BTIH
            or not isinstance(files, dict)
            or not files
            or any(
                not isinstance(name, str)
                or Path(name).name != name
                or not name.endswith(".db")
                or not isinstance(size, int)
                or isinstance(size, bool)
                or size < 0
                for name, size in files.items()
            )
        ):
            raise ValueError(f"Invalid installed-database manifest: {SQL_INSTALL_MANIFEST}")
        installed = files
        if installed and all(
            isinstance(size, int)
            and (ROOT / name).is_file()
            and (ROOT / name).stat().st_size == size
            for name, size in installed.items()
        ):
            print("Precompiled sql.torrent databases are already installed.")
            return

    if not shutil.which("aria2c"):
        raise FileNotFoundError("aria2c is required to download sql.torrent")

    if SQL_DOWNLOAD_DIR.exists():
        if SQL_DOWNLOAD_DIR.is_symlink() or not SQL_DOWNLOAD_MARKER.is_file():
            raise FileExistsError(
                f"Refusing to use unrecognized staging directory: {SQL_DOWNLOAD_DIR}"
            )
        staged_size = sum(
            path.stat().st_size
            for path in SQL_DOWNLOAD_DIR.rglob("*")
            if path.is_file()
        )
    else:
        staged_size = 0
        SQL_DOWNLOAD_DIR.mkdir(parents=True)
        SQL_DOWNLOAD_MARKER.touch()
    free = shutil.disk_usage(ROOT).free
    if free + staged_size < SQL_TORRENT_SIZE + GIB:
        raise OSError(
            f"Need {(SQL_TORRENT_SIZE + GIB - staged_size) / GIB:.1f} GiB "
            f"more free space, have {free / GIB:.1f} GiB"
        )

    print(
        f"Downloading precompiled databases from sql.torrent "
        f"({SQL_TORRENT_SIZE / GIB:.2f} GiB)...",
        flush=True,
    )
    subprocess.run(
        [
            "aria2c",
            "--no-conf",
            "--continue=true",
            "--auto-file-renaming=false",
            "--file-allocation=none",
            "--seed-time=0",
            "--summary-interval=60",
            "--console-log-level=warn",
            f"--dir={SQL_DOWNLOAD_DIR}",
            SQL_TORRENT_MAGNET,
        ],
        check=True,
    )

    db_files = sorted(path for path in SQL_DOWNLOAD_DIR.rglob("*.db") if path.is_file())
    if not db_files:
        raise ValueError(f"No .db files found in downloaded torrent at {SQL_DOWNLOAD_DIR}")

    destinations: dict[str, Path] = {}
    for source in db_files:
        name = source.name
        if name in destinations:
            raise ValueError(f"Duplicate database filename in torrent: {name}")
        existing = ROOT / name
        if existing.exists() and not (
            installed.get(name) == source.stat().st_size
            and existing.is_file()
            and existing.stat().st_size == source.stat().st_size
        ):
            raise FileExistsError(
                f"{existing} already exists; move or remove it before installing "
                "the precompiled database"
            )
        with source.open("rb") as db_file:
            if db_file.read(16) != b"SQLite format 3\x00":
                raise ValueError(f"Downloaded file is not a SQLite database: {source}")
        destinations[name] = source

    for name, source in destinations.items():
        destination = ROOT / name
        if destination.exists():
            print(f"Keeping already installed {name}", flush=True)
        else:
            source.replace(destination)
            print(f"Installed {name}", flush=True)

    manifest_path = SQL_INSTALL_MANIFEST.with_suffix(".json.tmp")
    manifest_path.write_text(
        json.dumps(
            {
                "btih": SQL_TORRENT_BTIH,
                "files": {
                    name: (ROOT / name).stat().st_size for name in destinations
                },
            },
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )
    manifest_path.replace(SQL_INSTALL_MANIFEST)

    shutil.rmtree(SQL_DOWNLOAD_DIR)


def import_shard(
    db: sqlite3.Connection,
    shard_name: str,
    path: Path,
    inv: dict,
    btih_to_magnet: dict[str, str],
) -> int:
    torrent_ids: dict[str, int] = {
        name: tid for tid, name in db.execute("SELECT id, name FROM torrents")
    }

    def ensure_torrent(name: str | None, btih: str | None) -> int | None:
        if not name:
            return None
        tid = torrent_ids.get(name)
        if tid is not None:
            return tid
        magnet = btih_to_magnet.get(btih, "") if btih else ""
        if btih and not magnet:
            magnet = f"magnet:?xt=urn:btih:{btih}&dn={name}"
        cur = db.execute(
            "INSERT OR IGNORE INTO torrents(name, btih, magnet) VALUES (?, ?, ?)",
            (name, btih, magnet),
        )
        if cur.lastrowid:
            tid = cur.lastrowid
        else:
            tid = db.execute("SELECT id FROM torrents WHERE name = ?", (name,)).fetchone()[0]
        torrent_ids[name] = tid
        return tid

    decomp = "pigz" if shutil.which("pigz") else "gzip"
    t0 = time.time()
    count = 0
    skipped = 0
    batch: list[tuple] = []

    with subprocess.Popen(
        [decomp, "-dc", str(path)], stdout=subprocess.PIPE, bufsize=1024 * 1024
    ) as proc:
        assert proc.stdout is not None
        for line in proc.stdout:
            if not line.strip():
                continue
            raw = json_loads(line)
            src = raw.get("_source", raw)
            data = src.get("file_unified_data") or {}
            key = src.get("id") or raw.get("_id")
            if not key:
                skipped += 1
                continue
            rid = native_aa.record_key(key)
            if not isinstance(rid, bytes):
                # Keep only MD5-identified book/file records.
                skipped += 1
                continue

            tname, btih, loc = pick_torrent_and_location(src, data, rid, inv)
            tid = ensure_torrent(tname, btih)
            title = first_str(data.get("title_best"))
            author = first_str(data.get("author_best"))
            year = first_str(data.get("edition_varia_best") or data.get("year_best"))
            if len(year) > 16:
                m = re.search(r"\b(1[5-9]\d{2}|20\d{2})\b", year)
                year = m.group(1) if m else ""
            lang = first_str(data.get("language_codes"))
            fmt = first_str(data.get("extension_best")).lower()

            batch.append((rid, title, author, year, lang, fmt, tid, loc))
            if len(batch) >= 25000:
                db.executemany(
                    """
                    INSERT OR IGNORE INTO books(md5, title, author, year, lang, format, torrent_id, location)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    batch,
                )
                count += len(batch)
                batch.clear()
                if count % 250000 == 0:
                    print(
                        f"  ...{shard_name}: {count:,} rows ({time.time() - t0:.0f}s)",
                        flush=True,
                    )
        if batch:
            db.executemany(
                """
                INSERT OR IGNORE INTO books(md5, title, author, year, lang, format, torrent_id, location)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                batch,
            )
            count += len(batch)
            batch.clear()
        rc = proc.wait()
        if rc != 0:
            raise RuntimeError(f"{decomp} failed on {path} (exit {rc})")

    db.execute(
        "INSERT OR REPLACE INTO shards(name, records, imported_at) VALUES (?, ?, ?)",
        (shard_name, count, int(time.time())),
    )
    db.commit()
    print(
        f"Imported {shard_name}: {count:,} MD5 rows (skipped {skipped:,}) in {time.time() - t0:.1f}s",
        flush=True,
    )
    return count


def build_fts(db: sqlite3.Connection) -> None:
    print("Building/rebuilding books_fts index...", flush=True)
    t0 = time.time()
    db.executescript(
        """
        DROP TABLE IF EXISTS books_fts;
        CREATE VIRTUAL TABLE books_fts USING fts5(
            title,
            author,
            content='books',
            content_rowid='id',
            tokenize='unicode61 remove_diacritics 2',
            detail=column,
            columnsize=0
        );
        INSERT INTO books_fts(books_fts) VALUES('rebuild');
        """
    )
    db.commit()
    print(f"books_fts rebuilt in {time.time() - t0:.1f}s", flush=True)


def show_status() -> None:
    if not DB_PATH.is_file():
        print("aa_files.db does not exist yet.")
        return
    with closing(sqlite3.connect(DB_PATH.as_uri() + "?mode=ro", uri=True)) as db:
        shards = db.execute(
            "SELECT name, records FROM shards ORDER BY name"
        ).fetchall()
        books = db.execute("SELECT count(*) FROM books").fetchone()[0]
        torrents = db.execute("SELECT count(*) FROM torrents").fetchone()[0]
    print(f"DB size: {DB_PATH.stat().st_size / GIB:.2f} GiB")
    print(f"Total unique MD5 books: {books:,}")
    print(f"Total torrents: {torrents:,}")
    print(f"Completed shards ({len(shards)}/12):")
    for name, rec in shards:
        print(f"  {name}: {rec:,}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--limit", type=int, help="Stop after importing N new shards")
    parser.add_argument("--status", action="store_true", help="Show import status")
    parser.add_argument(
        "--from-shards",
        action="store_true",
        help="Build aa_files.db from source shards instead of downloading precompiled databases",
    )
    parser.add_argument(
        "--skip-fts", action="store_true", help="Skip FTS5 rebuild at the end"
    )
    args = parser.parse_args()

    if args.status:
        show_status()
        return 0

    if not args.from_shards:
        if args.limit is not None or args.skip_fts:
            parser.error("--limit and --skip-fts require --from-shards")
        download_precompiled_databases()
        show_status()
        return 0

    listing = get_listing()
    inv, btih_to_magnet = load_torrent_inventory()

    with closing(sqlite3.connect(DB_PATH)) as db:
        db.executescript(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA cache_size=-131072;"
            + SCHEMA
        )
        done = {name for (name,) in db.execute("SELECT name FROM shards")}
        imported_now = 0

        for j in range(12):
            idx = 4 + j * 6
            rel_path, size = listing[idx]
            shard_name = Path(rel_path).name
            if shard_name in done:
                print(f"Skipping already imported {shard_name}", flush=True)
                continue
            if args.limit is not None and imported_now >= args.limit:
                break

            print(
                f"\n=== [{len(done) + imported_now + 1}/12] Downloading {shard_name} ({size / 1e9:.2f} GB) ===",
                flush=True,
            )
            shard_path = download_shard(idx, rel_path, size)
            try:
                import_shard(db, shard_name, shard_path, inv, btih_to_magnet)
                imported_now += 1
            finally:
                # Immediately free the ~14 GB shard folder after successful import.
                if shard_name in {
                    n for (n,) in db.execute("SELECT name FROM shards")
                }:
                    shutil.rmtree(DATA / f"tmp-shard-{idx}", ignore_errors=True)
                    print(f"Deleted temporary shard {shard_name}", flush=True)

        if imported_now > 0 and not args.skip_fts:
            build_fts(db)

        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    show_status()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
