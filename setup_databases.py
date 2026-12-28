#!/usr/bin/env python3
"""Interactive database setup & magnet chooser for booksearch-bundle.

Lets you choose which book catalogs to download/build, shows exact sizes and
magnet links, and cleans up temporary ~14 GB shards after compacting.

Usage:
    python3 setup_databases.py              # interactive chooser
    python3 setup_databases.py --magnets    # print all pinned magnet links & exit
    python3 setup_databases.py --status     # show installed databases & sizes
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
AA_INDEX = ROOT / "aa-index"

# Pinned February 2026 Anna's Archive derived mirror metadata release.
AA_META_BTIH = "2eafbb69cd213f597171e73d58fa5b6d162c8248"
AA_META_NAME = "aa_derived_mirror_metadata_20260208.torrent"
AA_META_MAGNET = (
    f"magnet:?xt=urn:btih:{AA_META_BTIH}"
    f"&dn={AA_META_NAME}"
    "&tr=udp://tracker.opentrackr.org:1337/announce"
)

CATALOGS = [
    {
        "key": "1",
        "name": "Z-Library 3 (Aug 2022–Aug 2023)",
        "output": "zlib3.db",
        "records": "2.63M books",
        "download": "HTTPS (HuggingFace Parquet, verified SHA-256)",
        "magnet": None,
        "needs_aria2": False,
        "notes": "No BitTorrent needed. Fast (~1–2 min).",
    },
    {
        "key": "2",
        "name": "LibGen.rs (fiction + nonfiction) + zlib3 torrent links",
        "output": "libgen.db + zlib3_files.db",
        "records": "7.67M LibGen + 1.92M zlib3 links",
        "download": "~1.8 GiB via BitTorrent",
        "magnet": AA_META_MAGNET,
        "needs_aria2": True,
        "notes": "Downloads selected MariaDB tables from aa_derived_mirror_metadata_20260208.",
    },
    {
        "key": "3",
        "name": "Anna's Archive native files — 1 shard (quick test)",
        "output": "aa_files.db (partial, 1/12)",
        "records": "~5.3M unique MD5 books (incl. post-2023 Z-Lib, IA, AA uploads)",
        "download": "~14 GB temp via BitTorrent (deleted after import)",
        "magnet": AA_META_MAGNET,
        "needs_aria2": True,
        "notes": "Compacts into ~1.2 GiB SQLite DB with FTS5.",
    },
    {
        "key": "4",
        "name": "Anna's Archive native files — ALL 12 shards (full compact index)",
        "output": "aa_files.db (12/12)",
        "records": "~63.6M unique MD5 books (incl. post-2023 Z-Lib, LibGen.li, IA, AA uploads)",
        "download": "~167 GB total, 1 shard (~14 GB) at a time (deleted after each import)",
        "magnet": AA_META_MAGNET,
        "needs_aria2": True,
        "notes": "Compacts to ~14 GiB final SQLite DB. Resumable.",
    },
]


def _size_str(path: Path) -> str:
    if not path.is_file():
        return "not installed"
    b = path.stat().st_size
    if b >= 1024**3:
        return f"{b / (1024**3):.2f} GiB"
    return f"{b / (1024**2):.1f} MiB"


def show_status() -> None:
    print("Installed databases in", ROOT)
    for name in ("aa_files.db", "books_torrents.db", "zlib3.db", "zlib3_files.db", "libgen.db"):
        print(f"  {name:20s} {_size_str(ROOT / name)}")
    print(f"\nMetadata torrent:     {_size_str(AA_INDEX / AA_META_NAME)}")
    print(f"torrents.json:        {_size_str(AA_INDEX / 'torrents.json')}")
    free_gib = shutil.disk_usage(ROOT).free / (1024**3)
    print(f"Free disk space:      {free_gib:.1f} GiB")


def show_magnets() -> None:
    print("=== Pinned Database Magnet Links ===\n")
    print("1. Anna's Archive Derived Mirror Metadata (2026-02-08)")
    print("   Contains: LibGen.rs MariaDB tables, zlib3_files links, and all 12 files shards")
    print(f"   BTIH:     {AA_META_BTIH}")
    print(f"   Magnet:   {AA_META_MAGNET}\n")
    print("2. Z-Library 3 (Aug 2022–Aug 2023)")
    print("   Source:   HTTPS Parquet from HuggingFace (see zlib3_source.json, no torrent)")
    print("   Command:  python3 zlib3.py build\n")
    print("3. Full torrent inventory (torrents.json, 25,505 entries)")
    print("   Included: aa-index/torrents.json")
    print("   Archive:  https://web.archive.org/web/20261210013814id_/https://annas-archive.gl/dyn/torrents.json")


def run_cmd(cmd: list[str]) -> int:
    print(f"\n>>> {' '.join(cmd)}\n", flush=True)
    return subprocess.call(cmd, cwd=ROOT)


def require_aria2() -> bool:
    if shutil.which("aria2c"):
        return True
    print(
        "\nERROR: aria2c is not installed. Install it first (e.g. sudo pacman -S aria2 or sudo apt install aria2).",
        file=sys.stderr,
    )
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--status", action="store_true", help="Show installed DB status")
    parser.add_argument("--magnets", action="store_true", help="Print magnet links and exit")
    args = parser.parse_args()

    if args.status:
        show_status()
        return 0
    if args.magnets:
        show_magnets()
        return 0

    show_status()
    print("\n=== Choose databases to download & build ===\n")
    for c in CATALOGS:
        print(f"  [{c['key']}] {c['name']}")
        print(f"      Output:   {c['output']}")
        print(f"      Size:     {c['records']} · {c['download']}")
        if c["magnet"]:
            print(f"      Magnet:   {c['magnet']}")
        print(f"      Note:     {c['notes']}\n")
    print("  [m] Print magnet links only (no downloads)")
    print("  [q] Quit\n")

    choice = input("Enter choices separated by spaces (e.g. '1 2' or '4'): ").strip().lower()
    if not choice or choice == "q":
        return 0
    if choice == "m":
        print()
        show_magnets()
        return 0

    picks = set(choice.replace(",", " ").split())
    py = sys.executable

    if "1" in picks:
        if (ROOT / "zlib3.db").exists():
            print("zlib3.db already exists, skipping.")
        else:
            rc = run_cmd([py, "zlib3.py", "build"])
            if rc != 0:
                return rc

    if "2" in picks:
        if not require_aria2():
            return 1
        rc = run_cmd([py, "aa_sync.py", "tables"])
        if rc != 0:
            return rc
        if not (ROOT / "libgen.db").exists():
            rc = run_cmd([py, "libgen.py", "build"])
            if rc != 0:
                return rc
        zfile = (
            ROOT
            / "aa-index/native/aa_derived_mirror_metadata_20260208/mariadb"
            / "allthethings.annas_archive_meta__aacid__zlib3_files.00000.dat.gz"
        )
        if (ROOT / "zlib3.db").exists() and not (ROOT / "zlib3_files.db").exists() and zfile.is_file():
            rc = run_cmd([py, "zlib3.py", "map", str(zfile), "aa-index/torrents.json"])
            if rc != 0:
                return rc

    if "4" in picks:
        if not require_aria2():
            return 1
        rc = run_cmd([py, "sync_aa_compact.py"])
        if rc != 0:
            return rc
    elif "3" in picks:
        if not require_aria2():
            return 1
        rc = run_cmd([py, "sync_aa_compact.py", "--limit", "1"])
        if rc != 0:
            return rc

    print("\n=== Done ===")
    show_status()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
