# booksearch-bundle

Self-contained bundle for searching books by **MD5** or **name** across Anna's Archive, Z-Library 3, and LibGen, then selectively downloading or seeding them via **qBittorrent-nox**.

## What's included

* `search_books.py` — Interactive `curses` TUI + CLI searcher with qBittorrent-nox selective single-file download (`Enter`), local file seeding (`s`), and `.zip`/archive warnings.
  * Defaults: `--qb-url http://127.0.0.1:8080`, username `admin` (override with `QB_URL`, `QB_USER`, `QB_PASS`).
  * Searches the installed Anna's Archive, Z-Library, and LibGen catalogs directly. If present, `books_torrents.db` is also searched as an optional supplemental index, but is not required.
  * Use `--plain` or `--json` for non-interactive output.
* `setup_databases.py` — Interactive chooser showing pinned magnet links, sizes, and free disk space so you can download only the databases you want.
* `sync_aa_compact.py` — By default, downloads the precompiled `.db` files from `sql.torrent` and moves them from its `sql/` folder into the repository root. Use `--from-shards` to opt out and build `aa_files.db` from Anna's Archive `files` shards instead (~14 GB temporary space per shard, ~14 GiB final for all 12); each shard is deleted after import. The torrent download resumes from `.tmp-sql-torrent` if interrupted and will not overwrite existing `.db` files.
* `aa-index/torrents.json` & `aa-index/aa_derived_mirror_metadata_20260208.torrent` — Pinned torrent inventory (25,505 entries) and metadata manifest.

## Quick start

```sh
python3 setup_databases.py --magnets   # view pinned magnet links
python3 setup_databases.py             # interactively pick databases to build

python3 search_books.py "left hand of darkness"
python3 search_books.py 87b17fe29c0d2f1c49472cf3b218f9db
python3 search_books.py --seed /path/to/your/book.epub
```

## Dependencies

* Python 3.11+ with SQLite FTS5
* `duckdb` (for `zlib3.py build`)
* `orjson` (recommended for faster `aa_files.db` shard import)
* `aria2c` (for BitTorrent database downloads)




## AI disclosure

Anna's archive is currently kinda dead, so ......

Yeah, ok it's pretty much 99% vibecoded
