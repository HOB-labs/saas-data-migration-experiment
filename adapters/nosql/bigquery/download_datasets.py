#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=============================================================================
NOSQL DATASET DOWNLOADER
=============================================================================
Downloads all four NoSQL datasets from their public open-data sources and
loads them into the local MongoDB instance used by the migration pipeline.

Datasets
--------
  1. sales               — MongoDB Atlas Sample Dataset (Sales Orders)
                           Collection: sales
  2. movies              — MongoDB Atlas Sample Dataset (Mflix Movies)
                           Collection: movies
  3. uk_fsa_food_hygiene — UK Food Standards Agency Food Hygiene Ratings API
                           Collection: uk_fsa_food_hygiene
  4. uk_land_registry    — UK Land Registry Price Paid Data (CSV bulk download)
                           Collection: uk_land_registry

Usage
-----
  # Download all datasets (default)
  python download_datasets.py

  # Download a single dataset
  python download_datasets.py --dataset movies

  # Download with a custom document limit (useful for testing)
  python download_datasets.py --dataset uk_land_registry --limit 50000

MongoDB connection: mongodb://localhost:27017  (DB: nosql_migration_db)
=============================================================================
"""

import argparse
import csv
import io
import json
import os
import sys
import time
import zipfile
from pathlib import Path

import pymongo
import requests
# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from data_paths import NOSQL_DATA_DIR

MONGO_URI  = os.getenv('MONGO_URI', 'mongodb://127.0.0.1:27017/')
MONGO_DB   = "nosql_migration_db"
DATA_DIR   = NOSQL_DATA_DIR
BATCH_SIZE = 5_000        # documents per MongoDB insert_many batch
DATA_DIR.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _collection(name: str):
    """Return a MongoDB collection, dropping it first for a clean load."""
    client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        client.server_info()
    except Exception as e:
        print(f"\n  ERROR: Cannot connect to MongoDB at {MONGO_URI}")
        print(f"  Details: {e}")
        print("  Please ensure MongoDB is running before re-running this script.")
        sys.exit(1)
    db   = client[MONGO_DB]
    coll = db[name]
    coll.drop()
    return client, coll


def _insert_batch(coll, docs: list, total_inserted: list):
    """Insert a batch of documents and update the running total."""
    if not docs:
        return
    coll.insert_many(docs, ordered=False)
    total_inserted[0] += len(docs)
    print(f"    Inserted {total_inserted[0]:,} documents ...", end="\r")


def _download(url: str, label: str) -> bytes:
    """Download a URL with progress, return raw bytes."""
    print(f"    Downloading {label} ...", end="", flush=True)
    t0 = time.time()
    headers = {"User-Agent": "Mozilla/5.0 (migration-pipeline/1.0)"}
    r = requests.get(url, headers=headers, timeout=180, stream=True)
    r.raise_for_status()
    buf = b""
    for chunk in r.iter_content(chunk_size=65536):
        buf += chunk
    print(f" {len(buf)/1e6:.1f} MB ({time.time()-t0:.1f}s)")
    return buf


# =============================================================================
# 1. SALES — MongoDB Atlas Sample Sales Dataset
# =============================================================================
# The Atlas sample dataset is not publicly downloadable as a raw file, but
# the data is openly available via a GitHub mirror maintained for research
# and educational use.
# Source: https://github.com/neelabalan/mongodb-sample-dataset
# Licence: MIT
# =============================================================================

SALES_URL = (
    "https://raw.githubusercontent.com/neelabalan/mongodb-sample-dataset"
    "/main/sample_supplies/sales.json"
)

def download_sales(limit: int = 0):
    print("\n[1/4] SALES (MongoDB Atlas Sample Sales)")
    client, coll = _collection("sales")

    cache = DATA_DIR / "sales.json"
    if cache.exists():
        print(f"  Using cached {cache.name}")
        raw = cache.read_bytes()
    else:
        try:
            raw = _download(SALES_URL, "sales.json")
            cache.write_bytes(raw)
        except Exception as e:
            print(f"  ERROR: {e}")
            print("  Please download sales.json manually from:")
            print("  https://github.com/neelabalan/mongodb-sample-dataset/tree/main/sample_supplies")
            print(f"  Save as: {DATA_DIR / 'sales.json'}  then re-run.")
            client.close()
            return

    # The file is newline-delimited JSON (one document per line) or a JSON array
    text = raw.decode("utf-8", errors="replace").strip()
    if text.startswith("["):
        docs = json.loads(text)
    else:
        docs = [json.loads(line) for line in text.splitlines() if line.strip()]

    if limit > 0:
        docs = docs[:limit]

    total = [0]
    batch = []
    for doc in docs:
        # Remove MongoDB ObjectId if present (not serialisable without bson)
        doc.pop("_id", None)
        batch.append(doc)
        if len(batch) >= BATCH_SIZE:
            _insert_batch(coll, batch, total)
            batch = []
    _insert_batch(coll, batch, total)

    print(f"\n  [OK] sales: {total[0]:,} documents loaded into MongoDB")
    client.close()


# =============================================================================
# 2. MOVIES — MongoDB Atlas Sample Mflix Dataset
# =============================================================================
# Source: https://github.com/neelabalan/mongodb-sample-dataset
# Licence: MIT
# =============================================================================

MOVIES_URL = (
    "https://raw.githubusercontent.com/neelabalan/mongodb-sample-dataset"
    "/main/sample_mflix/movies.json"
)

def download_movies(limit: int = 0):
    print("\n[2/4] MOVIES (MongoDB Atlas Sample Mflix)")
    client, coll = _collection("movies")

    cache = DATA_DIR / "movies.json"
    if cache.exists():
        print(f"  Using cached {cache.name}")
        raw = cache.read_bytes()
    else:
        try:
            raw = _download(MOVIES_URL, "movies.json")
            cache.write_bytes(raw)
        except Exception as e:
            print(f"  ERROR: {e}")
            print("  Please download movies.json manually from:")
            print("  https://github.com/neelabalan/mongodb-sample-dataset/tree/main/sample_mflix")
            print(f"  Save as: {DATA_DIR / 'movies.json'}  then re-run.")
            client.close()
            return

    text = raw.decode("utf-8", errors="replace").strip()
    if text.startswith("["):
        docs = json.loads(text)
    else:
        docs = [json.loads(line) for line in text.splitlines() if line.strip()]

    if limit > 0:
        docs = docs[:limit]

    total = [0]
    batch = []
    for doc in docs:
        doc.pop("_id", None)
        batch.append(doc)
        if len(batch) >= BATCH_SIZE:
            _insert_batch(coll, batch, total)
            batch = []
    _insert_batch(coll, batch, total)

    print(f"\n  [OK] movies: {total[0]:,} documents loaded into MongoDB")
    client.close()


# =============================================================================
# 3. UK FSA FOOD HYGIENE RATINGS
# =============================================================================
# Source : Food Standards Agency (FSA) Open Data API
# URL    : https://api.ratings.food.gov.uk/
# Licence: Open Government Licence v3.0
# The API returns paginated JSON — we page through all establishments.
# =============================================================================

FSA_API_BASE    = "https://api.ratings.food.gov.uk"
FSA_PAGE_SIZE   = 5_000
FSA_HEADERS     = {
    "x-api-version": "2",
    "Accept":        "application/json",
    "User-Agent":    "migration-pipeline/1.0",
}


def _fsa_get_authorities() -> list:
    """Fetch the full list of FSA local authorities."""
    url = f"{FSA_API_BASE}/Authorities"
    resp = requests.get(url, headers=FSA_HEADERS, timeout=60)
    resp.raise_for_status()
    return resp.json().get("authorities", [])


def download_uk_fsa_food_hygiene(limit: int = 0):
    print("\n[3/4] UK FSA FOOD HYGIENE RATINGS")
    client, coll = _collection("uk_fsa_food_hygiene")

    cache = DATA_DIR / "uk_fsa_food_hygiene.jsonl"
    total = [0]

    # Guard: a valid cache must exist AND contain at least one parseable JSON
    # line.  A file created by a previously failed run (e.g. 0-byte or only
    # whitespace/newlines) is treated as missing so we re-download.
    def _cache_has_valid_json(path: Path) -> bool:
        if not path.exists():
            return False
        try:
            with open(path, "r", encoding="utf-8") as fh:
                for ln in fh:
                    ln = ln.strip()
                    if ln:
                        json.loads(ln)   # raises if not valid JSON
                        return True
        except Exception:
            pass
        return False

    cache_valid = _cache_has_valid_json(cache)

    if cache_valid:
        print(f"  Using cached {cache.name}")
        batch = []
        with open(cache, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    doc = json.loads(line)
                except json.JSONDecodeError:
                    continue   # skip any corrupt lines
                doc.pop("_id", None)
                batch.append(doc)
                if len(batch) >= BATCH_SIZE:
                    _insert_batch(coll, batch, total)
                    batch = []
                if limit > 0 and total[0] >= limit:
                    break
        _insert_batch(coll, batch, total)
    else:
        # Remove any stale/corrupt cache file before writing a fresh one.
        if cache.exists():
            cache.unlink()

        # The FSA API no longer allows unfiltered /Establishments requests
        # (returns HTTP 403 "CPU intensive query").  The documented workaround
        # is to filter by LocalAuthorityId.  We first fetch all authorities,
        # then page through each one's establishments.
        try:
            authorities = _fsa_get_authorities()
        except Exception as e:
            print(f"\n    ERROR: Could not fetch FSA authorities: {e}")
            client.close()
            return

        total_authorities = len(authorities)
        print(f"  Fetching establishments from {total_authorities} local authorities ...")

        with open(cache, "w", encoding="utf-8") as cache_f:
            for auth_idx, authority in enumerate(authorities, start=1):
                auth_id   = authority["LocalAuthorityId"]
                auth_name = authority["Name"]
                page_num  = 1

                while True:
                    url = (
                        f"{FSA_API_BASE}/Establishments"
                        f"?localAuthorityId={auth_id}"
                        f"&pageSize={FSA_PAGE_SIZE}&pageNumber={page_num}"
                    )
                    try:
                        resp = requests.get(url, headers=FSA_HEADERS, timeout=60)
                        resp.raise_for_status()
                        data = resp.json()
                    except Exception as e:
                        print(
                            f"\n    Warning: FSA API error for authority "
                            f"{auth_name} (id={auth_id}) page {page_num}: {e}"
                        )
                        break

                    establishments = data.get("establishments", [])
                    if not establishments:
                        break

                    batch = []
                    for doc in establishments:
                        doc.pop("_id", None)
                        cache_f.write(json.dumps(doc, default=str) + "\n")
                        batch.append(doc)
                        if len(batch) >= BATCH_SIZE:
                            _insert_batch(coll, batch, total)
                            batch = []
                        if limit > 0 and (total[0] + len(batch)) >= limit:
                            break

                    _insert_batch(coll, batch, total)

                    print(
                        f"    Authority {auth_idx}/{total_authorities}: {auth_name:<35} "
                        f"| {total[0]:,} establishments so far ...",
                        end="\r",
                    )

                    if limit > 0 and total[0] >= limit:
                        break

                    meta        = data.get("meta", {})
                    total_count = meta.get("totalCount", 0)
                    if len(establishments) < FSA_PAGE_SIZE or total[0] >= total_count:
                        break

                    page_num += 1
                    time.sleep(0.1)   # polite rate limiting

                if limit > 0 and total[0] >= limit:
                    break

                time.sleep(0.1)   # polite rate limiting between authorities

    print(f"\n  [OK] uk_fsa_food_hygiene: {total[0]:,} documents loaded into MongoDB")
    client.close()


# =============================================================================
# 4. UK LAND REGISTRY PRICE PAID DATA
# =============================================================================
# Source : HM Land Registry (UK Government)
# URL    : https://www.gov.uk/government/statistical-data-sets/price-paid-data
# Licence: Open Government Licence v3.0
# The complete dataset is ~5.5 GB; we download the most recent full year by
# default (2025, ~150 MB).  Pass --limit 0 to load the complete dataset.
# Note: the S3 bucket moved from prod. to prod2. in 2025.
# =============================================================================

LR_S3_BASE = (
    "http://prod2.publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com"
)
# Complete dataset (all years, ~5.5 GB)
LR_COMPLETE_URL = f"{LR_S3_BASE}/pp-complete.csv"
# Most recent full year (~150 MB, much faster)
LR_CURRENT_URL  = f"{LR_S3_BASE}/pp-2025.csv"

LR_COLUMNS = [
    "transaction_id", "price", "date_of_transfer", "postcode",
    "property_type", "old_new", "duration", "paon", "saon",
    "street", "locality", "town_city", "district", "county",
    "ppd_category_type", "record_status",
]


def _download_lr_to_file(url: str, label: str, dest: Path) -> None:
    """Stream a Land Registry CSV directly to disk (avoids loading ~GB into RAM)."""
    print(f"    Downloading {label} ...", end="", flush=True)
    t0 = time.time()
    headers = {"User-Agent": "Mozilla/5.0 (migration-pipeline/1.0)"}
    # 10-minute timeout for the complete ~5.5 GB file; 5 min for yearly files
    timeout = 600 if "complete" in label else 300
    with requests.get(url, headers=headers, timeout=timeout, stream=True) as r:
        r.raise_for_status()
        total_bytes = 0
        with open(dest, "wb") as fh:
            for chunk in r.iter_content(chunk_size=1 << 20):  # 1 MB chunks
                fh.write(chunk)
                total_bytes += len(chunk)
                print(
                    f"\r    Downloading {label} ... {total_bytes/1e6:.0f} MB",
                    end="",
                    flush=True,
                )
    print(f" ({time.time()-t0:.0f}s)")


def download_uk_land_registry(limit: int = 500_000):
    print("\n[4/4] UK LAND REGISTRY PRICE PAID DATA")
    client, coll = _collection("uk_land_registry")

    # Use current-year file unless limit=0 (full dataset requested)
    use_complete = (limit == 0)
    url   = LR_COMPLETE_URL if use_complete else LR_CURRENT_URL
    label = "Land Registry (complete ~5.5 GB)" if use_complete else "Land Registry 2025 (~150 MB)"
    cache = DATA_DIR / ("lr_complete.csv" if use_complete else "lr_2025.csv")
    total = [0]

    # Guard: a valid cache must be non-empty (CSV files are never 0-byte if good)
    cache_valid = cache.exists() and cache.stat().st_size > 1024

    if not cache_valid:
        # Remove any stale/partial file before streaming a fresh one
        if cache.exists():
            cache.unlink()
        try:
            _download_lr_to_file(url, label, cache)
        except Exception as e:
            print(f"\n  ERROR: {e}")
            print("  Please download the CSV manually from:")
            print("  https://www.gov.uk/government/statistical-data-sets/price-paid-data")
            print(f"  Save as: {cache}  then re-run.")
            if cache.exists():
                cache.unlink()   # remove partial download
            client.close()
            return
    else:
        print(f"  Using cached {cache.name}")

    # Stream-parse the CSV directly from disk — avoids loading the whole file
    # into RAM (important for the 5.5 GB complete dataset).
    batch = []
    count = 0

    with open(cache, "r", encoding="latin-1", errors="replace") as fh:
        reader = csv.reader(fh)
        for row in reader:
            if not row:
                continue
            if len(row) < len(LR_COLUMNS):
                row += [""] * (len(LR_COLUMNS) - len(row))
            doc = dict(zip(LR_COLUMNS, row[:len(LR_COLUMNS)]))
            try:
                doc["price"] = int(doc["price"])
            except (ValueError, TypeError):
                pass
            batch.append(doc)
            count += 1

            if len(batch) >= BATCH_SIZE:
                _insert_batch(coll, batch, total)
                batch = []

            if limit > 0 and count >= limit:
                break

    _insert_batch(coll, batch, total)

    print(f"\n  [OK] uk_land_registry: {total[0]:,} documents loaded into MongoDB")
    client.close()


# =============================================================================
# ORCHESTRATOR
# =============================================================================

DATASET_FUNCS = {
    "sales":               download_sales,
    "movies":              download_movies,
    "uk_fsa_food_hygiene": download_uk_fsa_food_hygiene,
    "uk_land_registry":    download_uk_land_registry,
}


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Download all NoSQL datasets and load them into MongoDB.\n"
            "Datasets: sales, movies, uk_fsa_food_hygiene, uk_land_registry"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--dataset",
        choices=list(DATASET_FUNCS.keys()),
        default=None,
        help="Dataset to download (default: all).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help=(
            "Max documents to load per collection (0 = no limit, default: 0).\n"
            "Recommended for testing: --limit 10000"
        ),
    )
    args = parser.parse_args()

    datasets = [args.dataset] if args.dataset else list(DATASET_FUNCS.keys())

    print("=" * 70)
    print("  NOSQL DATASET DOWNLOADER")
    print(f"  Datasets : {', '.join(datasets)}")
    print(f"  Doc limit: {'unlimited' if args.limit == 0 else f'{args.limit:,}'}")
    print(f"  MongoDB  : {MONGO_URI}  /  DB: {MONGO_DB}")
    print("=" * 70)

    for ds in datasets:
        print(f"\n{'─' * 70}")
        print(f"  Dataset    : {ds}")
        print(f"  Collection : {ds}")
        print(f"{'─' * 70}")
        try:
            DATASET_FUNCS[ds](limit=args.limit)
        except Exception as e:
            print(f"\n  ERROR loading {ds}: {e}")
            import traceback
            traceback.print_exc()

    print("\n" + "=" * 70)
    print("  All NoSQL datasets downloaded and loaded into MongoDB.")
    print(f"  Database : {MONGO_DB}")
    print("  You can now run the migration pipeline.")
    print("=" * 70)


if __name__ == "__main__":
    main()
