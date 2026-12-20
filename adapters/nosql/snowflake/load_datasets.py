#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
load_datasets.py — MongoDB Dataset Loader (Fixed EJSON Parser)
==============================================================
Loads the following datasets into a local MongoDB instance:
  1. MongoDB Sample Sales     (datasets/sales.json)
  2. MongoDB Sample Movies    (datasets/movies.json)
  3. UK Land Registry         (datasets/pp-2022.csv + datasets/pp-2023.csv)

The MongoDB sample files use Extended JSON (EJSON) format with $oid, $date,
$numberDecimal etc. This script uses bson.json_util to parse them correctly.

Usage:
  python3 load_datasets.py
"""

import csv
import json
import os
import sys
from datetime import datetime
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from data_paths import NOSQL_DATA_DIR

import pymongo

# ── Try to import bson's EJSON parser (comes with pymongo) ──────────────────
try:
    from bson import json_util as bson_json
    BSON_AVAILABLE = True
except ImportError:
    BSON_AVAILABLE = False

MONGO_URI = os.getenv('MONGO_URI', 'mongodb://127.0.0.1:27017/')
MONGO_DB  = "nosql_migration_db"
DATASETS_DIR = NOSQL_DATA_DIR


def parse_ejson_line(line: str) -> dict | None:
    """
    Parse a single line of Extended JSON using bson.json_util if available,
    otherwise fall back to stripping $-prefixed type wrappers manually.
    """
    line = line.strip()
    if not line:
        return None
    try:
        if BSON_AVAILABLE:
            return bson_json.loads(line)
        else:
            return _manual_ejson_parse(json.loads(line))
    except Exception:
        return None


def _manual_ejson_parse(obj):
    """
    Recursively convert EJSON type wrappers to plain Python types.
    Handles: $oid, $date/$numberLong, $numberDecimal, $numberInt, $numberDouble
    """
    if isinstance(obj, dict):
        # ObjectId
        if "$oid" in obj:
            return str(obj["$oid"])
        # Date
        if "$date" in obj:
            val = obj["$date"]
            if isinstance(val, dict) and "$numberLong" in val:
                ms = int(val["$numberLong"])
                try:
                    return datetime.utcfromtimestamp(ms / 1000).isoformat()
                except Exception:
                    return ms
            if isinstance(val, (int, float)):
                try:
                    return datetime.utcfromtimestamp(val / 1000).isoformat()
                except Exception:
                    return val
            return str(val)
        # Decimal128
        if "$numberDecimal" in obj:
            try:
                return float(obj["$numberDecimal"])
            except Exception:
                return obj["$numberDecimal"]
        # NumberInt
        if "$numberInt" in obj:
            try:
                return int(obj["$numberInt"])
            except Exception:
                return obj["$numberInt"]
        # NumberLong
        if "$numberLong" in obj:
            try:
                return int(obj["$numberLong"])
            except Exception:
                return obj["$numberLong"]
        # NumberDouble
        if "$numberDouble" in obj:
            try:
                return float(obj["$numberDouble"])
            except Exception:
                return obj["$numberDouble"]
        # Recurse into regular dict
        return {k: _manual_ejson_parse(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [_manual_ejson_parse(i) for i in obj]
    else:
        return obj


def load_json_dataset(collection, filepath: Path, label: str):
    """Load an EJSON / NDJSON file into a MongoDB collection."""
    if not filepath.exists():
        print(f"  Skipping {filepath} (not found)")
        return 0

    print(f"  Loading {filepath.name} ...")
    docs, errors, inserted = [], 0, 0
    batch_size = 500

    with open(filepath, "r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, 1):
            doc = parse_ejson_line(line)
            if doc is None:
                errors += 1
                continue

            # Remove _id so MongoDB generates a clean one
            doc.pop("_id", None)
            docs.append(doc)

            if len(docs) >= batch_size:
                try:
                    collection.insert_many(docs, ordered=False)
                    inserted += len(docs)
                except Exception as e:
                    # Partial batch failure — count what got through
                    if hasattr(e, "details") and "nInserted" in e.details:
                        inserted += e.details["nInserted"]
                    errors += 1
                docs = []

    # Insert remaining docs
    if docs:
        try:
            collection.insert_many(docs, ordered=False)
            inserted += len(docs)
        except Exception as e:
            if hasattr(e, "details") and "nInserted" in e.details:
                inserted += e.details["nInserted"]
            errors += 1

    print(f"  {label}: {inserted:,} documents loaded ({errors} errors)")
    return inserted


def load_land_registry(collection):
    """Load UK Land Registry Price Paid CSV files."""
    files = [DATASETS_DIR / "pp-2022.csv", DATASETS_DIR / "pp-2023.csv"]
    columns = [
        "transaction_id", "price", "deed_date", "postcode",
        "property_type", "old_new", "duration",
        "paon", "saon", "street", "locality",
        "town_city", "district", "county",
        "ppd_category", "record_status"
    ]

    total = 0
    for filepath in files:
        if not filepath.exists():
            print(f"  Skipping {filepath.name} (not found)")
            continue

        print(f"  Loading {filepath.name} ...")
        docs, inserted = [], 0
        batch_size = 2000

        with open(filepath, "r", encoding="utf-8", errors="replace") as f:
            reader = csv.reader(f)
            for row in reader:
                if len(row) < len(columns):
                    continue
                doc = dict(zip(columns, row))
                # Convert price to integer
                try:
                    doc["price"] = int(doc["price"])
                except (ValueError, TypeError):
                    pass
                docs.append(doc)

                if len(docs) >= batch_size:
                    try:
                        collection.insert_many(docs, ordered=False)
                        inserted += len(docs)
                    except Exception:
                        pass
                    docs = []

        if docs:
            try:
                collection.insert_many(docs, ordered=False)
                inserted += len(docs)
            except Exception:
                pass

        print(f"  {filepath.name}: {inserted:,} documents loaded")
        total += inserted

    print(f"  Land Registry total: {total:,} documents")
    return total


def main():
    # ── Connect to MongoDB ───────────────────────────────────────────────────
    try:
        client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        client.admin.command("ping")
        print("Connected to MongoDB.\n")
    except Exception as e:
        print(f"ERROR: Cannot connect to MongoDB at {MONGO_URI}")
        print(f"  {e}")
        print("\nStart MongoDB first:")
        print("  macOS (Homebrew): brew services start mongodb-community")
        print("  Linux:            sudo systemctl start mongod")
        sys.exit(1)

    db = client[MONGO_DB]

    # ── 1. Sales ─────────────────────────────────────────────────────────────
    print("1. MongoDB Sample Sales")
    db.sales.drop()
    load_json_dataset(db.sales, DATASETS_DIR / "sales.json", "Sales")

    # ── 2. Movies ────────────────────────────────────────────────────────────
    print("\n2. MongoDB Sample Movies")
    db.movies.drop()
    load_json_dataset(db.movies, DATASETS_DIR / "movies.json", "Movies")

    # ── 3. UK Land Registry ──────────────────────────────────────────────────
    print("\n3. UK Land Registry Price Paid")
    db.uk_land_registry.drop()
    load_land_registry(db.uk_land_registry)

    # ── 4. FSA reminder ──────────────────────────────────────────────────────
    print("\n4. UK FSA Food Hygiene — run load_fsa_data.py separately")

    # ── Verification ─────────────────────────────────────────────────────────
    print("\nVerification:")
    for col_name in ["sales", "movies", "uk_fsa_food_hygiene", "uk_land_registry"]:
        count = db[col_name].count_documents({})
        print(f"  {col_name}: {count:,} documents")

    client.close()
    print("\nAll datasets loaded.")


if __name__ == "__main__":
    main()
