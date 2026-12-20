#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=============================================================================
SQL DATASET DOWNLOADER
=============================================================================
Downloads all four SQL datasets from their public open-data sources and
loads them into the local MySQL instance used by the migration pipeline.

Datasets
--------
  1. chicago_taxi      — City of Chicago Open Data Portal (direct CSV export)
                         DB: chicago_taxi_legacy
  2. stats19           — UK Road Safety Data, Dept for Transport (GOV.UK)
                         DB: stats19_legacy
  3. nhs_pca           — NHS Prescription Cost Analysis Monthly Data (NHSBSA)
                         Replaces retired NHS EPD dataset
                         DB: nhs_pca_legacy
  4. companies_house   — Companies House Free Data Product (UK Gov)
                         DB: companies_house_legacy

Usage
-----
  # Download all datasets (default)
  python download_datasets.py

  # Download a single dataset
  python download_datasets.py --dataset stats19

  # Download with a custom row limit (useful for testing)
  python download_datasets.py --dataset chicago_taxi --limit 50000

MySQL connection:
  Reads DB_CONFIG from config.py by default.
  Override via environment variables (set by setup_mysql.sh):
    MYSQL_HOST, MYSQL_PORT, MYSQL_USER, MYSQL_PASSWORD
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

import pandas as pd
import requests
import sqlalchemy
from sqlalchemy import create_engine, text

# ---------------------------------------------------------------------------
# Import DB_CONFIG from config.py (same directory)
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from config import DB_CONFIG
from data_paths import SQL_DATA_DIR

# ---------------------------------------------------------------------------
# Connection config — env vars from setup_mysql.sh override config.py
# ---------------------------------------------------------------------------
_CFG = {
    "host":     os.environ.get("MYSQL_HOST",     DB_CONFIG.get("host",     "127.0.0.1")),
    "port":     int(os.environ.get("MYSQL_PORT", DB_CONFIG.get("port",     3307))),
    "user":     os.environ.get("MYSQL_USER",     DB_CONFIG.get("user",     "root")),
    "user-configured": os.environ.get("MYSQL_PASSWORD", DB_CONFIG.get("user-configured", "user-configured")),
}

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
DATA_DIR   = SQL_DATA_DIR   # shared cache for downloaded SQL source files
CHUNK_SIZE = 10_000          # rows per MySQL insert batch
DATA_DIR.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _engine(db_name: str):
    """Return a SQLAlchemy engine for the given MySQL database (auto-created)."""
    root_url = (
        f"mysql+pymysql://{_CFG['user']}:{_CFG['user-configured']}"
        f"@{_CFG['host']}:{_CFG['port']}/"
    )
    root_engine = create_engine(root_url)
    with root_engine.connect() as conn:
        conn.execute(text(
            f"CREATE DATABASE IF NOT EXISTS `{db_name}` "
            f"CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
        ))
        conn.commit()
    root_engine.dispose()

    url = (
        f"mysql+pymysql://{_CFG['user']}:{_CFG['user-configured']}"
        f"@{_CFG['host']}:{_CFG['port']}/{db_name}"
        f"?charset=utf8mb4"
    )
    return create_engine(url, pool_pre_ping=True)


def _load_df(engine, df: pd.DataFrame, table: str, if_exists: str = "replace"):
    """Write a DataFrame to MySQL in chunks.
    Skips silently if the DataFrame is empty — the table was already created
    by setup_mysql.sh so there is no need to push an empty schema."""
    if df.empty:
        print(f"    Skipping `{table}` — no rows to load.")
        return
    total = len(df)
    print(f"    Loading {total:,} rows → `{table}` ...", end="", flush=True)
    t0 = time.time()
    df.to_sql(
        table, engine,
        if_exists=if_exists,
        index=False,
        chunksize=CHUNK_SIZE,
        method="multi",
    )
    print(f" done ({time.time()-t0:.1f}s)")


def _load_df_ignore(engine, df: pd.DataFrame, table: str):
    """Insert rows using INSERT IGNORE so re-runs skip duplicates silently.
    Used for small lookup tables (payment_methods, companies, community_areas)
    that have a PRIMARY KEY and may already exist from a previous run."""
    if df.empty:
        print(f"    Skipping `{table}` — no rows to load.")
        return
    total = len(df)
    print(f"    Loading {total:,} rows → `{table}` (INSERT IGNORE) ...", end="", flush=True)
    t0 = time.time()
    cols = ", ".join(f"`{c}`" for c in df.columns)
    placeholders = ", ".join(["%s"] * len(df.columns))
    sql = f"INSERT IGNORE INTO `{table}` ({cols}) VALUES ({placeholders})"
    # Use raw pymysql connection for INSERT IGNORE (SQLAlchemy text() doesn't
    # support %s positional params the same way pymysql does natively).
    raw_conn = engine.raw_connection()
    try:
        cursor = raw_conn.cursor()
        for i in range(0, total, CHUNK_SIZE):
            chunk = df.iloc[i:i + CHUNK_SIZE]
            rows = [tuple(
                bool(v) if isinstance(v, (bool, )) else
                (None if (isinstance(v, float) and __import__('math').isnan(v)) else v)
                for v in row
            ) for row in chunk.itertuples(index=False, name=None)]
            cursor.executemany(sql, rows)
        raw_conn.commit()
        cursor.close()
    finally:
        raw_conn.close()
    print(f" done ({time.time()-t0:.1f}s)")


# Browser-like headers — required by NHSBSA and some other UK gov servers
# that return 403 on plain Python requests without a proper User-Agent.
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-GB,en;q=0.5",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
}


def _download(url: str, label: str, extra_headers: dict = None) -> bytes:
    """Download a URL with a progress indicator, return raw bytes.
    Uses browser-like headers to avoid 403 responses from servers
    that block plain Python/requests User-Agents.
    Streams in 64 KB chunks to avoid loading large files into RAM at once."""
    print(f"    Downloading {label} ...", end="", flush=True)
    t0 = time.time()
    hdrs = {**_HEADERS, **(extra_headers or {})}
    r = requests.get(url, headers=hdrs, timeout=600, stream=True)
    r.raise_for_status()
    chunks = []
    total_bytes = 0
    for chunk in r.iter_content(chunk_size=65536):
        if chunk:
            chunks.append(chunk)
            total_bytes += len(chunk)
    buf = b"".join(chunks)
    print(f" {total_bytes/1e6:.1f} MB ({time.time()-t0:.1f}s)")
    return buf


def _stream_csv_to_file(url: str, label: str, dest: Path,
                        extra_headers: dict = None) -> None:
    """Stream a large CSV directly to disk without loading it into RAM.
    Prints a progress indicator every 50 MB. Raises on HTTP error.
    This is the correct approach for files > 200 MB (e.g. Chicago Taxi ~2 GB)."""
    print(f"    Streaming {label} to {dest.name} ...", end="", flush=True)
    t0 = time.time()
    hdrs = {**_HEADERS, **(extra_headers or {})}
    r = requests.get(url, headers=hdrs, timeout=600, stream=True)
    r.raise_for_status()
    total_bytes = 0
    last_report = 0
    with open(dest, "wb") as fh:
        for chunk in r.iter_content(chunk_size=131072):   # 128 KB chunks
            if chunk:
                fh.write(chunk)
                total_bytes += len(chunk)
                if total_bytes - last_report >= 50_000_000:   # report every 50 MB
                    print(f" {total_bytes/1e6:.0f}MB", end="", flush=True)
                    last_report = total_bytes
    print(f" done — {total_bytes/1e6:.1f} MB total ({time.time()-t0:.1f}s)")


# =============================================================================
# 1. CHICAGO TAXI TRIPS
# =============================================================================
# Source : City of Chicago Open Data Portal — Socrata OData/JSON API
# Licence: Public Domain (City of Chicago)
# Tables : trips, payment_methods, companies, community_areas, trip_locations
#
# Strategy:
#   Primary   — Socrata JSON API (paginated, most flexible)
#   Fallback  — Socrata CSV export (single request, more reliable on slow nets)
# =============================================================================

# Chicago Taxi — dataset IDs
CHICAGO_TRIPS_ID = "wrvz-psew"
CHICAGO_AREAS_ID = "igwz-8jzy"

# Direct rows.csv export endpoint — works reliably even when the Socrata
# API (resource/*.json) times out due to rate limiting.
CHICAGO_TRIPS_CSV_URL = (
    "https://data.cityofchicago.org/api/views/wrvz-psew/rows.csv"
    "?accessType=DOWNLOAD&bom=true"
)
CHICAGO_AREAS_CSV_URL = (
    "https://data.cityofchicago.org/api/views/igwz-8jzy/rows.csv"
    "?accessType=DOWNLOAD&bom=true"
)

# Columns we want to keep from the full export
CHICAGO_KEEP_COLS = [
    "Trip ID", "Taxi ID", "Trip Start Timestamp", "Trip End Timestamp",
    "Trip Seconds", "Trip Miles", "Pickup Community Area", "Dropoff Community Area",
    "Pickup Centroid Latitude", "Pickup Centroid Longitude",
    "Dropoff Centroid Latitude", "Dropoff Centroid Longitude",
    "Fare", "Tips", "Tolls", "Extras", "Trip Total", "Payment Type", "Company",
]

# Mapping from raw CSV column names → DB column names
CHICAGO_RENAME = {
    "Trip ID":                       "trip_id",
    "Taxi ID":                       "taxi_id",
    "Trip Start Timestamp":          "trip_start_timestamp",
    "Trip End Timestamp":            "trip_end_timestamp",
    "Trip Seconds":                  "trip_seconds",
    "Trip Miles":                    "trip_miles",
    "Pickup Community Area":         "pickup_community_area",
    "Dropoff Community Area":        "dropoff_community_area",
    "Pickup Centroid Latitude":      "pickup_centroid_latitude",
    "Pickup Centroid Longitude":     "pickup_centroid_longitude",
    "Dropoff Centroid Latitude":     "dropoff_centroid_latitude",
    "Dropoff Centroid Longitude":    "dropoff_centroid_longitude",
    "Fare":                          "fare",
    "Tips":                          "tips",
    "Tolls":                         "tolls",
    "Extras":                        "extras",
    "Trip Total":                    "trip_total",
    "Payment Type":                  "payment_type",
    "Company":                       "company",
}


# Default row limit for Chicago Taxi — the full dataset is ~23M rows / ~2 GB CSV.
# 500,000 rows ≈ 400 MB in MySQL, well within a 7 GB Docker RAM budget.
# Override with --limit on the command line.
CHICAGO_DEFAULT_LIMIT = 500_000


def download_chicago_taxi(engine, limit: int = CHICAGO_DEFAULT_LIMIT):
    print("\n[1/4] CHICAGO TAXI TRIPS")
    print("  Source: City of Chicago Open Data — direct CSV export")

    cache = DATA_DIR / "chicago_taxi_trips.csv"

    # ── Load from cache if available ─────────────────────────────────────────
    if cache.exists():
        print(f"  Using cached {cache.name}")
        df_trips = pd.read_csv(cache, low_memory=False,
                               nrows=limit if limit > 0 else None)
    else:
        # Stream directly to disk — the full dataset is ~2 GB and cannot be
        # loaded into RAM via _download() on most laptops.
        print("  Downloading via direct CSV export endpoint (streaming to disk) ...")
        print(f"  (Full dataset is ~23M rows / ~2 GB — loading first {CHICAGO_DEFAULT_LIMIT:,} rows by default)")
        print("  Override with: python download_datasets.py --dataset chicago_taxi --limit 200000")
        try:
            _stream_csv_to_file(CHICAGO_TRIPS_CSV_URL, "Chicago Taxi trips CSV", cache)
            df_trips = pd.read_csv(cache, low_memory=False,
                                   nrows=limit if limit > 0 else None)
        except Exception as e:
            print(f"  ERROR downloading Chicago Taxi: {e}")
            print("  Manual download URL:")
            print(f"  {CHICAGO_TRIPS_CSV_URL}")
            print(f"  Save as: {DATA_DIR / 'chicago_taxi_trips.csv'}  then re-run.")
            # Remove partial file so next run retries cleanly
            if cache.exists():
                cache.unlink()
            return

    if df_trips.empty:
        print("  WARNING: Downloaded file is empty — skipping.")
        return

    # ── Rename columns to DB names ────────────────────────────────────────────
    df_trips = df_trips.rename(columns={
        k: v for k, v in CHICAGO_RENAME.items() if k in df_trips.columns
    })
    # Also handle already-lowercase column names (cached files)
    df_trips.columns = [
        c.lower().strip().replace(" ", "_") if c not in CHICAGO_RENAME.values()
        else c
        for c in df_trips.columns
    ]

    print(f"  Trips loaded: {len(df_trips):,} rows, {len(df_trips.columns)} columns")

    # ── Type coercions ────────────────────────────────────────────────────────
    for col in ["trip_seconds", "pickup_community_area", "dropoff_community_area"]:
        if col in df_trips.columns:
            df_trips[col] = pd.to_numeric(df_trips[col], errors="coerce")
    for col in ["fare", "tips", "tolls", "extras", "trip_total", "trip_miles",
                "pickup_centroid_latitude", "pickup_centroid_longitude",
                "dropoff_centroid_latitude", "dropoff_centroid_longitude"]:
        if col in df_trips.columns:
            df_trips[col] = pd.to_numeric(df_trips[col], errors="coerce")
    for col in ["trip_start_timestamp", "trip_end_timestamp"]:
        if col in df_trips.columns:
            df_trips[col] = pd.to_datetime(df_trips[col], errors="coerce")

    df_trips = df_trips.dropna(subset=["trip_id"]).drop_duplicates(subset=["trip_id"])

    # ── trips table ───────────────────────────────────────────────────────────
    trip_cols = [c for c in [
        "trip_id", "taxi_id", "trip_start_timestamp", "trip_end_timestamp",
        "trip_seconds", "trip_miles", "pickup_community_area", "dropoff_community_area",
        "fare", "tips", "tolls", "extras", "trip_total", "payment_type", "company",
    ] if c in df_trips.columns]
    _load_df_ignore(engine, df_trips[trip_cols], "trips")

    # ── payment_methods ─────────────────────────────────────────
    if "payment_type" in df_trips.columns:
        payment_types = df_trips["payment_type"].dropna().unique()
        df_pay = pd.DataFrame({
            "payment_id":   range(1, len(payment_types) + 1),
            "payment_type": list(payment_types),
            "is_cashless":  [pt.lower() not in ("cash",) for pt in payment_types],
        })
        _load_df_ignore(engine, df_pay, "payment_methods")

    # ── companies ─────────────────────────────────────────────────────
    if "company" in df_trips.columns:
        companies = df_trips["company"].dropna().unique()
        df_comp = pd.DataFrame({
            "company_id":   range(1, len(companies) + 1),
            "company_name": list(companies),
            "active":       True,
        })
        _load_df_ignore(engine, df_comp, "companies")

    # ── community_areas (from direct CSV export) ──────────────────────────────
    print("  Downloading community areas ...")
    cache_areas = DATA_DIR / "chicago_community_areas.csv"
    try:
        if cache_areas.exists():
            df_areas = pd.read_csv(cache_areas, low_memory=False)
        else:
            raw_areas = _download(CHICAGO_AREAS_CSV_URL, "community areas CSV")
            cache_areas.write_bytes(raw_areas)
            df_areas = pd.read_csv(io.BytesIO(raw_areas), low_memory=False)

        # Normalise column names
        df_areas.columns = [c.lower().strip().replace(" ", "_") for c in df_areas.columns]
        rename_areas = {"area_numbe": "community_area_number", "community": "area_name",
                        "area_num_1": "community_area_number"}
        df_areas = df_areas.rename(columns={k: v for k, v in rename_areas.items()
                                            if k in df_areas.columns})
        df_areas["area_id"] = range(1, len(df_areas) + 1)
        keep = [c for c in ["area_id", "community_area_number", "area_name"]
                if c in df_areas.columns]
        _load_df_ignore(engine, df_areas[keep], "community_areas")
    except Exception as e:
        print(f"    Warning: could not load community areas: {e}")

    # ── trip_locations ────────────────────────────────────────────────────────
    loc_cols = [c for c in [
        "trip_id", "pickup_centroid_latitude", "pickup_centroid_longitude",
        "dropoff_centroid_latitude", "dropoff_centroid_longitude",
    ] if c in df_trips.columns]
    if len(loc_cols) > 1:
        df_loc = df_trips[loc_cols].dropna(subset=["trip_id"])
        _load_df_ignore(engine, df_loc, "trip_locations")
    else:
        print("    No location columns in trips data — skipping trip_locations.")

    print("  [OK] chicago_taxi loaded into MySQL")


# =============================================================================
# 2. UK ROAD SAFETY DATA — STATS19
# =============================================================================
STATS19_BASE = "https://data.dft.gov.uk/road-accidents-safety-data"
STATS19_FILES = {
    "collisions": f"{STATS19_BASE}/dft-road-casualty-statistics-collision-last-5-years.csv",
    "vehicles":   f"{STATS19_BASE}/dft-road-casualty-statistics-vehicle-last-5-years.csv",
    "casualties": f"{STATS19_BASE}/dft-road-casualty-statistics-casualty-last-5-years.csv",
}

def download_stats19(engine, limit: int = 0):
    print("\n[2/4] UK ROAD SAFETY DATA — STATS19")

    for table, url in STATS19_FILES.items():
        cache = DATA_DIR / f"stats19_{table}.csv"
        if cache.exists():
            print(f"  Using cached {cache.name}")
            df = pd.read_csv(cache, low_memory=False,
                             nrows=limit if limit > 0 else None)
        else:
            try:
                raw = _download(url, f"stats19 {table}")
                cache.write_bytes(raw)
                df = pd.read_csv(io.BytesIO(raw), low_memory=False,
                                 nrows=limit if limit > 0 else None)
            except Exception as e:
                print(f"    ERROR downloading {table}: {e}")
                print(f"    Please download manually from:")
                print(f"    https://www.gov.uk/government/statistical-data-sets/road-safety-open-data")
                continue

        if df.empty:
            print(f"    WARNING: {table} CSV is empty — skipping.")
            continue

        df.columns = [c.lower().strip() for c in df.columns]
        print(f"    {table}: {len(df):,} rows, {len(df.columns)} columns")
        _load_df_ignore(engine, df, table)

    print("  [OK] stats19 loaded into MySQL")


# =============================================================================
# 3. NHS PRESCRIPTION COST ANALYSIS (PCA) MONTHLY DATA
#    Source  : NHSBSA Open Data Portal (open access, no authentication)
#    Package : prescription-cost-analysis-pca-monthly-data
#    URL     : https://opendata.nhsbsa.net/dataset/prescription-cost-analysis-pca-monthly-data
#    Replaces: NHS EPD (English Prescribing Data) which was retired
#
#    Tables created in nhs_pca_legacy:
#      pca_costs          — main cost/item data (521k+ rows per month)
#      bnf_hierarchy      — BNF chapter/section/paragraph/chemical hierarchy
#      icb_regions        — ICB and region lookup (derived from pca_costs)
# =============================================================================
NHS_PCA_CKAN_API  = "https://opendata.nhsbsa.net/api/3/action"
NHS_PCA_PKG_ID    = "prescription-cost-analysis-pca-monthly-data"
NHS_PCA_PORTAL    = "https://opendata.nhsbsa.net/dataset/prescription-cost-analysis-pca-monthly-data"

# PCA column definitions (27 columns in the 2024+ schema)
NHS_PCA_COLS = [
    "YEAR_MONTH", "REGION_NAME", "REGION_CODE", "ICB_NAME", "ICB_CODE",
    "DISPENSER_ACCOUNT_TYPE", "BNF_PRESENTATION_CODE", "BNF_PRESENTATION_NAME",
    "SNOMED_CODE", "SUPPLIER_NAME", "UNIT_OF_MEASURE",
    "GENERIC_BNF_EQUIVALENT_CODE", "GENERIC_BNF_EQUIVALENT_NAME",
    "BNF_CHEMICAL_SUBSTANCE_CODE", "BNF_CHEMICAL_SUBSTANCE",
    "BNF_PARAGRAPH_CODE", "BNF_PARAGRAPH",
    "BNF_SECTION_CODE", "BNF_SECTION",
    "BNF_CHAPTER_CODE", "BNF_CHAPTER",
    "PREP_CLASS", "PRESCRIBED_PREP_CLASS",
    "ITEMS", "TOTAL_QUANTITY", "NIC", "PHARMACY_ADVANCED_SERVICE",
]


def _get_latest_pca_url() -> str:
    """Fetch the most recent PCA monthly CSV URL via the NHSBSA CKAN API."""
    try:
        r = requests.get(
            f"{NHS_PCA_CKAN_API}/package_show?id={NHS_PCA_PKG_ID}",
            timeout=20, headers=_HEADERS,
        )
        r.raise_for_status()
        resources = r.json()["result"]["resources"]
        csvs = [x for x in resources if x.get("format", "").upper() == "CSV"]
        # Sort by created date descending — most recent month first
        csvs.sort(key=lambda x: x.get("created", ""), reverse=True)
        if csvs:
            return csvs[0]["url"]
    except Exception as e:
        print(f"    Warning: CKAN API lookup failed: {e}")
    return None


def download_nhs_pca(engine, limit: int = 500_000):
    """Download NHS Prescription Cost Analysis (PCA) Monthly Data.

    This is the active replacement for the retired NHS EPD dataset.
    Data is fully open access via the NHSBSA Open Data Portal.
    The latest monthly file contains ~521k rows and 27 columns.
    """
    print("\n[3/4] NHS PRESCRIPTION COST ANALYSIS (PCA) MONTHLY DATA")
    print("  Source : NHSBSA Open Data Portal (open access)")
    print(f"  Portal : {NHS_PCA_PORTAL}")

    # ── pca_costs (main table) ──────────────────────────────────────────────────
    cache_pca = DATA_DIR / "nhs_pca_costs.csv"
    df_pca = pd.DataFrame()

    if cache_pca.exists():
        print(f"  Using cached {cache_pca.name}")
        df_pca = pd.read_csv(cache_pca, low_memory=False,
                             nrows=limit if limit > 0 else None)
    else:
        pca_url = _get_latest_pca_url()
        if not pca_url:
            print("  Could not auto-detect PCA URL.")
            print(f"  Please download manually from: {NHS_PCA_PORTAL}")
            print("  Save as: data/nhs_pca_costs.csv  then re-run.")
        else:
            print(f"  Latest PCA URL: {pca_url}")
            try:
                raw = _download(pca_url, "NHS PCA monthly costs")
                cache_pca.write_bytes(raw)
                df_pca = pd.read_csv(
                    io.BytesIO(raw), low_memory=False,
                    nrows=limit if limit > 0 else None,
                )
            except Exception as e:
                print(f"  ERROR downloading NHS PCA: {e}")
                print(f"  Please download manually from: {NHS_PCA_PORTAL}")
                print("  Save as: data/nhs_pca_costs.csv  then re-run.")

    if df_pca.empty:
        print("  WARNING: No PCA data loaded — skipping.")
        return

    # Normalise column names to uppercase
    df_pca.columns = [c.strip().upper() for c in df_pca.columns]
    print(f"  pca_costs: {len(df_pca):,} rows, {len(df_pca.columns)} columns")

    # Coerce numeric columns
    for col in ["ITEMS", "TOTAL_QUANTITY", "NIC"]:
        if col in df_pca.columns:
            df_pca[col] = pd.to_numeric(df_pca[col], errors="coerce")

    # Load main pca_costs table
    _load_df_ignore(engine, df_pca, "pca_costs")

    # ── bnf_hierarchy (derived from pca_costs) ──────────────────────────────
    bnf_cols = [c for c in [
        "BNF_CHEMICAL_SUBSTANCE_CODE", "BNF_CHEMICAL_SUBSTANCE",
        "BNF_PARAGRAPH_CODE", "BNF_PARAGRAPH",
        "BNF_SECTION_CODE", "BNF_SECTION",
        "BNF_CHAPTER_CODE", "BNF_CHAPTER",
    ] if c in df_pca.columns]
    if "BNF_CHEMICAL_SUBSTANCE_CODE" in bnf_cols:
        df_bnf = (
            df_pca[bnf_cols]
            .drop_duplicates(subset=["BNF_CHEMICAL_SUBSTANCE_CODE"])
            .dropna(subset=["BNF_CHEMICAL_SUBSTANCE_CODE"])
            .reset_index(drop=True)
        )
        print(f"  bnf_hierarchy: {len(df_bnf):,} unique chemical substances")
        _load_df_ignore(engine, df_bnf, "bnf_hierarchy")

    # ── icb_regions (derived from pca_costs) ─────────────────────────────────
    icb_cols = [c for c in [
        "ICB_CODE", "ICB_NAME", "REGION_CODE", "REGION_NAME",
    ] if c in df_pca.columns]
    if "ICB_CODE" in icb_cols:
        df_icb = (
            df_pca[icb_cols]
            .drop_duplicates(subset=["ICB_CODE"])
            .dropna(subset=["ICB_CODE"])
            .reset_index(drop=True)
        )
        print(f"  icb_regions: {len(df_icb):,} unique ICBs")
        _load_df_ignore(engine, df_icb, "icb_regions")

    print("  [OK] nhs_pca loaded into MySQL")


# =============================================================================
# 4. COMPANIES HOUSE FREE COMPANY DATA PRODUCT
# =============================================================================
CH_INDEX_URL = "https://download.companieshouse.gov.uk/en_output.html"
CH_BASE_URL  = "https://download.companieshouse.gov.uk"


def _get_ch_file_urls() -> list:
    try:
        resp = requests.get(CH_INDEX_URL, timeout=30)
        resp.raise_for_status()
        from html.parser import HTMLParser

        class LinkParser(HTMLParser):
            def __init__(self):
                super().__init__()
                self.links = []
            def handle_starttag(self, tag, attrs):
                if tag == "a":
                    href = dict(attrs).get("href", "")
                    if "BasicCompanyData" in href and href.endswith(".zip"):
                        full = href if href.startswith("http") \
                               else f"{CH_BASE_URL}/{href.lstrip('/')}"
                        self.links.append(full)

        parser = LinkParser()
        parser.feed(resp.text)
        return parser.links
    except Exception as e:
        print(f"    Warning: could not scrape CH download page: {e}")
        return []


def download_companies_house(engine, limit: int = 200_000):
    print("\n[4/4] COMPANIES HOUSE FREE COMPANY DATA")

    cache_csv = DATA_DIR / "companies_house_part1.csv"
    if cache_csv.exists():
        print(f"  Using cached {cache_csv.name}")
        df = pd.read_csv(cache_csv, low_memory=False,
                         nrows=limit if limit > 0 else None)
    else:
        urls = _get_ch_file_urls()
        if not urls:
            from datetime import datetime
            ym = datetime.now().strftime("%Y-%m")
            urls = [
                f"{CH_BASE_URL}/BasicCompanyDataAsOneFile-{ym}.zip",
                f"{CH_BASE_URL}/BasicCompanyData-{ym}-part1_7.zip",
            ]
            print(f"    Using fallback URL: {urls[0]}")

        df = pd.DataFrame()
        for url in urls[:1]:
            try:
                raw_zip = _download(url, "Companies House part 1")
                with zipfile.ZipFile(io.BytesIO(raw_zip)) as z:
                    csv_name = [n for n in z.namelist() if n.lower().endswith(".csv")][0]
                    with z.open(csv_name) as f:
                        df = pd.read_csv(f, low_memory=False, encoding="utf-8",
                                         nrows=limit if limit > 0 else None)
                df.to_csv(cache_csv, index=False)
                break
            except Exception as e:
                print(f"    ERROR: {e}")
                print("    Please download manually from:")
                print("    https://download.companieshouse.gov.uk/en_output.html")
            print(f"    Extract and save as: {DATA_DIR / 'companies_house_part1.csv'}  then re-run.")

    if not df.empty:
        # Normalise column names: strip whitespace and replace '.' with '_'
        # The Companies House CSV uses dot-notation (e.g. 'RegAddress.CareOf')
        # but the MySQL DDL uses underscores (e.g. 'RegAddress_CareOf').
        df.columns = [c.strip().replace(".", "_") for c in df.columns]

        # Keep only columns that exist in the MySQL table to avoid
        # 'Unknown column' errors when the CSV has more columns than the DDL.
        # Fetch the actual column list from the live table.
        raw_conn = engine.raw_connection()
        try:
            cur = raw_conn.cursor()
            cur.execute("SHOW COLUMNS FROM `companies`")
            db_cols = {row[0] for row in cur.fetchall()}
            cur.close()
        finally:
            raw_conn.close()
        extra = [c for c in df.columns if c not in db_cols]
        if extra:
            print(f"    Dropping {len(extra)} CSV column(s) not in MySQL DDL: {extra}")
            df = df[[c for c in df.columns if c in db_cols]]

        print(f"    companies: {len(df):,} rows, {len(df.columns)} columns")
        _load_df_ignore(engine, df, "companies")

    print("  [OK] companies_house loaded into MySQL")


# =============================================================================
# ORCHESTRATOR
# =============================================================================

DATASET_FUNCS = {
    "chicago_taxi":    download_chicago_taxi,
    "stats19":         download_stats19,
    "nhs_pca":         download_nhs_pca,
    "companies_house": download_companies_house,
}

DB_NAMES = {
    "chicago_taxi":    "chicago_taxi_legacy",
    "stats19":         "stats19_legacy",
    "nhs_pca":         "nhs_pca_legacy",
    "companies_house": "companies_house_legacy",
}


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Download all SQL datasets and load them into MySQL.\n"
            "Datasets: chicago_taxi, stats19, nhs_pca, companies_house"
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
            "Max rows to load per table (0 = use dataset default). "
            f"Chicago Taxi default: {CHICAGO_DEFAULT_LIMIT:,} rows (safe for 7 GB Docker RAM). "
            "Other datasets: unlimited."
        ),
    )
    args = parser.parse_args()

    datasets = [args.dataset] if args.dataset else list(DATASET_FUNCS.keys())

    print("=" * 70)
    print("  SQL DATASET DOWNLOADER")
    print(f"  Datasets : {', '.join(datasets)}")
    print(f"  Row limit: {'unlimited' if args.limit == 0 else f'{args.limit:,}'}")
    print(f"  MySQL    : {_CFG['host']}:{_CFG['port']}  (user: {_CFG['user']})")
    print("=" * 70)

    failed_datasets = []
    for ds in datasets:
        db_name = DB_NAMES[ds]
        print(f"\n{'─' * 70}")
        print(f"  Dataset  : {ds}")
        print(f"  Database : {db_name}")
        print(f"{'─' * 70}")
        engine = None
        try:
            engine = _engine(db_name)
            # For chicago_taxi, use the dataset-specific default if no --limit given
            effective_limit = args.limit
            if ds == "chicago_taxi" and args.limit == 0:
                effective_limit = CHICAGO_DEFAULT_LIMIT
                print(f"  Row limit: {effective_limit:,} (chicago_taxi default — use --limit 0 to override)")
            DATASET_FUNCS[ds](engine, limit=effective_limit)
        except Exception as e:
            failed_datasets.append(ds)
            print(f"\n  ERROR loading {ds}: {e}")
            import traceback
            traceback.print_exc()
        finally:
            if engine is not None:
                engine.dispose()

    if failed_datasets:
        print(f"\n  Failed datasets: {', '.join(failed_datasets)}")
        raise SystemExit(1)

    print("\n" + "=" * 70)
    print("  All SQL datasets downloaded and loaded into MySQL.")
    print("  You can now run the migration pipeline.")
    print("=" * 70)


if __name__ == "__main__":
    main()
