"""
load_fsa_data.py
================
Fetches all UK Food Standards Agency (FSA) food hygiene inspection records
from the FSA Open Data API and loads them into MongoDB.

Source: https://api.ratings.food.gov.uk
Approx. records: ~602,831 across 363 local authorities
Estimated runtime: 8–12 minutes (network dependent)

Usage
-----
  python3 load_fsa_data.py
"""

import os

import time
import pymongo
import requests

MONGO_URI  = os.getenv('MONGO_URI', 'mongodb://127.0.0.1:27017/')
MONGO_DB   = "nosql_migration_db"
COLLECTION = "uk_fsa_food_hygiene"

FSA_BASE_URL = "https://api.ratings.food.gov.uk"
HEADERS      = {
    "x-api-version": "2",
    "Accept":        "application/json"
}

BATCH_SIZE = 1000


def get_authorities():
    resp = requests.get(f"{FSA_BASE_URL}/Authorities/basic", headers=HEADERS, timeout=30)
    resp.raise_for_status()
    return resp.json().get("authorities", [])


def get_establishments(authority_id: int, page_size: int = BATCH_SIZE):
    page = 1
    while True:
        url = (f"{FSA_BASE_URL}/Establishments"
               f"?localAuthorityId={authority_id}&pageSize={page_size}&pageNumber={page}")
        try:
            resp = requests.get(url, headers=HEADERS, timeout=30)
            resp.raise_for_status()
            data  = resp.json()
            items = data.get("establishments", [])
            if not items:
                break
            yield items
            meta = data.get("meta", {})
            if page >= meta.get("totalPages", 1):
                break
            page += 1
            time.sleep(0.1)
        except requests.RequestException as e:
            print(f"    Warning: {e}")
            break


def main():
    client = pymongo.MongoClient(MONGO_URI)
    db     = client[MONGO_DB]
    col    = db[COLLECTION]
    col.drop()
    col.create_index("FHRSID", sparse=True)

    print("Fetching UK FSA Food Hygiene data for all local authorities...")
    authorities = get_authorities()
    print(f"  Found {len(authorities)} local authorities")

    total_inserted = 0
    for i, auth in enumerate(authorities, 1):
        auth_id   = auth.get("LocalAuthorityId") or auth.get("localAuthorityId")
        auth_name = auth.get("Name") or auth.get("name", "Unknown")
        batch_total = 0

        for batch in get_establishments(auth_id):
            # Enrich each document with local authority metadata
            for doc in batch:
                doc["LOCAL_AUTHORITY_NAME"] = auth_name
                doc["LOCAL_AUTHORITY_ID"]   = auth_id
            col.insert_many(batch, ordered=False)
            batch_total    += len(batch)
            total_inserted += len(batch)

        print(f"  [{i}/{len(authorities)}] {auth_name} ({batch_total} establishments)")

    client.close()
    print(f"\nTotal FSA documents inserted: {total_inserted:,}")


if __name__ == "__main__":
    main()
