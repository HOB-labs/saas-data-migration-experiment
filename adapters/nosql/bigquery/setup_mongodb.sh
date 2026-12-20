#!/usr/bin/env bash
# =============================================================================
# setup_mongodb.sh — Unified MongoDB Setup for All NoSQL Datasets
# =============================================================================
# Sets up a MongoDB 7.0 Docker container and loads one or all NoSQL datasets:
#
#   1. sales               — MongoDB Atlas Sample Sales dataset
#   2. movies              — MongoDB Atlas Sample Mflix dataset
#   3. uk_fsa_food_hygiene — UK Food Standards Agency Hygiene Ratings API
#   4. uk_land_registry    — HM Land Registry Price Paid Data (CSV)
#
# Prerequisites:
#   - Docker installed and running
#   - Python 3.10+ with: pip install -r requirements.txt
#   - curl installed
#
# Usage:
#   chmod +x adapters/nosql/bigquery/setup_mongodb.sh
#   ./adapters/nosql/bigquery/setup_mongodb.sh                              # interactive menu
#   ./adapters/nosql/bigquery/setup_mongodb.sh --dataset all                # load all 4 datasets
#   ./adapters/nosql/bigquery/setup_mongodb.sh --dataset movies             # load one dataset
#   ./adapters/nosql/bigquery/setup_mongodb.sh --dataset uk_land_registry --limit 50000
#   ./adapters/nosql/bigquery/setup_mongodb.sh --no-docker                  # use existing MongoDB
#
# After setup, run the migration pipeline:
#   python nosql_to_bigquery.py
# =============================================================================

set -euo pipefail

# Resolve adapter files from this script's location, not the cwd.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
source "${PROJECT_ROOT}/scripts/data_paths.sh"

# ── Defaults ──────────────────────────────────────────────────────────────────
MONGO_HOST="127.0.0.1"
MONGO_PORT=27017
MONGO_DB="nosql_migration_db"
DATASET=""
LIMIT=0
USE_DOCKER=true
CONTAINER_NAME="mongo_migration"

# ── Colours ───────────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

ok()   { echo -e "${GREEN}  [OK]${RESET}  $*"; }
info() { echo -e "${CYAN}  [..]${RESET}  $*"; }
warn() { echo -e "${YELLOW}  [!!]${RESET}  $*"; }
err()  { echo -e "${RED}  [ERROR]${RESET}  $*" >&2; }
hdr()  { echo -e "\n${BOLD}${CYAN}$*${RESET}"; }

# ── Argument parsing ──────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dataset)   DATASET="$2";     shift 2 ;;
    --limit)     LIMIT="$2";       shift 2 ;;
    --no-docker) USE_DOCKER=false; shift ;;
    --port)      MONGO_PORT="$2";  shift 2 ;;
    -h|--help)
      sed -n '/^# Usage/,/^# ====/p' "$0" | grep -v "^# ====" | sed 's/^# //'
      exit 0 ;;
    *) err "Unknown option: $1"; exit 1 ;;
  esac
done

# ── Banner ────────────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}============================================================${RESET}"
echo -e "${BOLD}  NOSQL DATASET SETUP — MongoDB${RESET}"
echo -e "${BOLD}============================================================${RESET}"
echo ""

# ── Interactive menu if no dataset specified ──────────────────────────────────
if [[ -z "$DATASET" ]]; then
  echo -e "${BOLD}  Select dataset to set up:${RESET}"
  echo ""
  echo "    1.  sales               — MongoDB Atlas Sample Sales"
  echo "    2.  movies              — MongoDB Atlas Sample Mflix"
  echo "    3.  uk_fsa_food_hygiene — UK Food Standards Agency Ratings"
  echo "    4.  uk_land_registry    — HM Land Registry Price Paid"
  echo "    5.  all                 — All four datasets"
  echo ""
  read -rp "  Enter choice [1-5]: " CHOICE
  case "$CHOICE" in
    1) DATASET="sales" ;;
    2) DATASET="movies" ;;
    3) DATASET="uk_fsa_food_hygiene" ;;
    4) DATASET="uk_land_registry" ;;
    5) DATASET="all" ;;
    *) err "Invalid choice: $CHOICE"; exit 1 ;;
  esac
fi

# Expand "all"
if [[ "$DATASET" == "all" ]]; then
  DATASETS=("sales" "movies" "uk_fsa_food_hygiene" "uk_land_registry")
else
  DATASETS=("$DATASET")
fi

echo ""
info "Datasets  : ${DATASETS[*]}"
info "Doc limit : $([ "$LIMIT" -eq 0 ] && echo 'unlimited' || echo "$LIMIT")"
info "MongoDB   : ${MONGO_HOST}:${MONGO_PORT}  /  DB: ${MONGO_DB}"
info "Docker    : ${USE_DOCKER}"
echo ""

# ── Step 1: Start MongoDB Docker container ────────────────────────────────────
if [[ "$USE_DOCKER" == "true" ]]; then
  hdr "[STEP 1/3]  Start MongoDB 7.0 Docker container"

  if ! command -v docker &>/dev/null; then
    err "Docker is not installed or not in PATH."
    err "Install Docker from https://docs.docker.com/get-docker/"
    err "Or re-run with --no-docker to use an existing MongoDB instance."
    exit 1
  fi

  if ! docker info &>/dev/null; then
    err "Docker daemon is not running. Please start Docker and try again."
    exit 1
  fi

  if docker ps -a --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
    err "Container ${CONTAINER_NAME} already exists. Refusing to delete it; use --no-docker or manage your disposable container yourself."
    exit 1
  fi

  info "Starting MongoDB 7.0 on port ${MONGO_PORT} ..."
  docker run -d \
    --name "${CONTAINER_NAME}" \
    -p "127.0.0.1:${MONGO_PORT}:27017" \
    mongo:7.0 \
    > /dev/null

  info "Waiting for MongoDB to accept connections ..."
  WAIT=0
  until docker exec "${CONTAINER_NAME}" \
      mongosh --quiet --eval "db.adminCommand('ping')" &>/dev/null; do
    sleep 2
    WAIT=$((WAIT+2))
    if [[ $WAIT -ge 60 ]]; then
      err "MongoDB did not become ready within 60 seconds."
      err "Check: docker logs ${CONTAINER_NAME}"
      exit 1
    fi
    printf "\r  Waiting ... ${WAIT}s"
  done
  sleep 2
  printf "\r"
  ok "MongoDB is ready on port ${MONGO_PORT}"
else
  hdr "[STEP 1/3]  Using existing MongoDB at ${MONGO_HOST}:${MONGO_PORT}"
  if ! python3 -c "
import pymongo, sys
try:
    c = pymongo.MongoClient('mongodb://${MONGO_HOST}:${MONGO_PORT}',
                            serverSelectionTimeoutMS=5000)
    c.server_info()
    c.close()
except Exception as e:
    print(f'Connection failed: {e}')
    sys.exit(1)
" 2>&1; then
    err "Cannot connect to MongoDB at ${MONGO_HOST}:${MONGO_PORT}"
    err "Check that MongoDB is running and try again."
    exit 1
  fi
  ok "Connected to MongoDB at ${MONGO_HOST}:${MONGO_PORT}"
fi

# ── Step 2: Verify Python packages ───────────────────────────────────────────
hdr "[STEP 2/3]  Verify Python dependencies"

if ! python3 -c "import pymongo, requests, pandas" 2>/dev/null; then
  err "Required Python packages are missing."
  err "Run:  pip install -r requirements.txt"
  exit 1
fi
ok "Python dependencies OK"

# ── Step 3: Download and load data via Python downloader ─────────────────────
hdr "[STEP 3/3]  Download and load datasets"

export MONGO_URI="mongodb://${MONGO_HOST}:${MONGO_PORT}"

for DS in "${DATASETS[@]}"; do
  echo ""
  info "Loading dataset: ${DS}"
  if [[ "$LIMIT" -gt 0 ]]; then
    python3 "${SCRIPT_DIR}/download_datasets.py" --dataset "${DS}" --limit "${LIMIT}"
  else
    python3 "${SCRIPT_DIR}/download_datasets.py" --dataset "${DS}"
  fi
done

# ── Verify collections ────────────────────────────────────────────────────────
echo ""
info "Verifying collection document counts ..."
python3 - "${DATASETS[@]}" <<PYEOF
import pymongo, sys
client = pymongo.MongoClient("mongodb://${MONGO_HOST}:${MONGO_PORT}")
db = client["${MONGO_DB}"]
collections = sys.argv[1:]
for name in collections:
    try:
        count = db[name].count_documents({})
        print(f"  {name:<30} {count:>10,} documents")
    except Exception as e:
        print(f"  {name:<30} ERROR: {e}")
client.close()
PYEOF

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}============================================================${RESET}"
echo -e "${BOLD}${GREEN}  SETUP COMPLETE${RESET}"
echo ""
echo "  MongoDB : ${MONGO_HOST}:${MONGO_PORT}  /  DB: ${MONGO_DB}"
echo "  Loaded  : ${DATASETS[*]}"
echo ""
echo "  Next step — run the migration pipeline:"
echo "    python nosql_to_bigquery.py"
echo ""
if [[ "$USE_DOCKER" == "true" ]]; then
  echo "  To stop MongoDB when done:"
  echo "    docker stop ${CONTAINER_NAME}"
fi
echo -e "${BOLD}============================================================${RESET}"
echo ""
