#!/usr/bin/env bash
# =============================================================================
# setup_mysql.sh — Unified MySQL Setup for All SQL Datasets
# =============================================================================
# Sets up a MySQL 8.0 Docker container and loads one or all SQL datasets:
#
#   1. chicago_taxi      — City of Chicago Open Data Portal (Socrata API)
#   2. stats19           — UK Road Safety Data, Dept for Transport (GOV.UK)
#   3. nhs_pca           — NHS England Prescribing Data (NHSBSA)
#   4. companies_house   — Companies House Free Data Product (UK Gov)
#
# Prerequisites:
#   - Docker installed and running
#   - Python 3.10+ with: pip install -r requirements.txt
#   - curl, unzip installed
#
# Usage:
#   chmod +x adapters/sql/snowflake/setup_mysql.sh
#   ./adapters/sql/snowflake/setup_mysql.sh                          # interactive menu
#   ./adapters/sql/snowflake/setup_mysql.sh --dataset all            # load all 4 datasets
#   ./adapters/sql/snowflake/setup_mysql.sh --dataset stats19        # load one dataset
#   ./adapters/sql/snowflake/setup_mysql.sh --dataset chicago_taxi --limit 50000
#   ./adapters/sql/snowflake/setup_mysql.sh --no-docker              # use existing MySQL (no Docker)
#
# After setup, run the migration pipeline:
#   python stage_2_schema_mapping_py314.py
# =============================================================================

set -euo pipefail

# Resolve adapter files from this script's location, not the cwd.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
source "${PROJECT_ROOT}/scripts/data_paths.sh"

# ── Defaults ──────────────────────────────────────────────────────────────────
DB_USER="${MYSQL_USER:-root}"
DB_PASS="${MYSQL_PASSWORD:?Set MYSQL_PASSWORD before running this setup script}"
DB_HOST="${MYSQL_HOST:-127.0.0.1}"
DB_PORT="${MYSQL_PORT:-3307}"
DATASET=""
LIMIT=0
USE_DOCKER=true
CONTAINER_NAME="mysql_migration"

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
    --dataset)   DATASET="$2";    shift 2 ;;
    --limit)     LIMIT="$2";      shift 2 ;;
    --no-docker) USE_DOCKER=false; shift ;;
    --port)      DB_PORT="$2";    shift 2 ;;
    --user-configured)  DB_PASS="$2";    shift 2 ;;
    -h|--help)
      sed -n '/^# Usage/,/^# ====/p' "$0" | grep -v "^# ====" | sed 's/^# //'
      exit 0 ;;
    *) err "Unknown option: $1"; exit 1 ;;
  esac
done

# ── Banner ────────────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}============================================================${RESET}"
echo -e "${BOLD}  SQL DATASET SETUP — MySQL${RESET}"
echo -e "${BOLD}============================================================${RESET}"
echo ""

# ── Interactive menu if no dataset specified ──────────────────────────────────
if [[ -z "$DATASET" ]]; then
  echo -e "${BOLD}  Select dataset to set up:${RESET}"
  echo ""
  echo "    1.  chicago_taxi      — City of Chicago Taxi Trips"
  echo "    2.  stats19           — UK Road Safety Data (DfT)"
  echo "    3.  nhs_pca           — NHS England Prescribing Data"
  echo "    4.  companies_house   — Companies House Free Data"
  echo "    5.  all               — All four datasets"
  echo ""
  read -rp "  Enter choice [1-5]: " CHOICE
  case "$CHOICE" in
    1) DATASET="chicago_taxi" ;;
    2) DATASET="stats19" ;;
    3) DATASET="nhs_pca" ;;
    4) DATASET="companies_house" ;;
    5) DATASET="all" ;;
    *) err "Invalid choice: $CHOICE"; exit 1 ;;
  esac
fi

# Expand "all" to the full list
if [[ "$DATASET" == "all" ]]; then
  DATASETS=("chicago_taxi" "stats19" "nhs_pca" "companies_house")
else
  DATASETS=("$DATASET")
fi

echo ""
info "Datasets  : ${DATASETS[*]}"
info "Row limit : $([ "$LIMIT" -eq 0 ] && echo 'unlimited' || echo "$LIMIT")"
info "MySQL     : ${DB_HOST}:${DB_PORT}  (user: ${DB_USER})"
info "Docker    : ${USE_DOCKER}"
echo ""

# ── Step 1: Start MySQL Docker container ─────────────────────────────────────
if [[ "$USE_DOCKER" == "true" ]]; then
  hdr "[STEP 1/3]  Start MySQL 8.0 Docker container"

  # Check Docker is available
  if ! command -v docker &>/dev/null; then
    err "Docker is not installed or not in PATH."
    err "Install Docker from https://docs.docker.com/get-docker/"
    err "Or re-run with --no-docker to use an existing MySQL instance."
    exit 1
  fi

  if ! docker info &>/dev/null; then
    err "Docker daemon is not running. Please start Docker and try again."
    exit 1
  fi

  # Only create the container if it doesn't already exist.
  # This preserves all previously loaded databases when running per-dataset.
  if docker ps -a --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
    # Container exists — make sure it is running
    if ! docker ps --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
      info "Starting existing container '${CONTAINER_NAME}' ..."
      docker start "${CONTAINER_NAME}" > /dev/null
    else
      info "Container '${CONTAINER_NAME}' is already running — reusing it."
    fi
  else
    info "Creating new MySQL 8.0 container '${CONTAINER_NAME}' on port ${DB_PORT} ..."
    docker run -d \
      --name "${CONTAINER_NAME}" \
      -e MYSQL_ROOT_PASSWORD="${DB_PASS}" \
      -p "127.0.0.1:${DB_PORT}:3306" \
      mysql:8.0 \
      --character-set-server=utf8mb4 \
      --collation-server=utf8mb4_unicode_ci \
      --local-infile=1 \
      --max_allowed_packet=512M \
      --innodb_buffer_pool_size=1G \
      > /dev/null
  fi

  info "Waiting for MySQL to accept connections ..."
  WAIT=0
  until docker exec "${CONTAINER_NAME}" mysqladmin ping \
      -u"${DB_USER}" -p"${DB_PASS}" --silent 2>/dev/null; do
    sleep 2
    WAIT=$((WAIT+2))
    if [[ $WAIT -ge 120 ]]; then
      err "MySQL did not become ready within 120 seconds."
      err "Check: docker logs ${CONTAINER_NAME}"
      exit 1
    fi
    printf "\r  Waiting ... ${WAIT}s"
  done
  sleep 2   # extra stabilisation
  printf "\r"
  ok "MySQL is ready on port ${DB_PORT}"
else
  hdr "[STEP 1/3]  Using existing MySQL at ${DB_HOST}:${DB_PORT}"
  # Verify connection
  if ! python3 -c "
import pymysql, sys
try:
    c = pymysql.connect(host='${DB_HOST}', port=${DB_PORT},
                        user='${DB_USER}', user-configured='${DB_PASS}')
    c.close()
except Exception as e:
    print(f'Connection failed: {e}')
    sys.exit(1)
" 2>&1; then
    err "Cannot connect to MySQL at ${DB_HOST}:${DB_PORT}"
    err "Check your MySQL credentials and try again."
    exit 1
  fi
  ok "Connected to MySQL at ${DB_HOST}:${DB_PORT}"
fi

# ── Step 2: Create databases and schemas ─────────────────────────────────────
hdr "[STEP 2/3]  Create databases and schemas"

_mysql() {
  # Run SQL against the container or a local MySQL
  if [[ "$USE_DOCKER" == "true" ]]; then
    docker exec -i "${CONTAINER_NAME}" \
      mysql -u"${DB_USER}" -p"${DB_PASS}" "$@"
  else
    mysql -h"${DB_HOST}" -P"${DB_PORT}" \
      -u"${DB_USER}" -p"${DB_PASS}" "$@"
  fi
}

for DS in "${DATASETS[@]}"; do
  case "$DS" in
    chicago_taxi)
      DB="chicago_taxi_legacy"
      info "Creating database: ${DB}"
      _mysql -e "CREATE DATABASE IF NOT EXISTS \`${DB}\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
      _mysql "${DB}" <<'SQL'
CREATE TABLE IF NOT EXISTS `payment_methods` (
  `payment_id`   INT PRIMARY KEY AUTO_INCREMENT,
  `payment_type` VARCHAR(50) NOT NULL,
  `is_cashless`  TINYINT(1) DEFAULT 0
);
CREATE TABLE IF NOT EXISTS `companies` (
  `company_id`   INT PRIMARY KEY AUTO_INCREMENT,
  `company_name` VARCHAR(255) NOT NULL,
  `active`       TINYINT(1) DEFAULT 1
);
CREATE TABLE IF NOT EXISTS `community_areas` (
  `area_id`               INT PRIMARY KEY AUTO_INCREMENT,
  `community_area_number` INT,
  `area_name`             VARCHAR(100)
);
CREATE TABLE IF NOT EXISTS `trips` (
  `trip_id`                  VARCHAR(40) PRIMARY KEY,
  `taxi_id`                  VARCHAR(128),
  `trip_start_timestamp`     DATETIME,
  `trip_end_timestamp`       DATETIME,
  `trip_seconds`             INT,
  `trip_miles`               DOUBLE,
  `pickup_census_tract`      VARCHAR(20),
  `dropoff_census_tract`     VARCHAR(20),
  `pickup_community_area`    INT,
  `dropoff_community_area`   INT,
  `fare`                     DOUBLE,
  `tips`                     DOUBLE,
  `tolls`                    DOUBLE,
  `extras`                   DOUBLE,
  `trip_total`               DOUBLE,
  `payment_type`             VARCHAR(50),
  `company`                  VARCHAR(255)
);
CREATE TABLE IF NOT EXISTS `trip_locations` (
  `trip_id`                      VARCHAR(40) PRIMARY KEY,
  `pickup_centroid_latitude`     DOUBLE,
  `pickup_centroid_longitude`    DOUBLE,
  `dropoff_centroid_latitude`    DOUBLE,
  `dropoff_centroid_longitude`   DOUBLE
);
INSERT IGNORE INTO `payment_methods` (`payment_type`, `is_cashless`) VALUES
  ('Credit Card',1),('Cash',0),('Mobile',1),
  ('Prcard',1),('Dispute',0),('Unknown',0),('No Charge',0);
SQL
      ok "Schema ready: ${DB}"
      ;;

    stats19)
      DB="stats19_legacy"
      info "Creating database: ${DB}"
      _mysql -e "CREATE DATABASE IF NOT EXISTS \`${DB}\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
      _mysql "${DB}" <<'SQL'
DROP TABLE IF EXISTS `collisions`;
CREATE TABLE `collisions` (
  `collision_index`                                   VARCHAR(20) PRIMARY KEY,
  `collision_year`                                    INT,
  `collision_ref_no`                                  VARCHAR(20),
  `location_easting_osgr`                             DOUBLE,
  `location_northing_osgr`                            DOUBLE,
  `longitude`                                         DOUBLE,
  `latitude`                                          DOUBLE,
  `police_force`                                      VARCHAR(50),
  `collision_severity`                                INT,
  `number_of_vehicles`                                INT,
  `number_of_casualties`                              INT,
  `date`                                              DATE,
  `day_of_week`                                       INT,
  `time`                                              VARCHAR(10),
  `local_authority_district`                          VARCHAR(100),
  `local_authority_ons_district`                      VARCHAR(20),
  `local_authority_highway`                           VARCHAR(20),
  `local_authority_highway_current`                   VARCHAR(20),
  `first_road_class`                                  INT,
  `first_road_number`                                 INT,
  `road_type`                                         INT,
  `speed_limit`                                       INT,
  `junction_detail_historic`                          INT,
  `junction_detail`                                   INT,
  `junction_control`                                  INT,
  `second_road_class`                                 INT,
  `second_road_number`                                INT,
  `pedestrian_crossing_human_control_historic`        INT,
  `pedestrian_crossing_physical_facilities_historic`  INT,
  `pedestrian_crossing`                               INT,
  `light_conditions`                                  INT,
  `weather_conditions`                                INT,
  `road_surface_conditions`                           INT,
  `special_conditions_at_site`                        INT,
  `carriageway_hazards_historic`                      INT,
  `carriageway_hazards`                               INT,
  `urban_or_rural_area`                               INT,
  `did_police_officer_attend_scene_of_accident`       INT,
  `trunk_road_flag`                                   INT,
  `lsoa_of_accident_location`                         VARCHAR(20),
  `enhanced_severity_collision`                       INT,
  `collision_injury_based`                            INT,
  `collision_adjusted_severity_serious`               INT,
  `collision_adjusted_severity_slight`                INT
);
DROP TABLE IF EXISTS `vehicles`;
CREATE TABLE `vehicles` (
  `collision_index`                           VARCHAR(20),
  `collision_year`                            INT,
  `collision_ref_no`                          VARCHAR(20),
  `vehicle_reference`                         INT,
  `vehicle_type`                              INT,
  `towing_and_articulation`                   INT,
  `vehicle_manoeuvre_historic`                INT,
  `vehicle_manoeuvre`                         INT,
  `vehicle_direction_from`                    INT,
  `vehicle_direction_to`                      INT,
  `vehicle_location_restricted_lane_historic` INT,
  `vehicle_location_restricted_lane`          INT,
  `junction_location`                         INT,
  `skidding_and_overturning`                  INT,
  `hit_object_in_carriageway`                 INT,
  `vehicle_leaving_carriageway`               INT,
  `hit_object_off_carriageway`                INT,
  `first_point_of_impact`                     INT,
  `vehicle_left_hand_drive`                   INT,
  `journey_purpose_of_driver_historic`        INT,
  `journey_purpose_of_driver`                 INT,
  `sex_of_driver`                             INT,
  `age_of_driver`                             INT,
  `age_band_of_driver`                        INT,
  `engine_capacity_cc`                        INT,
  `propulsion_code`                           INT,
  `age_of_vehicle`                            INT,
  `generic_make_model`                        VARCHAR(100),
  `driver_imd_decile`                         INT,
  `lsoa_of_driver`                            VARCHAR(20),
  `escooter_flag`                             INT,
  `driver_distance_banding`                   INT,
  PRIMARY KEY (`collision_index`, `vehicle_reference`)
);
DROP TABLE IF EXISTS `casualties`;
CREATE TABLE `casualties` (
  `collision_index`                        VARCHAR(20),
  `collision_year`                         INT,
  `collision_ref_no`                       VARCHAR(20),
  `vehicle_reference`                      INT,
  `casualty_reference`                     INT,
  `casualty_class`                         INT,
  `sex_of_casualty`                        INT,
  `age_of_casualty`                        INT,
  `age_band_of_casualty`                   INT,
  `casualty_severity`                      INT,
  `pedestrian_location`                    INT,
  `pedestrian_movement`                    INT,
  `car_passenger`                          INT,
  `bus_or_coach_passenger`                 INT,
  `pedestrian_road_maintenance_worker`     INT,
  `casualty_type`                          INT,
  `casualty_imd_decile`                    INT,
  `lsoa_of_casualty`                       VARCHAR(20),
  `enhanced_casualty_severity`             INT,
  `casualty_injury_based`                  INT,
  `casualty_adjusted_severity_serious`     INT,
  `casualty_adjusted_severity_slight`      INT,
  `casualty_distance_banding`              INT,
  `escooter_flag`                           INT,
  PRIMARY KEY (`collision_index`, `casualty_reference`)
);
SQL
      ok "Schema ready: ${DB}"
      ;;

    nhs_pca)
      DB="nhs_pca_legacy"
      info "Creating database: ${DB} (NHS Prescription Cost Analysis Monthly Data)"
      _mysql -e "CREATE DATABASE IF NOT EXISTS \`${DB}\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
      _mysql "${DB}" <<'SQL'
-- Main cost/items table (521k+ rows per monthly file, 27 columns)
CREATE TABLE IF NOT EXISTS `pca_costs` (
  `YEAR_MONTH`                    VARCHAR(10),
  `REGION_NAME`                   VARCHAR(100),
  `REGION_CODE`                   VARCHAR(20),
  `ICB_NAME`                      VARCHAR(200),
  `ICB_CODE`                      VARCHAR(20),
  `DISPENSER_ACCOUNT_TYPE`        VARCHAR(100),
  `BNF_PRESENTATION_CODE`         VARCHAR(20),
  `BNF_PRESENTATION_NAME`         VARCHAR(300),
  `SNOMED_CODE`                   VARCHAR(30),
  `SUPPLIER_NAME`                 VARCHAR(200),
  `UNIT_OF_MEASURE`               VARCHAR(50),
  `GENERIC_BNF_EQUIVALENT_CODE`   VARCHAR(20),
  `GENERIC_BNF_EQUIVALENT_NAME`   VARCHAR(300),
  `BNF_CHEMICAL_SUBSTANCE_CODE`   VARCHAR(20),
  `BNF_CHEMICAL_SUBSTANCE`        VARCHAR(200),
  `BNF_PARAGRAPH_CODE`            VARCHAR(20),
  `BNF_PARAGRAPH`                 VARCHAR(200),
  `BNF_SECTION_CODE`              VARCHAR(20),
  `BNF_SECTION`                   VARCHAR(200),
  `BNF_CHAPTER_CODE`              VARCHAR(10),
  `BNF_CHAPTER`                   VARCHAR(200),
  `PREP_CLASS`                    VARCHAR(50),
  `PRESCRIBED_PREP_CLASS`         VARCHAR(50),
  `ITEMS`                         INT,
  `TOTAL_QUANTITY`                DOUBLE,
  `NIC`                           DOUBLE,
  `PHARMACY_ADVANCED_SERVICE`     VARCHAR(100),
  INDEX `idx_year_month`   (`YEAR_MONTH`),
  INDEX `idx_icb_code`     (`ICB_CODE`),
  INDEX `idx_bnf_pres`     (`BNF_PRESENTATION_CODE`),
  INDEX `idx_bnf_chem`     (`BNF_CHEMICAL_SUBSTANCE_CODE`)
);
-- BNF hierarchy lookup (chapter > section > paragraph > chemical substance)
CREATE TABLE IF NOT EXISTS `bnf_hierarchy` (
  `BNF_CHEMICAL_SUBSTANCE_CODE`   VARCHAR(20) PRIMARY KEY,
  `BNF_CHEMICAL_SUBSTANCE`        VARCHAR(200),
  `BNF_PARAGRAPH_CODE`            VARCHAR(20),
  `BNF_PARAGRAPH`                 VARCHAR(200),
  `BNF_SECTION_CODE`              VARCHAR(20),
  `BNF_SECTION`                   VARCHAR(200),
  `BNF_CHAPTER_CODE`              VARCHAR(10),
  `BNF_CHAPTER`                   VARCHAR(200)
);
-- ICB (Integrated Care Board) and region lookup
CREATE TABLE IF NOT EXISTS `icb_regions` (
  `ICB_CODE`      VARCHAR(20) PRIMARY KEY,
  `ICB_NAME`      VARCHAR(200),
  `REGION_CODE`   VARCHAR(20),
  `REGION_NAME`   VARCHAR(100)
);
SQL
      ok "Schema ready: ${DB}"
      ;;

    companies_house)
      DB="companies_house_legacy"
      info "Creating database: ${DB}"
      _mysql -e "CREATE DATABASE IF NOT EXISTS \`${DB}\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
      _mysql "${DB}" <<'SQL'
CREATE TABLE IF NOT EXISTS `companies` (
  `CompanyNumber`                VARCHAR(20)  PRIMARY KEY,
  `CompanyName`                  VARCHAR(255),
  `RegAddress_CareOf`            VARCHAR(255),
  `RegAddress_POBox`             VARCHAR(50),
  `RegAddress_AddressLine1`      VARCHAR(255),
  `RegAddress_AddressLine2`      VARCHAR(255),
  `RegAddress_PostTown`          VARCHAR(100),
  `RegAddress_County`            VARCHAR(100),
  `RegAddress_Country`           VARCHAR(100),
  `RegAddress_PostCode`          VARCHAR(20),
  `CompanyCategory`              VARCHAR(100),
  `CompanyStatus`                VARCHAR(100),
  `CountryOfOrigin`              VARCHAR(100),
  `DissolutionDate`              VARCHAR(20),
  `IncorporationDate`            VARCHAR(20),
  `Accounts_AccountRefDay`       INT,
  `Accounts_AccountRefMonth`     INT,
  `Accounts_NextDueDate`         VARCHAR(20),
  `Accounts_LastMadeUpDate`      VARCHAR(20),
  `Accounts_AccountCategory`     VARCHAR(100),
  `Returns_NextDueDate`          VARCHAR(20),
  `Returns_LastMadeUpDate`       VARCHAR(20),
  `Mortgages_NumMortCharges`     INT,
  `Mortgages_NumMortOutstanding` INT,
  `Mortgages_NumMortPartSatisfied` INT,
  `Mortgages_NumMortSatisfied`   INT,
  `SICCode_SicText_1`            VARCHAR(255),
  `SICCode_SicText_2`            VARCHAR(255),
  `SICCode_SicText_3`            VARCHAR(255),
  `SICCode_SicText_4`            VARCHAR(255),
  `LimitedPartnerships_NumGenPartners`   INT,
  `LimitedPartnerships_NumLimPartners`   INT,
  `URI`                          VARCHAR(255),
  `PreviousName_1_CONDATE`       VARCHAR(20),
  `PreviousName_1_CompanyName`   VARCHAR(255),
  `ConfStmtNextDueDate`          VARCHAR(20),
  `ConfStmtLastMadeUpDate`       VARCHAR(20),
  INDEX `idx_status`   (`CompanyStatus`),
  INDEX `idx_category` (`CompanyCategory`)
);
SQL
      ok "Schema ready: ${DB}"
      ;;
  esac
done

# ── Step 3: Download and load data via Python downloader ─────────────────────
hdr "[STEP 3/3]  Download and load datasets"

# Build the python command — pass DB connection details via env vars
export MYSQL_HOST="${DB_HOST}"
export MYSQL_PORT="${DB_PORT}"
export MYSQL_USER="${DB_USER}"
export MYSQL_PASSWORD="${DB_PASS}"

# Check Python and required packages are available
if ! python3 -c "import pandas, sqlalchemy, pymysql, requests" 2>/dev/null; then
  err "Required Python packages are missing."
  err "Run:  pip install -r requirements.txt"
  exit 1
fi

for DS in "${DATASETS[@]}"; do
  echo ""
  info "Loading dataset: ${DS}"
  if [[ "$LIMIT" -gt 0 ]]; then
    python3 "${SCRIPT_DIR}/download_datasets.py" --dataset "${DS}" --limit "${LIMIT}"
  else
    python3 "${SCRIPT_DIR}/download_datasets.py" --dataset "${DS}"
  fi
done

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}============================================================${RESET}"
echo -e "${BOLD}${GREEN}  SETUP COMPLETE${RESET}"
echo ""
echo "  MySQL  : ${DB_HOST}:${DB_PORT}  (user: ${DB_USER})"
echo "  Loaded : ${DATASETS[*]}"
echo ""
echo "  Next step — run the migration pipeline:"
echo "    python stage_2_schema_mapping_py314.py"
echo ""
if [[ "$USE_DOCKER" == "true" ]]; then
  echo "  To stop MySQL when done:"
  echo "    docker stop ${CONTAINER_NAME}"
fi
echo -e "${BOLD}============================================================${RESET}"
echo ""
