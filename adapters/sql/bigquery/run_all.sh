#!/usr/bin/env bash
# =============================================================================
# run_all.sh — Master pipeline runner
# Runs all 5 stages for all 4 datasets in one command.
#
# Usage:
#   chmod +x run_all.sh
#   ./run_all.sh
#
# To run a single dataset only:
#   ./run_all.sh chicago_taxi
#   ./run_all.sh stats19
#   ./run_all.sh nhs_pca
#   ./run_all.sh companies_house
# =============================================================================

set -e  # Stop immediately if any command fails

# ── Colour helpers ────────────────────────────────────────────────────────────
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m' # No Colour

# ── Helper: print a section header ───────────────────────────────────────────
header() {
    echo ""
    echo -e "${CYAN}${BOLD}======================================================================${NC}"
    echo -e "${CYAN}${BOLD}  $1${NC}"
    echo -e "${CYAN}${BOLD}======================================================================${NC}"
}

# ── Helper: run one dataset through all 5 stages ─────────────────────────────
run_dataset() {
    local DATASET=$1
    local SETUP_SCRIPT="./setup_${DATASET}.sh"

    header "DATASET: ${DATASET^^}"

    # Step 1: Database setup
    echo -e "${YELLOW}[1/5] Setting up MySQL database for '${DATASET}'...${NC}"
    if [ -f "$SETUP_SCRIPT" ]; then
        chmod +x "$SETUP_SCRIPT"
        bash "$SETUP_SCRIPT"
        echo -e "${GREEN}  Database ready.${NC}"
    else
        echo -e "${RED}  WARNING: Setup script '$SETUP_SCRIPT' not found. Skipping DB setup.${NC}"
        echo -e "${RED}  Ensure the MySQL database '${DATASET}_legacy' is already running.${NC}"
    fi

    # Step 2: Stage 1 — Discover & Profile
    echo ""
    echo -e "${YELLOW}[2/5] Stage 1: Discover & Profile...${NC}"
    python3 stage_1_discover_profile_py314.py --dataset "$DATASET"
    echo -e "${GREEN}  Stage 1 complete.${NC}"

    # Step 3: Stage 2 — AI Schema Matching
    echo ""
    echo -e "${YELLOW}[3/5] Stage 2: AI Schema Matching (BERT)...${NC}"
    python3 stage_2_schema_mapping_py314.py --dataset "$DATASET"
    echo -e "${GREEN}  Stage 2 complete.${NC}"

    # Step 4: Stage 3 & 4 — ELT + Validation
    echo ""
    echo -e "${YELLOW}[4/5] Stage 3 & 4: ELT Pipeline + Validation...${NC}"
    python3 stage_3_4_etl_and_validate.py --dataset "$DATASET"
    echo -e "${GREEN}  Stage 3 & 4 complete.${NC}"

    # Step 5: Stage 5 — Cutover & Report
    echo ""
    echo -e "${YELLOW}[5/5] Stage 5: Cutover Simulation + Final Report...${NC}"
    python3 stage_5_cutover_and_report.py --dataset "$DATASET"
    echo -e "${GREEN}  Stage 5 complete.${NC}"

    # Stop the MySQL Docker container to free resources before the next dataset
    echo ""
    echo -e "${YELLOW}  Stopping MySQL Docker container...${NC}"
    docker stop mysql_migration 2>/dev/null && echo -e "${GREEN}  Container stopped.${NC}" || true

    echo ""
    echo -e "${GREEN}${BOLD}  ALL STAGES COMPLETE FOR: ${DATASET^^}${NC}"
    echo -e "${GREEN}  Final report: ./${DATASET}_stage5_outputs/FINAL_ACADEMIC_REPORT.md${NC}"
}

# ── Determine which datasets to run ──────────────────────────────────────────
ALL_DATASETS=("chicago_taxi" "stats19" "nhs_pca" "companies_house")

if [ $# -eq 1 ]; then
    # Single dataset specified as argument
    DATASETS_TO_RUN=("$1")
else
    # No argument — run all four
    DATASETS_TO_RUN=("${ALL_DATASETS[@]}")
fi

# ── Main execution ────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}============================================================${NC}"
echo -e "${BOLD}  AUTOMATED DATA MIGRATION FRAMEWORK — MASTER PIPELINE RUN${NC}"
echo -e "${BOLD}============================================================${NC}"
echo -e "  Datasets to run : ${DATASETS_TO_RUN[*]}"
echo -e "  Python          : $(python3 --version)"
echo -e "  Start time      : $(date '+%Y-%m-%d %H:%M:%S')"
echo -e "${BOLD}============================================================${NC}"

OVERALL_START=$SECONDS

for DATASET in "${DATASETS_TO_RUN[@]}"; do
    run_dataset "$DATASET"
done

ELAPSED=$(( SECONDS - OVERALL_START ))
MINUTES=$(( ELAPSED / 60 ))
SECS=$(( ELAPSED % 60 ))

echo ""
echo -e "${BOLD}============================================================${NC}"
echo -e "${GREEN}${BOLD}  ALL DATASETS COMPLETE${NC}"
echo -e "${BOLD}============================================================${NC}"
echo -e "  Total time      : ${MINUTES}m ${SECS}s"
echo -e "  End time        : $(date '+%Y-%m-%d %H:%M:%S')"
echo ""
echo -e "  Final reports saved to:"
for DATASET in "${DATASETS_TO_RUN[@]}"; do
    echo -e "    ./${DATASET}_stage5_outputs/FINAL_ACADEMIC_REPORT.md"
done
echo -e "${BOLD}============================================================${NC}"
