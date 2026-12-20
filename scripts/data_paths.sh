#!/usr/bin/env bash
# Shared source-data locations for SQL and NoSQL setup scripts.
# Override MIGRATION_DATA_ROOT to keep large downloads outside the repository.

if [[ -z "${PROJECT_ROOT:-}" ]]; then
  PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fi

DATA_ROOT="${MIGRATION_DATA_ROOT:-${PROJECT_ROOT}/data}"
if [[ "${DATA_ROOT}" != /* ]]; then
  DATA_ROOT="${PROJECT_ROOT}/${DATA_ROOT}"
fi
SQL_DATA_DIR="${DATA_ROOT}/SQL"
NOSQL_DATA_DIR="${DATA_ROOT}/NoSQL"

mkdir -p "${SQL_DATA_DIR}" "${NOSQL_DATA_DIR}"
