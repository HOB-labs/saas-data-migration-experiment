# SaaS data migration experiment

One experiment controller with four adapters: MongoDB to BigQuery, MongoDB to Snowflake, MySQL to BigQuery and MySQL to Snowflake. The controller measures schema matching, transformation, loading and validation, with an AI-only baseline and bounded AI+HITL recovery. This code-only release excludes source datasets, credentials, account-specific key files and all historical results.

## Install

Use Python 3.11 or 3.12. The full environment includes machine-learning and database packages and can consume several gigabytes. Docker is optional for disposable local source databases. Warehouse runs require your own BigQuery or Snowflake account and may incur charges.

```bash
git clone https://github.com/HOB-labs/saas-data-migration-experiment.git
cd saas-data-migration-experiment
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
```

Run from the repository root. The controller uses the same Python executable for adapters. The SQL filenames mentioning `py314` are retained from the source bundle; use the supported environment above. MiniLM downloads its model on first use; TF-IDF and Edit Distance do not require an LLM API key.

## Credential-free check

The plan-only path creates a manifest without contacting a source database, warehouse or provider. It is a configuration check, not a completed migration.

```bash
python scripts/smoke_test.py
python run_experiment.py --non-interactive \
  --dataset sales --warehouse bigquery --models TF-IDF \
  --condition ai-only --repetitions 1 --plan-only
```

The smoke check exercises the controller's four source/target combinations in a temporary directory. You can run these commands before installing heavy adapter dependencies; the controller's planning path uses the Python standard library.

## Configure your own services

Copy `.env.example` to `.env`, fill in your own settings, and load it into the shell before running. These scripts do not automatically load the root file:

```bash
set -a
. ./.env
set +a
```

For MySQL, set `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER` and `MYSQL_PASSWORD`. For MongoDB, set `MONGO_URI`. Defaults only target localhost; no real database password is supplied.

For BigQuery, set `GCP_PROJECT_ID`, `BQ_LOCATION` and any required `GCS_BUCKET_NAME`. Use your own Application Default Credentials or set `GOOGLE_APPLICATION_CREDENTIALS` to a private service-account file outside this repository. Grant only the warehouse/storage permissions required by the selected adapter.

For Snowflake, set `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE` and `SNOWFLAKE_DATABASE`. Choose password authentication with `SNOWFLAKE_PASSWORD` or a user-owned key file with `SNOWFLAKE_PRIVATE_KEY_FILE` and, if encrypted, `SNOWFLAKE_PRIVATE_KEY_FILE_PWD`. Register the public key using your own Snowflake administrator procedure. No historic registration SQL or researcher key files are distributed.

## Acquire source data

Downloaders and schema registries are included; raw datasets are not. Source caches are created in ignored `data/SQL` and `data/NoSQL`. Set `MIGRATION_DATA_ROOT` to use another location.

| Family | Dataset selectors | Source |
|---|---|---|
| NoSQL | `sales`, `movies` | MongoDB sample datasets |
| NoSQL | `uk_fsa_food_hygiene` | Food Standards Agency API |
| NoSQL | `uk_land_registry` | HM Land Registry price-paid files |
| SQL | `chicago_taxi` | City of Chicago open-data API |
| SQL | `stats19` | UK road-safety open data |
| SQL | `nhs_pca` | NHS prescribing data |
| SQL | `companies_house` | Companies House data product |

The downloader code preserves the source endpoints. Availability, schemas and release dates can change; retain the release identifier and download hash for your run. Follow each source's terms. Public data can still contain personal information.

For disposable Docker source databases, inspect the setup script first:

```bash
bash adapters/nosql/bigquery/setup_mongodb.sh --dataset sales --limit 1000
bash adapters/sql/bigquery/setup_mysql.sh --dataset stats19 --limit 1000
```

The MySQL setup requires your `MYSQL_PASSWORD`. Source setup can create or replace dataset tables. Do not target a production database. The container startup refuses to replace an existing named MongoDB container. Use `--no-docker` only with an isolated database you control. Use the same source cache for both warehouses.

## Run the experiment

Interactive:

```bash
python run_experiment.py
```

Scripted, after preparing the source and selected warehouse:

```bash
python run_experiment.py --non-interactive \
  --dataset sales --warehouse bigquery --models TF-IDF \
  --condition ai-only --repetitions 1
```

Replace `bigquery` with `snowflake` or `both`. Supported matching selectors are `MiniLM`, `TF-IDF` and `EditDistance`. Omit `--models` to run all three. Select `--condition ai-hitl` for bounded review. An optional `OPENAI_API_KEY` and `HITL_OPENAI_MODEL` enable the external analyst; without a key, the code records its deterministic fallback. Human decisions still occur in the local review interface. Automated fallback is not a human decision.

## Stages, recovery and output

Native stages are readiness, schema/mapping quality, transformation, load integrity and final validation. AI-only makes one attempt. AI+HITL permits up to five total attempts; only failures in Stages 1–4 can open recovery. Stage 5 is validation-only. Review, approved actions, selected-stage revalidation and versioned retry context are retained by the controller.

New runs write ignored `results/experiment/<experiment_id>/` and adapter evidence directories. A final method measurement is dataset + warehouse + repetition + matching method. Root cases group those measurements. Preserve failures, errors and missing measurements when analysing your own outputs. A plan, process exit code or successful data load alone is not a final assurance pass.

The public source is an executable distribution of the inspected controller revision. It is not a claim that this revision exactly recreates the historical runs; historical revision attribution was unresolved. No historical results are included.

## Troubleshooting

Use `--plan-only` first. Check source row counts, cloud permissions, database connection settings and required target datasets before a live run. First-use MiniLM downloads can be slow. A current upstream dataset may differ from the source schema registry and require an explicitly recorded update. Authentication/quota/connection failures should not be repaired by weakening gates. The full cloud migration is not exercised by the credential-free smoke check.

See [SECURITY.md](SECURITY.md) and [THIRD_PARTY.md](THIRD_PARTY.md).

## Licence

Experiment code is released under the [MIT licence](LICENSE). Third-party dependencies, downloaded benchmarks, datasets and model weights retain their respective licences and terms; this grant does not relicense them.
