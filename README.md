# Daily exchange rates

Loads daily EUR exchange rates (USD, GBP, CHF, PLN, AED, ZAR, AUD, CAD) from the
[Frankfurter API](https://frankfurter.dev) into BigQuery with Airflow, then builds
analytics-ready tables on top of them with dbt.

```
Frankfurter API ──> exchange_rates_to_bq (Airflow DAG, daily)
                      └─ raw table in BigQuery (BQ_DATASET_ID.BQ_TABLE_ID)
                           │  (an Airflow Asset: each successful load triggers the next DAG)
                           v
                    exchange_rates_dbt (Airflow DAG, dbt run by Cosmos)
                      ├─ stg_exchange_rates        clean, typed rates
                      └─ fct_daily_exchange_rates  every currency on every calendar day,
                                                   missing quotes filled with the last rate
```

- [Project structure](#project-structure)
- [Setup, step by step](#setup-step-by-step)
  1. [Install the prerequisites](#1-install-the-prerequisites)
  2. [Create a Google Cloud account and project](#2-create-a-google-cloud-account-and-project)
  3. [Create the BigQuery datasets](#3-create-the-bigquery-datasets)
  4. [Create the service account and give it access](#4-create-the-service-account-and-give-it-access)
  5. [Create the service account key](#5-create-the-service-account-key)
  6. [Configure the project (.env)](#6-configure-the-project-env)
  7. [Start Airflow and add the key](#7-start-airflow-and-add-the-key)
  8. [Load the data](#8-load-the-data)
- [Running dbt locally](#running-dbt-locally)
- [Tests](#tests)
- [Troubleshooting](#troubleshooting)

## Project structure

| Path | What it is |
| --- | --- |
| `dags/exchange_rates_to_bq.py` | DAG loading the rates from the API into the raw BigQuery table (daily, or any interval on demand) |
| `dags/exchange_rates_dbt.py` | DAG running the dbt project with [Cosmos](https://github.com/astronomer/astronomer-cosmos), triggered by each load |
| `dags/exchange_rates_freshness.py` | DAG checking every day (06:00 UTC) that the raw data is up to date (`dbt source freshness`) |
| `include/exchange_rates/` | Loader code: settings (`config.py`), API client, transformations, BigQuery and SQL |
| `dbt_projects/exchange_rates/` | dbt project: models, tests, `profiles.yml`, dbt `requirements.txt` |
| `tests/dags/` | Tests of the two DAGs |
| `scripts/` | One-off scripts (initial extract / load) |
| `Dockerfile`, `requirements.txt` | Airflow image (Astro Runtime) and its Python packages; dbt is installed in a separate virtualenv in the image |
| `.env.example` | Environment variables to set, copied to `.env` (git-ignored) |

## Setup, step by step

The commands below are for macOS / Linux (zsh or bash). Replace the values in
`<angle brackets>`.

### 1. Install the prerequisites

| Tool | Why | Install |
| --- | --- | --- |
| Docker Desktop | runs Airflow locally, in containers | [docker.com/products/docker-desktop](https://www.docker.com/products/docker-desktop/) (start it before using the Astro CLI) |
| Astro CLI | starts / stops the local Airflow | macOS: `brew install astro` · other systems: [Astro CLI install guide](https://www.astronomer.io/docs/astro/cli/install-cli) |
| Google Cloud CLI (`gcloud`, `bq`) | creates the project, datasets and service account | macOS: `brew install --cask google-cloud-sdk` · other systems: [install guide](https://cloud.google.com/sdk/docs/install) |
| Python 3.10 – 3.13 | runs dbt locally (optional, Airflow has its own) | [python.org](https://www.python.org/downloads/) |

Check them:

```sh
docker info > /dev/null && echo "Docker is running"
astro version
gcloud version
python3 --version
```

### 2. Create a Google Cloud account and project

1. Sign up at [cloud.google.com/free](https://cloud.google.com/free) with a Google
   account. New accounts get free trial credits, and BigQuery has an always-free
   tier (1 TiB of queries and 10 GiB of storage per month), far more than this
   project uses.
2. Add a billing account when asked. It is required: the loader writes with a
   `MERGE` statement, which the BigQuery **sandbox** (BigQuery without billing)
   does not allow. Usage stays within the free tier.
3. Create a project and enable the APIs. Project IDs are unique across all of
   Google Cloud: pick your own, e.g. `exchange-rates-<your-name>`.

```sh
gcloud auth login

export BQ_PROJECT_ID=<your-project-id>
gcloud projects create "$BQ_PROJECT_ID"
gcloud config set project "$BQ_PROJECT_ID"

# link the project to your billing account (ID from the first command)
gcloud billing accounts list
gcloud billing projects link "$BQ_PROJECT_ID" --billing-account=<billing-account-id>

gcloud services enable bigquery.googleapis.com iam.googleapis.com
```

(Console alternative: [create a project](https://console.cloud.google.com/projectcreate),
then link it in **Billing**.)

### 3. Create the BigQuery datasets

Two datasets, both in the **EU** location (the dbt profile runs its queries there):

- `exchange_rates`: the raw table loaded by Airflow (created by the first load) and
  the dbt models built by Airflow;
- `exchange_rates_dev`: the dbt models you build locally, kept apart from Airflow's.

```sh
bq --location=EU mk --dataset "$BQ_PROJECT_ID:exchange_rates"
bq --location=EU mk --dataset "$BQ_PROJECT_ID:exchange_rates_dev"
```

(Console alternative: **BigQuery** > your project > **Create dataset**, location
type *Multi-region*, **EU**.)

### 4. Create the service account and give it access

Airflow, and dbt when you run it locally, connect to BigQuery as a service account.
It needs two roles:

- **BigQuery Job User** (`roles/bigquery.jobUser`) on the project: run load and
  query jobs;
- **BigQuery Data Editor** (`roles/bigquery.dataEditor`): create, change and delete
  tables in the datasets.

```sh
gcloud iam service-accounts create bq-loader --display-name="Exchange rates loader"
export SA_EMAIL="bq-loader@$BQ_PROJECT_ID.iam.gserviceaccount.com"

gcloud projects add-iam-policy-binding "$BQ_PROJECT_ID" \
  --member="serviceAccount:$SA_EMAIL" --role="roles/bigquery.jobUser"
gcloud projects add-iam-policy-binding "$BQ_PROJECT_ID" \
  --member="serviceAccount:$SA_EMAIL" --role="roles/bigquery.dataEditor"
```

The commands above grant Data Editor on every dataset of the project. To limit it to
the two datasets instead, skip the last command and, for each dataset, open it in
the BigQuery console > **Share** > **Manage permissions** > **Add principal**: the
service account email, role **BigQuery Data Editor**.

### 5. Create the service account key

```sh
mkdir -p ~/.gcp
gcloud iam service-accounts keys create ~/.gcp/bq-loader-key.json --iam-account="$SA_EMAIL"
chmod 600 ~/.gcp/bq-loader-key.json
```

Keep the key **outside the repository** and never commit it: anyone with this file
can act as the service account.

<details>
<summary>Key creation is refused ("Key creation is not allowed on this service account")</summary>

Projects inside a Google Cloud **organization** (e.g. a Google Workspace or Cloud
Identity domain) can block service account keys with an organization policy, which
recent organizations enforce by default. Projects of a personal Gmail account
usually have no organization and are not affected.

To allow keys in this project only:

1. Give yourself the **Organization Policy Administrator** role
   (`roles/orgpolicy.policyAdmin`) on the organization (IAM & Admin > IAM, with the
   organization selected). Being an organization admin does not include it.
2. Select the project, open **IAM & Admin** > **Organization Policies**, and search
   for **service account key creation**.
3. For each enforced policy among *Disable service account key creation*
   (`iam.disableServiceAccountKeyCreation`) and its managed version
   (`iam.managed.disableServiceAccountKeyCreation`): **Manage policy** > **Override
   parent's policy** > add a rule with **Enforcement: Off** > **Set policy**.
4. Wait a minute or two, then run the `keys create` command again.

With the CLI, for the first policy:

```sh
gcloud resource-manager org-policies disable-enforce \
  iam.disableServiceAccountKeyCreation --project="$BQ_PROJECT_ID"
```

</details>

Then point an environment variable to the key, so local tools find it. Add these
lines to your shell profile (`~/.zshrc` or `~/.bashrc`) so every new terminal has
them:

```sh
# Exchange rates project: service account key
export GOOGLE_APPLICATION_CREDENTIALS="$HOME/.gcp/bq-loader-key.json"   # path, for the Google client libraries (scripts/)
export BQ_SA_KEY_JSON="$(cat "$GOOGLE_APPLICATION_CREDENTIALS")"        # content, for local dbt (profiles.yml)
```

Reload the profile (`source ~/.zshrc`) or open a new terminal.

### 6. Configure the project (.env)

The BigQuery project, dataset and table have no defaults in the code: they come from
`.env`, at the repository root. Both Airflow (`astro dev` loads it into the
containers) and local dbt runs (dbt loads it by itself) read this file.

```sh
cp .env.example .env
```

Then edit `.env`:

```sh
BQ_PROJECT_ID=<your-project-id>
BQ_DATASET_ID=exchange_rates
BQ_TABLE_ID=daily_exchange_rates_raw
DBT_DEV_DATASET=exchange_rates_dev
```

`.env` is git-ignored. Don't put the service account key in it: Airflow reads the
key from a Variable (next step), local dbt from `BQ_SA_KEY_JSON` (previous step).

### 7. Start Airflow and add the key

```sh
astro dev start
```

The first start builds the image (a few minutes). It starts Airflow's containers
(metadata database, scheduler, DAG processor, API server, triggerer) and opens the
Airflow UI at [http://localhost:8080](http://localhost:8080). If port 8080 or 5432
is taken, see [ports not available](https://www.astronomer.io/docs/astro/cli/troubleshoot-locally#ports-are-not-available-for-my-local-airflow-webserver).

Add the service account key as an Airflow Variable:

1. In the Airflow UI, open **Admin** > **Variables** > **Add Variable**.
2. **Key**: `bq_loader_sacc_key`
3. **Value**: the full content of the key file, JSON included. Copy it with
   `pbcopy < ~/.gcp/bq-loader-key.json` (macOS), then paste.
4. Save.

Airflow masks this Variable in the UI and the logs (`AIRFLOW__CORE__SENSITIVE_VAR_CONN_NAMES`
in the `Dockerfile`). Both DAGs use it: the loader directly, dbt through the
`BQ_SA_KEY_JSON` environment variable the DAG sets for each task.

Other useful commands: `astro dev stop`, `astro dev restart` (e.g. after changing
`.env`), `astro dev logs`.

### 8. Load the data

1. In the Airflow UI, **unpause** the three DAGs: `exchange_rates_to_bq`,
   `exchange_rates_dbt` and `exchange_rates_freshness`.
2. Load the history once: trigger `exchange_rates_to_bq` with parameters
   (**Trigger** button), e.g. `from_date` = `1999-01-01` and `to_date` = yesterday.
   This creates the raw table and loads every currency since 1999 in one run.
3. When the load succeeds, `exchange_rates_dbt` starts by itself: it builds and
   tests `stg_exchange_rates`, then `fct_daily_exchange_rates`, in `BQ_DATASET_ID`.

From then on, `exchange_rates_to_bq` runs every day and reloads the last 7 days, up
to the previous day (`LOOKBACK_DAYS` in `include/exchange_rates/config.py`): a day
whose run failed is loaded by the next runs, and revised rates are picked up. Each
load triggers dbt. Reloading an interval is safe: the load replaces the interval
instead of duplicating rows, leaves unchanged rows untouched, and only deletes rows
of the currencies it requested.

**Data checks.** A successful run is only worth something if it means the data is
right, so the pipeline fails instead of loading or showing bad data:

| Check | Fails when | Where |
| --- | --- | --- |
| Completeness of the API response | the response is empty, or has less than 90% of the expected records (days x currencies), e.g. a currency missing: loading it would delete the missing rows | `extract` task (`transform.check_completeness`, `MIN_COMPLETENESS`) |
| Freshness of the raw table | the latest rate date is 3 or more days old (warns at 2): the loads stopped, failed or brought nothing new | `exchange_rates_freshness` DAG, rule in `models/staging/_sources.yml` |
| Age of filled rates | on a publication day, a rate is carried forward for more than 3 days (`max_fill_age_days`): a currency stopped being published | dbt test `assert_fct_daily_exchange_rates_fill_age` |

To load a response the completeness check refuses on purpose (e.g. reloading an old
date on which a currency had no rate), trigger `exchange_rates_to_bq` with
`allow_incomplete` checked.

Check the result in BigQuery:

```sh
bq query --use_legacy_sql=false \
  "select quote_currency, count(*) as days, countif(is_filled) as filled_days, max(rate_date) as last_date
   from \`$BQ_PROJECT_ID.exchange_rates.fct_daily_exchange_rates\`
   group by quote_currency order by quote_currency"
```

## Running dbt locally

The dbt project in `dbt_projects/exchange_rates` runs in Airflow and from your
terminal with the same code. Only the target in `profiles.yml` changes:

| Target | Used by | Authentication | Builds models in |
| --- | --- | --- | --- |
| `dev` (default) | you, locally | service account key from `BQ_SA_KEY_JSON` (step 5) | `DBT_DEV_DATASET` (`exchange_rates_dev`) |
| `prod` | Airflow (`dags/exchange_rates_dbt.py`, via Cosmos) | service account key from the Airflow Variable `bq_loader_sacc_key` | `BQ_DATASET_ID` |

Both targets read the same raw table (`models/staging/_sources.yml`). Local runs
write only to the dev dataset, so they never overwrite what Airflow builds.

**Models**

- `stg_exchange_rates`: clean, typed rates, one row per date and quote currency.
- `fct_daily_exchange_rates`: every quote currency on every calendar day, up to
  today. A quote with no rate on a date (weekend, holiday, or missing from the
  data) gets the currency's last published rate, flagged with
  `is_filled`, `rate_source_date` and `rate_age_days`.

Both are tables rebuilt in full on each run (the data is small). Their tests check
keys, accepted currencies, positive rates, that every day has every currency of the
`quote_currencies` variable in `dbt_project.yml`, and that filled values match an
earlier published rate.

**One-time setup**, after steps 5 and 6:

```sh
cd dbt_projects/exchange_rates
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt   # same dbt versions as the Airflow image
```

**Run it**, from `dbt_projects/exchange_rates` (dbt finds `profiles.yml` there, and
loads the repository's `.env` by itself):

```sh
source .venv/bin/activate
dbt debug                                   # check the connection
dbt build                                   # run + test every model, in the dev dataset
dbt build -s stg_exchange_rates             # one model
dbt build -s +fct_daily_exchange_rates      # a model and everything it depends on
dbt source freshness                        # is the raw table up to date?
```

Environment variables used by dbt:

| Variable | Required | Set in | Purpose |
| --- | --- | --- | --- |
| `BQ_PROJECT_ID`, `BQ_DATASET_ID`, `BQ_TABLE_ID` | yes | `.env` | where the raw table is; `BQ_DATASET_ID` is also where `prod` builds |
| `BQ_SA_KEY_JSON` | yes | shell profile (step 5); the DAG sets it in Airflow | service account key, as a JSON string |
| `DBT_DEV_DATASET` | no (default `exchange_rates_dev`) | `.env` | dataset the `dev` target builds into |
| `DBT_TARGET` | no (default `dev`) | shell | target used when `--target` isn't given |

Variables exported in your shell take precedence over `.env`.

**Changing the currencies**: update `QUOTE_CURRENCIES` in
`include/exchange_rates/config.py` (what the loader fetches), the `quote_currencies`
variable in `dbt_project.yml` and the `accepted_values` tests in the models' `.yml`
files, then reload the history of the new currencies (step 8.2).

**Changing the dbt version**: only in `dbt_projects/exchange_rates/requirements.txt`.
The `Dockerfile` installs the image's `dbt_venv` from it, so local and Airflow runs
stay on the same version.

## Tests

```sh
astro dev pytest tests/dags/
```

The tests run in the Airflow image, with `.env` loaded. They need no BigQuery
access: the BigQuery client is faked, and dbt is only parsed (by Cosmos).

## Troubleshooting

| Symptom | Cause / fix |
| --- | --- |
| DAG import error `Environment variable BQ_PROJECT_ID is not set` | `.env` is missing or incomplete (step 6). Run `astro dev restart` after changing it. |
| dbt `Env var required but not provided: 'BQ_PROJECT_ID'` | dbt didn't find `.env`: run it from inside the repository, or export the variables. |
| dbt reads another project's `profiles.yml` | `DBT_PROFILES_DIR` / `DBT_PROJECT_DIR` are set in your shell for another project: `unset DBT_PROFILES_DIR DBT_PROJECT_DIR`. |
| dbt `Unable to load PEM file` | `BQ_SA_KEY_JSON` is empty or not the key's JSON (step 5). |
| BigQuery `Access Denied` / `Permission ... denied` | The service account misses a role, or the dataset doesn't exist or is in another location (steps 3 and 4). |
| BigQuery `DML ... not supported` / sandbox errors | Billing isn't enabled on the project (step 2). |
| `extract` fails with `Incomplete API response` / `The API returned no records` | The API returned too few records (the error lists them per currency). Check the API; it is retried, and the next daily runs reload the days. If expected (old date with a missing currency), trigger with `allow_incomplete`. |
| `exchange_rates_freshness` fails | No new rate date for 3 days: check the last runs of `exchange_rates_to_bq` (paused? failing?). Once a load succeeds, the check passes again. |
| `assert_fct_daily_exchange_rates_fill_age` fails | A currency has had no rate for more than 3 days while others have: check it in the API. |
| `assert_fct_daily_exchange_rates_all_currencies` fails | Some days miss a currency with no earlier rate to fill from: load its history (step 8.2). |
| Port 8080 / 5432 already in use | Stop the other containers, or [change the ports](https://www.astronomer.io/docs/astro/cli/troubleshoot-locally#ports-are-not-available-for-my-local-airflow-webserver). |

To deploy to Astronomer instead of running locally, see
[Deploy code to Astro](https://www.astronomer.io/docs/astro/deploy-code/): set the
`.env` variables in the deployment's environment variables, and the Variable
`bq_loader_sacc_key` in its Airflow UI.
