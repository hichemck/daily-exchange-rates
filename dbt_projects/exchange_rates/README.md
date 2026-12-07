# exchange_rates dbt project

Models built on top of the raw exchange rates table that the `exchange_rates_to_bq`
DAG loads into BigQuery. This is a standalone dbt project: it runs in Airflow and
from your terminal with the same code. Only the target in `profiles.yml` changes.

| Target | Used by | Authentication | Builds models in |
| --- | --- | --- | --- |
| `dev` (default) | you, locally | service account key (`BQ_SA_KEY_JSON`, exported by you) | `exchange_rates_dev` (`DBT_DEV_DATASET`) |
| `prod` | Airflow (`dags/exchange_rates_dbt.py`, via Cosmos) | service account key (`BQ_SA_KEY_JSON`, set by the DAG from the Airflow Variable `bq_loader_sacc_key`) | `exchange_rates` (`BQ_DATASET_ID`) |

Both targets connect the same way (`dev` reuses every `prod` setting in
`profiles.yml` except the dataset) and read the same raw source table
(`_sources.yml`). Local runs write only to the dev dataset, so they never overwrite
what Airflow builds.

## Running dbt locally

One-time setup, from this folder:

```sh
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt   # same versions as the Airflow image
source .venv/bin/activate
```

In each new terminal, export the service account key (the same JSON key as the
Airflow Variable `bq_loader_sacc_key`; keep the file outside the repository):

```sh
export BQ_SA_KEY_JSON="$(cat /path/to/key.json)"
```

Then, from this folder (dbt finds `profiles.yml` here):

```sh
dbt debug                                   # check the connection
dbt build                                   # run + test every model, in exchange_rates_dev
dbt build -s stg_exchange_rates             # one model
dbt build -s stg_exchange_rates --full-refresh   # rebuild an incremental model from scratch
```

The service account needs to be able to read the raw table and to create tables in
the dev dataset. dbt creates the dataset (location EU) if it doesn't exist.

Environment variables:

- `BQ_SA_KEY_JSON`: the service account key, as a JSON string (required to connect)
- `DBT_TARGET` (optional): target to use when `--target` isn't given (default `dev`)
- `DBT_DEV_DATASET` (optional): dataset the `dev` target builds into (default `exchange_rates_dev`)
- `BQ_PROJECT_ID`, `BQ_DATASET_ID`, `BQ_TABLE_ID` (optional): where the raw table is (defaults
  match `include/exchange_rates/config.py`)

## Running in Airflow

`dags/exchange_rates_dbt.py` runs this project with Cosmos whenever the raw table
is updated. It uses the `prod` target and dbt from the image's `dbt_venv`, which the
`Dockerfile` installs from this folder's `requirements.txt`. Change the dbt versions
there only, so local and Airflow runs stay on the same versions.
