FROM astrocrpublic.azurecr.io/runtime:3.4-1

# dbt in its own virtualenv, apart from Airflow's packages (run by Cosmos, see
# dags/exchange_rates_dbt.py). Same pinned versions as a local install: see
# dbt_projects/exchange_rates/requirements.txt (stable releases installable on the
# image's Python 3.14). The project files are already copied in by the base image.
RUN python -m venv dbt_venv && \
    dbt_venv/bin/pip install --no-cache-dir -r dbt_projects/exchange_rates/requirements.txt

# Mask the Variable holding the BigQuery service account key (bq_loader_sacc_key) in
# the UI and logs: its name matches none of Airflow's default sensitive names.
ENV AIRFLOW__CORE__SENSITIVE_VAR_CONN_NAMES=sacc_key
