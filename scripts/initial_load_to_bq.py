import json

from google.cloud import bigquery

# BigQuery destination: replace with your own project, dataset and table
PROJECT_ID = "cedar-league-516812-u6"
DATASET_ID = "exchange_rates"
TABLE_ID = "daily_exchange_rates"

# Flatten json records
with open('data.json') as f:
    json_data = json.load(f)

flattened_data_file_path = 'flattened_data.json'

with open(flattened_data_file_path, 'w') as f:
    f.write('\n'.join(json.dumps(record) for record in json_data))

# Init client (authenticates with Application Default Credentials)
client = bigquery.Client(project=PROJECT_ID)
table_ref = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"

# Define schema
schema = [
    bigquery.SchemaField("date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("base", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("quote", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("rate", "FLOAT64", mode="REQUIRED"),
]

job_config = bigquery.LoadJobConfig(
    schema=schema,
    source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    # Initial load: replace any existing data in the table
    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
)

# Load to the table
with open(flattened_data_file_path, 'rb') as f:
    load_job = client.load_table_from_file(f, table_ref, job_config=job_config)

load_job.result()  # Wait for the load job to finish; raises on error

table = client.get_table(table_ref)
print(f"Loaded {load_job.output_rows} rows into {table_ref} (table now has {table.num_rows} rows)")
