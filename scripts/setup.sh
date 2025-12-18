#!/bin/bash

set -e


python3 /opt/airflow/scripts/load_agents.py
python3 /opt/airflow/scripts/load_customers.py
python3 /opt/airflow/scripts/load_customers.py


python3 /opt/airflow/scripts/redshift_spectrum.py


mkdir -p /root/.dbt

cat > /root/.dbt/profiles.yml <<EOL
dbt_project:
  target: dev
  outputs:
    dev:
      type: postgres
      host: ${REDSHIFT_HOST}
      user: ${REDSHIFT_USER}
      password: ${REDSHIFT_PASSWORD}
      port: ${REDSHIFT_PORT}
      threads: 2
      dbname: ${REDSHIFT_DB}
      schema: public
EOL

echo "Profiles.yml generated"

# # Launching dbt commands
# dbt debug --project-dir /opt/airflow/dbt_project
# dbt run --project-dir /opt/airflow/dbt_project
