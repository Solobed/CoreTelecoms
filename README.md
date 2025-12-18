# CoreTelecoms: Unified Customer Experience Data Platform

## Project Overview
CoreTelecoms, a leading US telecom provider, is facing a major customer retention crisis. Data is currently siloed across Social Media (JSON), Call Center Logs (CSV), Website Forms (Postgres), and Agent lists (Google Sheets).

This project implements a **Production-Grade Data Platform** that unifies these sources into a central Data Warehouse. By providing a single source of truth for Analytics and ML, this platform enables CoreTelecoms to identify churn patterns and save millions in customer retention.

---

## Architecture & Workflow
The platform follows the **Medallion Architecture** (Raw > Silver > Gold):
1.  **Ingestion (Raw Layer):** Custom Python extractors read from S3, Postgres (SSM credentials), and Google Sheets API. Data is stored in **S3 as Parquet** files with metadata.
2.  **Storage:** **Amazon Redshift** serves as the central Data Warehouse.
3.  **Transformation:** **dbt** is used to clean messy emails, standardize column naming, and join datasets into enriched analytical models.
4.  **Orchestration:** **Apache Airflow** manages the end-to-end workflow, ensuring retries and failure alerts.
5.  **Infrastructure:** IAM, S3, Redshift, and Networking are provisioned via **Terraform**.

---

## Tech Stack
* **Orchestration:** Apache Airflow
* **Infrastructure:** Terraform (AWS Provider)
* **Data Lake:** Amazon S3 (Parquet format)
* **Data Warehouse:** Amazon Redshift
* **Transformation:** dbt (data build tool)
* **Containerization:** Docker & Docker Compose

---

## Project Structure
```text
CORETELECOMS/
├── dags/coretelecoms/       # Airflow DAGs
│   └── coretelecoms_pipeline.py
├── dbt_project/             # dbt transformations & models
├── scripts/                 # Extraction scripts (Python)
│   ├── load_agents.py       # Google Sheets Ingestion
│   ├── load_customers.py    # S3 Customer Ingestion
│   ├── redshift_spectrum.py # External table setup
│   └── setup.sh             # Env initialization
├── terraform/               # Infrastructure as Code
│   ├── data_lake.tf         # S3 buckets
│   ├── redshift.tf          # Redshift cluster
│   └── providers.tf         # AWS configuration
├── Dockerfile               # Production image build
├── compose.yaml             # Local stack deployment
└── requirements.txt         # Python dependencies
```

## Setup & Installation

1. Prerequisites

Before starting, ensure you have installed and configured the following:

* AWS CLI: Configured for region eu-north-1 (Stockholm).
* Terraform & Docker: Installed locally.
* Google Cloud: A private Google Sheet with a Service Account JSON key for Agent data extraction.

2. Infrastructure Deployment (IaC)

Provision cloud resources (S3, Redshift, IAM) with a few commands:
```bash
cd terraform
terraform init
terraform apply
```

3. Environment Setup

Create a `.env` file at the project root to manage secrets locally:
```text
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
GOOGLE_SERVICE_ACCOUNT_JSON=path/to/your/key.json
REDSHIFT_HOST=host
REDSHIFT_PORT=port
REDSHIFT_NAME=redshift
REDSHIFT_USER=user
REDSHIFT_PASSWORD=password
EMAIL_ADDRESS=email
EMAIL_PASSWORD=password
```

4. Running the Platform

Launch the orchestrated environment with Docker Compose:
```bash
docker compose up -d
```
* 🌐 Airflow Interface: Once running, access the UI at http://localhost:8080.

## Best Practices Implemented

* **Idempotency** : DAGs are designed to ensure re-runs do not duplicate data.
* **Security** : Uses IAM roles and AWS SSM Parameter Store.
* **Scalability** : Uses Parquet format and Redshift Spectrum for efficient handling of large data volumes.

