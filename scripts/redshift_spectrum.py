import psycopg2
import os

conn = psycopg2.connect(
    host=os.environ["REDSHIFT_HOST"],
    port=os.environ["REDSHIFT_PORT"],
    dbname=os.environ["REDSHIFT_DB"],
    user=os.environ["REDSHIFT_USER"],
    password=os.environ["REDSHIFT_PASSWORD"]
)

sql = f"""
CREATE EXTERNAL SCHEMA IF NOT EXISTS s3_spectrum_random_profile
FROM DATA CATALOG 
DATABASE 'cde_glue_database' 
IAM_ROLE 'arn:aws:iam::{os.environ['ACCOUNT_ID']}:role/redshift-dedicated-role';
"""

with conn.cursor() as cur:
    cur.execute(sql)
    conn.commit()

conn.close()

print("External schema ready")