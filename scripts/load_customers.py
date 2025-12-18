import os
import awswrangler as wr
import pandas as pd
from datetime import datetime
import boto3

session = boto3.Session(
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    region_name=os.getenv("AWS_DEFAULT_REGION")
)

us_states_mapping = {
    'AL': 'Alabama', 'AK': 'Alaska', 'AZ': 'Arizona', 'AR': 'Arkansas', 'CA': 'California',
    'CO': 'Colorado', 'CT': 'Connecticut', 'DE': 'Delaware', 'FL': 'Florida', 'GA': 'Georgia',
    'HI': 'Hawaii', 'ID': 'Idaho', 'IL': 'Illinois', 'IN': 'Indiana', 'IA': 'Iowa',
    'KS': 'Kansas', 'KY': 'Kentucky', 'LA': 'Louisiana', 'ME': 'Maine', 'MD': 'Maryland',
    'MA': 'Massachusetts', 'MI': 'Michigan', 'MN': 'Minnesota', 'MS': 'Mississippi', 'MO': 'Missouri',
    'MT': 'Montana', 'NE': 'Nebraska', 'NV': 'Nevada', 'NH': 'New Hampshire', 'NJ': 'New Jersey',
    'NM': 'New Mexico', 'NY': 'New York', 'NC': 'North Carolina', 'ND': 'North Dakota', 'OH': 'Ohio',
    'OK': 'Oklahoma', 'OR': 'Oregon', 'PA': 'Pennsylvania', 'RI': 'Rhode Island', 'SC': 'South Carolina',
    'SD': 'South Dakota', 'TN': 'Tennessee', 'TX': 'Texas', 'UT': 'Utah', 'VT': 'Vermont',
    'VA': 'Virginia', 'WA': 'Washington', 'WV': 'West Virginia', 'WI': 'Wisconsin', 'WY': 'Wyoming',
    'DC': 'District of Columbia', 'AS': 'American Samoa', 'GU': 'Guam', 'MP': 'Northern Mariana Islands',
    'PR': 'Puerto Rico', 'VI': 'Virgin Islands', 'FM': 'Micronesia'
}

def enrich_customer_geography(df, states_map):
    # Extraction via Regex
    regex_pattern = r'\n(?P<city>.*),\s+(?P<state>[A-Z]{2})\s+\d{5}'
    df[['city', 'state']] = df['address'].str.extract(regex_pattern)

    # Mapping vers le nom complet
    df['state'] = df['state'].map(states_map)

    # Nettoyage
    df['city'] = df['city'].str.strip().str.title() # .title() pour mettre "New York" au lieu de "NEW YORK"

    return df

def email_mask(email):
    a,b = email.split("@")
    return f"{a[:2] + "x"*(len(a)-2)}@{b}"

def mask(content):
    return f"{a[:2] + "x"*(len(content)-2)}"

def customers_data_ingestion_raw(session):

    source_prefix = f"s3://coretelecoms-lake/customers/customers_dataset.csv"
    target_prefix = f"s3://coretelecoms-data-raw/raw/customers/"

    if not wr.s3.does_object_exist(source_prefix, boto3_session=session):
        print(f"Aucun fichier trouvé à la source : {source_prefix}")
        return

    df = wr.s3.read_csv(source_prefix, boto3_session=session)
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    df['email'] = df['email'].str.strip().str.lower()

    df['email'] = df['email'].str.replace('gmail.om', 'gmail.com', regex=False) \
                             .str.replace('hotmai.com', 'hotmail.com', regex=False)

    # df = enrich_customer_geography(df, us_states_mapping)

    df['load_timestamp'] = datetime.utcnow()

    dst_path = f"{target_prefix}customers.parquet"

    # Écriture parquet
    wr.s3.to_parquet(
        df=df,
        path=dst_path,
        boto3_session=session
    )
    
    print("Customers ingestion successful")


def customers_data_ingestion_processed(session):

    source_prefix = f"s3://coretelecoms-data-raw/raw/customers/customers.parquet"
    target_prefix = f"s3://coretelecoms-data-raw/processed/customers/"

    if not wr.s3.does_object_exist(source_prefix, boto3_session=session):
        print(f"Aucun fichier trouvé à la source : {source_prefix}")
        return

    df = wr.s3.read_csv(source_prefix, boto3_session=session)
   
    df = enrich_customer_geography(df, us_states_mapping)
    
    df['address']=df["address"].apply(mask)
    df['name']=df["name"].apply(mask)

    df['email']=df["email"].apply(email_mask)
    
    df['load_timestamp'] = datetime.utcnow()    

    wr.s3.to_parquet(
        df=df,
        path=target_prefix,
        boto3_session=session,
        mode="overwrite",
        database="coretelecoms_glue_database",
        table='customers',
        dataset=True,
        filename_prefix='customers_'
    )

    print("Customers processed successfully")


customers_data_ingestion_raw(session)
customers_data_ingestion_processed(session)
