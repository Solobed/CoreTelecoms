import os
import awswrangler as wr
import pandas as pd
from datetime import datetime
import boto3
import gspread

session = boto3.Session(
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    region_name=os.getenv("AWS_DEFAULT_REGION")
)

def read_google_sheet(sheet_id):
    path_to_json = os.getenv('GOOGLE_APPLICATION_CREDENTIALS', './modified-badge-470815-e9-6f7efcea5d95.json')

    # Authentification avec le compte de service
    gc = gspread.service_account(filename=path_to_json)

    # Ouvrir le sheet par son ID (trouvable dans l'URL du navigateur)
    sh = gc.open_by_key(sheet_id)

    # Sélectionner la première feuille (onglet)
    worksheet = sh.get_worksheet(0)

    # Récupérer toutes les données sous forme de liste de dictionnaires
    data = worksheet.get_all_records()

    # Convertir en DataFrame Pandas
    df = pd.DataFrame(data)

    return df

def mask(content):
    return f"{a[:2] + "x"*(len(content)-2)}"

def agents_data_ingestion_raw(session, sheet_id):

    target_prefix = f"s3://coretelecoms-data-raw/raw/agents/"

    df = read_google_sheet(sheet_id)
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]

    df['load_timestamp'] = datetime.utcnow()

    dst_path = f"{target_prefix}agents.parquet"

    # Écriture parquet
    wr.s3.to_parquet(
        df=df,
        path=dst_path,
        boto3_session=session
    )

def agents_data_ingestion_processed(session):

    source_prefix = f"s3://coretelecoms-data-raw/raw/agents/agents.parquet"
    target_prefix = f"s3://coretelecoms-data-raw/processed/agents/"

    if not wr.s3.does_object_exist(source_prefix, boto3_session=session):
        print(f"Aucun fichier trouvé à la source : {source_prefix}")
        return
    
    df['name']=df["name"].apply(mask)


    wr.s3.to_parquet(
        df=df,
        path=target_prefix,
        boto3_session=session,
        mode="overwrite",
        database="coretelecoms_glue_database",
        table='agents',
        dataset=True,
        filename_prefix='agents_'
    )

    print("Agents ingestion successful")


agents_data_ingestion_raw(session)
agents_data_ingestion_processed(session)
