import os
import awswrangler as wr
from datetime import datetime

session = boto3.Session(
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    region_name=os.getenv("AWS_DEFAULT_REGION")
)


def get_name(path):
    filename = os.path.basename(path)
    return filename.split(".")[0]

def get_datetime(filename):
    filename = get_name(filename)
    return datetime.strptime(filename[-10:], "%Y-%m-%d").strftime("%Y-%m-%d")

def get_partition_date(filename):
    return filename.split("partition_date=")[1][:10]

def data_ingestion(session):

    prefixes = ["social_medias"] ,"call logs",

    for source in prefixes:

        # Définition des chemins S3
        source_prefix = f"s3://coretelecoms-lake/{source}/"
        target_prefix = f"s3://coretelecoms-data-raw/raw/{source}/"

        # Liste des fichiers dans le bucket source
        source_files = wr.s3.list_objects(source_prefix, boto3_session=session)
        source_basenames = { get_datetime(path) for path in source_files }

        # Liste des fichiers déjà transformés dans le datalake
        target_files = wr.s3.list_objects(target_prefix, boto3_session=session)
        target_basenames = { get_partition_date(path) for path in target_files }

        # Détection des nouveaux fichiers
        new_basenames = source_basenames - target_basenames

        # Construction des vrais chemins complets vers les fichiers à traiter
        file_paths = [ path for path in source_files if get_datetime(path) in new_basenames ]

        print(f"Nouveaux fichiers détectés : {file_paths}")

        # Transformation et écriture en Parquet
        if file_paths:
            for src_path in file_paths:
                if src_path.endswith(".csv"):
                    df = wr.s3.read_csv(src_path, boto3_session=session)

                elif src_path.endswith(".json"):
                    df = wr.s3.read_json(src_path, boto3_session=session)

                # Add Metadata
                df["load_timestamp"] = datetime.utcnow()
                df["partition_date"] = get_datetime(src_path)

                wr.s3.to_parquet(
                    df=df,
                    path=target_prefix,
                    boto3_session=session,
                    mode="overwrite_partitions",
                    database="coretelecoms_glue_database",
                    table=source,
                    dataset=True,
                    filename_prefix=f'{source}_',
                    partition_cols=["partition_date"]
                )

        else:
            print("Aucun nouveau fichier")


data_ingestion(session)