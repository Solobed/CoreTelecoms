import os
import awswrangler as wr
import pandas as pd
from datetime import datetime
import psycopg2
import boto3

def get_name(path):
    filename = os.path.basename(path)
    return filename.split(".")[0]

def get_datetime_from_filename(filename):
    filename = get_name(filename)
    return datetime.strptime(filename[-10:], "%Y-%m-%d").strftime("%Y-%m-%d")

# ---------------- Call Logs ----------------
def _call_logs_data_ingestion():
    today_date = '2025-11-23'

    source_prefix = f"s3://coretelecoms-lake/call_logs/call_logs_day_{today_date}.csv"
    target_prefix = f"s3://coretelecoms-data-raw/raw/call_logs/"


    if not wr.s3.does_object_exist(source_prefix):
        print(f"Aucun fichier trouvé à la source : {source_prefix}")
        return

    df = wr.s3.read_csv(source_prefix)

    # Nettoyage noms colonnes
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    df.rename(columns={'unnamed:0':'id'}, inplace=True)

    # Normalisation
    if 'complaint_category' in df.columns:
        df['complaint_category'] = df['complaint_category'].str.strip().str.upper()
    if 'resolution_status' in df.columns:
        df['resolution_status'] = df['resolution_status'].str.strip().str.upper()

    # Typage datetime
    df['call_start_time'] = pd.to_datetime(df['call_start_time'], errors='coerce')
    df['call_end_time'] = pd.to_datetime(df['call_end_time'], errors='coerce')
    df['calllogs_generation_date'] = today_date
    df.rename(columns={'calllogs_generation_date': 'partition_date'}, inplace=True)

    # Load timestamp
    df['load_timestamp'] = datetime.utcnow()

    # Ecriture parquet partitionnée
    wr.s3.to_parquet(
        df=df,
        path=target_prefix,
        mode="overwrite_partitions",
        database="coretelecoms_glue_database",
        table='call_logs',
        dataset=True,
        filename_prefix='call_logs_',
        partition_cols=["partition_date"],
        # boto3_session=session
    )
    print("Call Logs ingestion successful")

# ---------------- Social Medias ----------------
def _social_medias_data_ingestion():

    today_date = '2025-11-23'

    source_prefix = f"s3://coretelecoms-lake/social_medias/media_complaint_day_{today_date}.json"
    target_prefix = f"s3://coretelecoms-data-raw/raw/social_medias/"

    if not wr.s3.does_object_exist(source_prefix):
        print(f"Aucun fichier trouvé à la source : {source_prefix}")
        return

    df = wr.s3.read_json(source_prefix)

    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]

    # Normalisation
    if 'complaint_category' in df.columns:
        df['complaint_category'] = df['complaint_category'].str.strip().str.upper()
    if 'resolution_status' in df.columns:
        df['resolution_status'] = df['resolution_status'].str.strip().str.upper()

    # Partition
    df['media_complaint_generation_date'] = today_date
    df.rename(columns={'media_complaint_generation_date':'partition_date'}, inplace=True)

    # Load timestamp
    df['load_timestamp'] = datetime.utcnow()

    # Ecriture parquet
    wr.s3.to_parquet(
        df=df,
        path=target_prefix,
        mode="overwrite_partitions",
        database="coretelecoms_glue_database",
        table='social_medias',
        dataset=True,
        filename_prefix='social_medias_',
        partition_cols=["partition_date"]
    )
    print("Social Media ingestion successful")

# ---------------- Website Form ----------------
def _website_data_ingestion():

    conn = psycopg2.connect(
        host=os.getenv("DB_HOST"),
        port=s.getenv("DB_HOST"),
        database=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD")
    )

    target_prefix = f"s3://coretelecoms-data-raw/raw/website/"

    sql = f"SELECT * FROM customer_complaints.web_form_request_{target_date.replace('-', '_')};"
    try:
        df = pd.read_sql(sql, conn)
    except Exception as e:
        print(f"Erreur : La table pour la date {target_date} est introuvable. Details: {e}")
        return

    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    df.rename(columns={'column1':'id'}, inplace=True)

    df['webform_generation_date'] = target_date
    df.rename(columns={'webform_generation_date':'partition_date'}, inplace=True)

    # Normalisation
    if 'complaint_category' in df.columns:
        df['complaint_category'] = df['complaint_category'].str.strip().str.upper()
    if 'resolution_status' in df.columns:
        df['resolution_status'] = df['resolution_status'].str.strip().str.upper()

    # Typage datetime
    df['request_date'] = pd.to_datetime(df['request_date'], errors='coerce')
    df['resolution_date'] = pd.to_datetime(df['resolution_date'], errors='coerce')

    df['load_timestamp'] = datetime.utcnow()

    wr.s3.to_parquet(
        df=df,
        path=target_prefix,
        boto3_session=session,
        mode="overwrite_partitions",
        database="coretelecoms_glue_database",
        table='website',
        dataset=True,
        filename_prefix='website_',
        partition_cols=["partition_date"]
    )
    print("Website ingestion successful")


def send_airflow_error_mail(email_destinataire, dag_id, task_id, execution_date, log_url, erreur):
    adresse_gmail = os.environ.get("EMAIL_ADDRESS")
    mot_de_passe = os.environ.get("EMAIL_PASSWORD")

    serveur = smtplib.SMTP('smtp.gmail.com', 587)
    serveur.starttls()
    serveur.login(adresse_gmail, mot_de_passe)

    email = MIMEMultipart()
    email['From'] = adresse_gmail
    email['To'] = email_destinataire
    email['Subject'] = f"[ALERTE] Échec DAG Airflow : {dag_id}"

    corps_email_html = f"""
    <html>
    <body>
        <div style="font-family: Arial, sans-serif; color: #333;">
            <h2 style="color: #D32F2F;">Échec d'une tâche Airflow</h2>
            <p><strong>DAG :</strong> {dag_id}</p>
            <p><strong>Tâche :</strong> {task_id}</p>
            <p><strong>Date d'exécution :</strong> {execution_date}</p>
            <p><strong>Erreur :</strong></p>
            <pre style="background-color: #f8d7da; color: #721c24; padding: 10px; border-radius: 5px;">{erreur}</pre>
            <p><strong>Logs :</strong> <a href="{log_url}">{log_url}</a></p>
            <br>
            <p>Merci de vérifier rapidement la tâche concernée.</p>
            <p style="font-size: 12px; color: #888;">Cordialement,<br>L'équipe Data Engineering</p>
        </div>
    </body>
    </html>
    """
    email.attach(MIMEText(corps_email_html, 'html'))
    serveur.send_message(email)
    serveur.quit()

def task_failure_alert(context):
    task_instance = context["task_instance"]
    dag_id = context["dag"].dag_id
    task_id = task_instance.task_id
    execution_date = context["execution_date"]
    log_url = task_instance.log_url
    erreur = str(context.get("exception", "Aucune exception détaillée"))

    # Envoi du mail
    send_airflow_error_mail(
        email_destinataire="team@coretelecoms.com",
        dag_id=dag_id,
        task_id=task_id,
        execution_date=execution_date,
        log_url=log_url,
        erreur=erreur
    )