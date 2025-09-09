from airflow import DAG
from airflow.operators.python import PythonOperator  # type: ignore
from datetime import datetime, timedelta
import os
import gdown
import glob
import logging
import pandas as pd

# --------------------
# CONFIG
# --------------------
FOLDER_URL = "https://drive.google.com/drive/folders/13_B-hYvBePEZ0mHNoo-LKur53qOtRszX"
OUTPUT_DIR = "/usr/local/airflow/output/gdrive_excels"
FINAL_OUTPUT = "/usr/local/airflow/output/final_output.xlsx"

# Crear la carpeta dentro del contenedor (se reflejará en tu PC)
os.makedirs(OUTPUT_DIR, exist_ok=True)

default_args = {
    'owner': 'julian',
    'start_date': datetime.today() - timedelta(days=1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
    'depends_on_past': False
}

# --------------------
# FUNCIONES
# --------------------

def download_excels(**kwargs):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    folder_id = FOLDER_URL.split('/')[-1]
    gdrive_folder_url = f"https://drive.google.com/drive/folders/{folder_id}"

    logging.info(f"[DEBUG] Intentando descargar archivos de: {gdrive_folder_url}")
    try:
        gdown.download_folder(url=gdrive_folder_url, output=OUTPUT_DIR, quiet=False, use_cookies=False)
        logging.info(f"[DEBUG] Descarga completada.")
    except Exception as e:
        logging.error(f"[ERROR] No se pudo descargar: {e}")
        raise e

def check_excels(**kwargs):
    files = glob.glob(os.path.join(OUTPUT_DIR, "*.xlsx"))
    if not files:
        logging.warning("[WARNING] No se encontraron archivos Excel.")
    else:
        logging.info(f"[DEBUG] Archivos encontrados: {files}")

    # Probar lectura de cada Excel
    for f in files:
        try:
            df = pd.read_excel(f)
            logging.info(f"[DEBUG] {f} leído correctamente. Filas: {len(df)}, Columnas: {len(df.columns)}")
        except Exception as e:
            logging.error(f"[ERROR] No se pudo leer {f}: {e}")

# --------------------
# DAG
# --------------------
with DAG(
    dag_id='gdrive_excel_debug',
    description='DAG para depurar descarga y lectura de excels de Google Drive',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['gdrive', 'excel', 'debug']
) as dag:

    t1_download = PythonOperator(
        task_id='download_excels',
        python_callable=download_excels
    )

    t2_check = PythonOperator(
        task_id='check_excels',
        python_callable=check_excels
    )

    t1_download >> t2_check
