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

def process_excels(**kwargs):
    files = glob.glob(os.path.join(OUTPUT_DIR, "2022*.xlsx"))
    if not files:
        logging.warning("No se encontraron excels que empiecen con 2022 en la carpeta.")
        return

    for file in files:
        logging.info(f"[DEBUG] Procesando archivo: {file}")
        try:
            # Leer la hoja 2 (índice 1)
            df = pd.read_excel(file, sheet_name=1)

            # Normalizar tiempos
            df["Tiempo entrada"] = pd.to_datetime(df["Tiempo entrada"], errors="coerce")

            # Crear intervalo de 1 minuto (floor)
            df["Intervalo"] = df["Tiempo entrada"].dt.floor("T")

            # Rango de minutos desde el primero al último
            all_minutes = pd.date_range(df["Intervalo"].min(), df["Intervalo"].max(), freq="T")
            resumen = pd.DataFrame({
                "Hora Inicio": all_minutes,
                "Hora Fin": all_minutes + pd.Timedelta(minutes=1)
            })

            # Agrupación
            grouped = df.groupby(["Intervalo", "Dirección", "Carga"]).agg(
                total_hormigas=("ID", "count"),
                velocidad_prom=("Velocidad prom. [mm/s]", "mean"),
                area_mediana=("Área mediana [mm²]", "median"),
                largo_mediana=("Largo mediana [mm]", "median"),
                ancho_mediana=("Ancho mediana [mm]", "median"),
            ).reset_index()

            # Pivot para columnas fijas
            pivoted = grouped.pivot_table(
                index="Intervalo",
                columns=["Dirección", "Carga"],
                values=["total_hormigas", "velocidad_prom", "area_mediana", "largo_mediana", "ancho_mediana"]
            )

            # Flatten columnas
            pivoted.columns = [
                f"{metric}_{dir}_{carga}"
                for metric, dir, carga in pivoted.columns
            ]
            pivoted = pivoted.reset_index()

            # Merge con el rango completo de minutos
            resumen = resumen.merge(pivoted, left_on="Hora Inicio", right_on="Intervalo", how="left").drop(columns=["Intervalo"])

            # Rellenar vacíos con 0 para los totales, NaN para promedios/medianas
            for col in resumen.columns:
                if col.startswith("total_hormigas"):
                    resumen[col] = resumen[col].fillna(0).astype(int)

            # Guardar CSV
            out_file = file.replace(".xlsx", "_resumen.csv")
            resumen.to_csv(out_file, index=False)
            logging.info(f"[DEBUG] Guardado resumen en: {out_file}")

        except Exception as e:
            logging.error(f"[ERROR] Falló el procesamiento de {file}: {e}")
            continue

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

    t3_process = PythonOperator(
        task_id='process_excels',
        python_callable=process_excels
    )

    t1_download >> t2_check >> t3_process
