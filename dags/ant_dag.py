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
ANT_FOLDER_URL = "https://drive.google.com/drive/folders/1RfMWZVQh8KA9LSo-q8ygi7pMOaPAatt0"
SENSOR_FOLDER_URL = "https://drive.google.com/drive/folders/1dsEKl4kFsxfIJLgk3lSzMcYtmf9m_xMR"

OUTPUT_ANT_DIR = "/usr/local/airflow/output/ant"
OUTPUT_SENSOR_DIR = "/usr/local/airflow/output/sensor"
FINAL_OUTPUT_DIR = "/usr/local/airflow/output/final"

os.makedirs(OUTPUT_ANT_DIR, exist_ok=True)
os.makedirs(OUTPUT_SENSOR_DIR, exist_ok=True)
os.makedirs(FINAL_OUTPUT_DIR, exist_ok=True)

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

def download_excels(url, output_dir, **kwargs):
    """Descargar excels de una carpeta de Google Drive"""
    try:
        gdown.download_folder(
            url=url,
            output=output_dir,
            quiet=False,
            use_cookies=False
        )
        logging.info(f"[DEBUG] Descarga completada en {output_dir}")
    except Exception as e:
        logging.error(f"[ERROR] No se pudo descargar {url}: {e}")
        raise e

def check_excels(folder, **kwargs):
    files = glob.glob(os.path.join(folder, "*.xlsx"))
    if not files:
        logging.warning(f"[WARNING] No se encontraron excels en {folder}.")
    else:
        logging.info(f"[DEBUG] Archivos encontrados en {folder}: {files}")

    for f in files:
        try:
            df = pd.read_excel(f)
            logging.info(f"[DEBUG] {f} leído correctamente. Filas: {len(df)}, Columnas: {len(df.columns)}")
        except Exception as e:
            logging.error(f"[ERROR] No se pudo leer {f}: {e}")

def process_ant(folder, **kwargs):
    logging.basicConfig(level=logging.INFO)
    files = glob.glob(os.path.join(folder, "*.xlsx"))

    if not files:
        logging.warning(f"[WARNING] No se encontraron archivos .xlsx en {folder}")
        return

    for file in files:
        # Salida temporal para unir luego con sensor
        output_file = os.path.join(folder, os.path.basename(file).replace(".xlsx", "_temporal.xlsx"))
        logging.info(f"[INFO] Procesando archivo: {file}")

        try:
            # ---------- leer ----------
            df = pd.read_excel(file, sheet_name=1)
            df.columns = df.columns.str.strip()

            # ---------- columnas de tiempo ----------
            df["Tiempo entrada"] = pd.to_datetime(df.get("Tiempo entrada"), errors="coerce")
            df["Tiempo salida"]  = pd.to_datetime(df.get("Tiempo salida"), errors="coerce")

            # ---------- extraer fecha/hora del nombre del video ----------
            vid_col = next((c for c in df.columns if "Video" in c), None)
            if vid_col:
                df["Video_datetime"] = pd.to_datetime(
                    df[vid_col].astype(str)
                                .str.extract(r'(\d{4}-\d{2}-\d{2}T\d{2}_\d{2}_\d{2})')[0]
                                .str.replace("_", ":"),
                    errors="coerce"
                )
            else:
                df["Video_datetime"] = pd.NaT

            start_time = df["Video_datetime"].min()
            if pd.isna(start_time):
                start_time = df["Tiempo entrada"].min()

            end_time = df["Video_datetime"].max()
            if pd.isna(end_time):
                end_time = df["Tiempo entrada"].max()
            end_time = end_time + pd.Timedelta(minutes=30)

            if pd.isna(start_time) or pd.isna(end_time):
                logging.error("[ERROR] No se pudo determinar start_time o end_time.")
                continue

            logging.info(f"[DEBUG] start_time: {start_time}  end_time(+30m): {end_time}")

            # ---------- timeline ----------
            timeline = pd.DataFrame({"Hora Inicio": pd.date_range(start=start_time, end=end_time, freq="T")})
            timeline["Hora Fin"] = timeline["Hora Inicio"] + pd.Timedelta(minutes=1)

            # ---------- normalizar Dirección ----------
            dir_col = None
            for cand in ["Dirección","Direccion","Dir","direccion"]:
                if cand in df.columns:
                    dir_col = cand
                    break
            if dir_col is None:
                logging.error("[ERROR] No se encontró columna de Dirección.")
                continue

            df["Direccion_norm"] = df[dir_col].astype(str).str.upper().str.strip()
            df["Direccion_norm"] = df["Direccion_norm"].replace({
                "ENTRANDO":"EN","ENTRADA":"EN","ENTER":"EN","IN":"EN","E":"EN","EN":"EN",
                "SALIENDO":"SN","SALIDA":"SN","OUT":"SN","S":"SN","SN":"SN"
            })

            # ---------- clasificar carga ----------
            carga_col = None
            for cand in ["Carga","Carga_bin","carga"]:
                if cand in df.columns:
                    carga_col = cand
                    break
            if carga_col is None:
                logging.error("[ERROR] No se encontró columna 'Carga'.")
                continue

            df["Carga_bin"] = df[carga_col].astype(str).str.strip().str.lower().apply(
                lambda x: "Cargadas" if x in ("si","sí","s","1","true","yes") else "Sin carga"
            )

            # ---------- asignar minuto ----------
            def get_interval_start(ts, base):
                if pd.isna(ts): return pd.NaT
                delta_minutes = int((ts - base).total_seconds() // 60)
                return base + pd.Timedelta(minutes=delta_minutes)

            df["Hora Inicio"] = df["Tiempo entrada"].apply(lambda x: get_interval_start(x, start_time))

            # ---------- columnas de valores ----------
            vel_col = next((c for c in df.columns if "Velocidad" in c), "Velocidad prom. [mm/s]")
            area_col = next((c for c in df.columns if "Área" in c or "Area" in c), "Área mediana [mm²]")
            largo_col = next((c for c in df.columns if "Largo" in c), "Largo mediana [mm]")
            ancho_col = next((c for c in df.columns if "Ancho" in c), "Ancho mediana [mm]")

            # ---------- agrupar ----------
            df_groupable = df.dropna(subset=["Hora Inicio"]).copy()

            grouped = df_groupable.groupby(["Hora Inicio","Direccion_norm","Carga_bin"]).agg(
                total_hormigas = ("Tiempo entrada","count"),
                velocidad_prom  = (vel_col, "mean"),
                area_mediana    = (area_col, "mean"),
                largo_mediana   = (largo_col, "mean"),
                ancho_mediana   = (ancho_col, "mean")
            ).reset_index()

            # ---------- pivot ----------
            pivot = grouped.pivot_table(
                index="Hora Inicio",
                columns=["Direccion_norm","Carga_bin"],
                values=["total_hormigas","velocidad_prom","area_mediana","largo_mediana","ancho_mediana"]
            )

            # aplanamos columnas existentes en pivot a keys como 'total_hormigas_EN_Cargadas'
            pivot.columns = [f"{metric}_{dir}_{carga}" for metric,dir,carga in pivot.columns.to_flat_index()]
            pivot = pivot.reset_index()

            # ---------- merge con timeline ----------
            result = timeline.merge(pivot, on="Hora Inicio", how="left")

            # ---------- construir DataFrame final con orden y nombres explícitos ----------
            # métricas y orden que queremos (dir: EN then SN, cargas: Cargadas then Sin carga)
            metrics = ["total_hormigas","velocidad_prom","area_mediana","largo_mediana","ancho_mediana"]
            dirs = ["EN","SN"]
            cargas = ["Cargadas","Sin carga"]

            def display_name(metric, dir, carga):
                if metric == "total_hormigas":
                    dir_label = "entrando al nido (EN)" if dir == "EN" else "saliendo del nido (SN)"
                    return f"Total hormigas {dir_label}_{carga}"
                if metric == "velocidad_prom":
                    return f"Velocidad promedio {dir} [mm/s]_{carga}"
                if metric == "area_mediana":
                    return f"Área mediana {dir} [mm²]_{carga}"
                if metric == "largo_mediana":
                    return f"Largo mediana {dir} [mm]_{carga}"
                if metric == "ancho_mediana":
                    return f"Ancho mediana {dir} [mm]_{carga}"
                return f"{metric}_{dir}_{carga}"

            # iniciamos final_df con Hora Inicio / Hora Fin
            final_df = result[["Hora Inicio","Hora Fin"]].copy()

            # para cada combinación, tomamos la columna result[orig_key] si existe, si no, ponemos 0 (para counts) o NaN (para métricas)
            for metric in metrics:
                for dir in dirs:
                    for carga in cargas:
                        orig_key = f"{metric}_{dir}_{carga}"
                        out_col = display_name(metric, dir, carga)
                        if orig_key in result.columns:
                            final_df[out_col] = result[orig_key]
                        else:
                            # counts -> 0 ; otros -> NaN
                            if metric == "total_hormigas":
                                final_df[out_col] = 0
                            else:
                                final_df[out_col] = pd.NA

            # ---------- tipo/rounding ----------
            # convertir totals a int (si hay NaN convertir a 0 primero)
            count_cols = [c for c in final_df.columns if c.startswith("Total hormigas")]
            for c in count_cols:
                final_df[c] = final_df[c].fillna(0).astype(int)

            # métricas: round a 2 decimales
            metric_cols = [c for c in final_df.columns if c not in ["Hora Inicio","Hora Fin"] and not c.startswith("Total hormigas")]
            # convertir a float antes de round (si vienen como pandas.NA)
            for c in metric_cols:
                final_df[c] = pd.to_numeric(final_df[c], errors="coerce").round(2)

            # ---------- guardar ----------
            final_df.to_excel(output_file, index=False)
            logging.info(f"[INFO] Guardado resumen en: {output_file}")

        except Exception as e:
            logging.exception(f"[ERROR] Falló el procesamiento de {file}: {e}")
            continue




def process_sensor(folder, **kwargs):

    logging.basicConfig(level=logging.INFO)
    logging.info(f"[INFO] process_sensor_csv: carpeta sensores: {folder}")

    # comprobar variables esperadas en scope
    try:
        FINAL_OUTPUT_DIR  # noqa
        OUTPUT_ANT_DIR    # noqa
    except NameError:
        logging.error("[ERROR] FINAL_OUTPUT_DIR u OUTPUT_ANT_DIR no están definidas en el scope.")
        raise

    sensor_files = glob.glob(os.path.join(folder, "*.xlsx"))
    if not sensor_files:
        logging.warning(f"[WARNING] No se encontraron excels en {folder}")
        return
    sensor_file = sensor_files[0]
    logging.info(f"[INFO] Leyendo sensor: {sensor_file}")

    # ---------- leer intentando detectar multi-header ----------
    # Primero intentamos lectura simple
    sensor_df = pd.read_excel(sensor_file, sheet_name=0, header=0)
    # Si aparecen columnas Unnamed (posible header multirow), releer con header=[0,1]
    cols0 = list(sensor_df.columns)
    if any("Unnamed" in str(c) or str(c).strip() == "" for c in cols0):
        try:
            sensor_df = pd.read_excel(sensor_file, sheet_name=0, header=[0,1])
        except Exception:
            # si falla, quedamos con la primera lectura
            logging.debug("[DEBUG] Releer con header=[0,1] falló; usando header=0")

    # ---------- flatten nombres de columnas ----------
    def _remove_accents(s: str) -> str:
        acc = {"á":"a","é":"e","í":"i","ó":"o","ú":"u","Á":"A","É":"E","Í":"I","Ó":"O","Ú":"U","ñ":"n","Ñ":"N","ü":"u","°":""}
        for k,v in acc.items(): s = s.replace(k,v)
        return s

    def _flatten(cols):
        out = []
        if getattr(cols, "nlevels", 1) > 1:
            for col in cols:
                parts = [str(p).strip() for p in col if pd.notnull(p) and str(p).strip() != ""]
                if not parts:
                    name = "unnamed"
                else:
                    name = "_".join(parts)
                out.append(name)
        else:
            out = [str(c) for c in cols]
        # normalizar a snake_case simple
        cleaned = []
        for s in out:
            s = _remove_accents(s)
            s = s.replace("%", "_pct").replace("/", "_").replace("\\", "_")
            s = s.replace(" ", "_").replace("\n", "_").replace("-", "_").replace(".", "_").replace(",", "_")
            s = "".join(ch for ch in s if ch.isalnum() or ch == "_")
            while "__" in s: s = s.replace("__","_")
            cleaned.append(s.strip("_").lower() or "unnamed")
        return cleaned

    sensor_df.columns = _flatten(sensor_df.columns)

    # ---------- detectar columna fecha ----------
    fecha_candidates = [c for c in sensor_df.columns if any(k in c for k in ("fecha","hora","date","time"))]
    fecha_col = fecha_candidates[0] if fecha_candidates else sensor_df.columns[0]
    logging.info(f"[DEBUG] Columna fecha detectada: {fecha_col}")

    sensor_df[fecha_col] = pd.to_datetime(sensor_df[fecha_col], errors="coerce")
    sensor_df = sensor_df.dropna(subset=[fecha_col]).sort_values(fecha_col).reset_index(drop=True)
    sensor_df.rename(columns={fecha_col: "Fecha_Hora_Sensor"}, inplace=True)

    # ---------- mapeo simple a nombres fijos ----------
    # patrones por cada nombre final (prioridad: primero que coincida)
    patterns = {
        "air_temperature_mean":    ["air_temperature_promedio","hc_air_temperature_promedio","air_temperature_mean","air_temperature","air_temp","air_temperature_prom"],
        "air_temperature_max":     ["air_temperature_max","hc_air_temperature_max","air_temperature_maximo","air_temperature_maxima","air_temp_max"],
        "air_temperature_min":     ["air_temperature_min","hc_air_temperature_min","air_temperature_minimo","air_temp_min"],
        "dew_point_mean":          ["dew_point_promedio","dew_point","dew_point_mean","dew_point_prom"],
        "dew_point_min":           ["dew_point_min","dew_point_minimo"],
        "solar_radiation_mean":    ["solar_radiation_dgt","solar_radiation","solar_radiation_mean","radiation","solar_radiation_promedio"],
        "relative_humidity_mean":  ["hc_relative_humidity_promedio","relative_humidity_promedio","relative_humidity","relative_hum","hc_relative_humidity","relative_humidity_mean"],
        "relative_humidity_max":   ["relative_humidity_max","hc_relative_humidity_max","relative_humidity_maximo"],
        "relative_humidity_min":   ["relative_humidity_min","hc_relative_humidity_min","relative_humidity_minimo"],
        "precipitation_mm":        ["precipitation_sum","precipitation_sum_mm","precipitation","precipitacion","precipitation_mm","precip"],
        "battery_voltage_mV":      ["battery_voltage_mv","battery_voltage","battery","voltage","battery_voltage_m"]
    }

    df_cols = list(sensor_df.columns)
    mapped = {}
    for final, pats in patterns.items():
        found = None
        for pat in pats:
            for col in df_cols:
                if pat in col:
                    found = col
                    break
            if found:
                break
        # si no encontrado por patrones, intentar matching por palabras clave sueltas
        if not found:
            key = final.split("_")[0]
            for col in df_cols:
                if key in col:
                    found = col
                    break
        mapped[final] = found

    logging.info(f"[DEBUG] sensor column mapping: {mapped}")

    # crear columnas finales en sensor_df (si falta -> NA)
    for final in patterns.keys():
        src = mapped.get(final)
        sensor_df[final] = sensor_df[src] if (src in sensor_df.columns) else pd.NA

    # conservar solo Fecha_Hora_Sensor + columnas en el orden pedido
    ordered = ["Fecha_Hora_Sensor",
               "air_temperature_mean","air_temperature_max","air_temperature_min",
               "dew_point_mean","dew_point_min",
               "solar_radiation_mean",
               "relative_humidity_mean","relative_humidity_max","relative_humidity_min",
               "precipitation_mm",
               "battery_voltage_mV"]
    # asegurarse de que existan todas (si no, ya las creamos)
    sensor_df = sensor_df[[c for c in ordered if c in sensor_df.columns]]

    # convertir a numérico donde corresponda
    for c in ordered[1:]:
        if c in sensor_df.columns:
            sensor_df[c] = pd.to_numeric(sensor_df[c], errors="coerce")

    # ---------- merge con archivos ant temporales ----------
    ant_temp_files = glob.glob(os.path.join(OUTPUT_ANT_DIR, "*_temporal.xlsx"))
    if not ant_temp_files:
        logging.warning(f"[WARNING] No se encontraron archivos '*_temporal.xlsx' en {OUTPUT_ANT_DIR}")
        return

    for ant_file in ant_temp_files:
        try:
            logging.info(f"[INFO] Procesando ant temporal: {ant_file}")
            ant_df = pd.read_excel(ant_file)
            ant_df.columns = ant_df.columns.str.strip()
            if "Hora Inicio" not in ant_df.columns:
                logging.error(f"[ERROR] 'Hora Inicio' no encontrada en {ant_file}")
                continue
            ant_df["Hora Inicio"] = pd.to_datetime(ant_df["Hora Inicio"], errors="coerce")
            ant_df = ant_df.sort_values("Hora Inicio").reset_index(drop=True)

            merged = pd.merge_asof(
                ant_df,
                sensor_df,
                left_on="Hora Inicio",
                right_on="Fecha_Hora_Sensor",
                direction="backward",
                tolerance=pd.Timedelta(days=1)
            )

            if "Fecha_Hora_Sensor" in merged.columns:
                merged.drop(columns=["Fecha_Hora_Sensor"], inplace=True)

            base_name = os.path.basename(ant_file).replace("_temporal.xlsx", "_final.xlsx")
            out_file = os.path.join(FINAL_OUTPUT_DIR, base_name)
            merged.to_excel(out_file, index=False)
            logging.info(f"[INFO] Guardado final con sensor: {out_file} (filas: {len(merged)})")

        except Exception as e:
            logging.exception(f"[ERROR] fallo combinando {ant_file} con sensores: {e}")
            continue


# --------------------
# DAG
# --------------------
with DAG(
    dag_id='ant_dag',
    description='DAG para descargar y procesar excels de carpetas ant y sensor en Google Drive',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['gdrive', 'excel', 'ant', 'sensor']
) as dag:

    t1_ant_download = PythonOperator(
        task_id='download_ant_excels',
        python_callable=download_excels,
        op_kwargs={'url': ANT_FOLDER_URL, 'output_dir': OUTPUT_ANT_DIR}
    )

    t2_sensor_download = PythonOperator(
        task_id='download_sensor_excels',
        python_callable=download_excels,
        op_kwargs={'url': SENSOR_FOLDER_URL, 'output_dir': OUTPUT_SENSOR_DIR}
    )

    t3_ant_check = PythonOperator(
        task_id='check_ant_excels',
        python_callable=check_excels,
        op_kwargs={'folder': OUTPUT_ANT_DIR}
    )

    t4_sensor_check = PythonOperator(
        task_id='check_sensor_excels',
        python_callable=check_excels,
        op_kwargs={'folder': OUTPUT_SENSOR_DIR}
    )

    t5_ant_process = PythonOperator(
        task_id='process_ant_excels',
        python_callable=process_ant,
        op_kwargs={'folder': OUTPUT_ANT_DIR}
    )

    t6_sensor_process = PythonOperator(
        task_id='process_sensor_excels',
        python_callable=process_sensor,
        op_kwargs={'folder': OUTPUT_SENSOR_DIR}
    )

    # Dependencias
    t1_ant_download >> t3_ant_check >> t5_ant_process
    t2_sensor_download >> t4_sensor_check
    [t5_ant_process, t4_sensor_check] >> t6_sensor_process
