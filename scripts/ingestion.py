import os
import re
import pandas as pd
from sqlalchemy import create_engine

def run_ingestion():
    # 1. Definición de rutas del contenedor
    csv_path = '/opt/airflow/data/ecommerce_data.csv'
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"El dataset no se encuentra en: {csv_path}")
        
    print("Iniciando la lectura del dataset transaccional...")
    # Codificación estándar para leer este dataset de Kaggle sin fallas de caracteres
    df = pd.read_csv(csv_path, encoding='ISO-8859-1')

    # 2. Reglas de Limpieza Tipográfica con Expresiones Regulares (Regex)
    print("Aplicando reglas de limpieza tipográfica en memoria...")

    # REGLA 1: Remover caracteres especiales corruptos en la descripción de productos
    def clean_special_chars(text):
        if pd.isna(text):
            return "SIN_DESCRIPCION"
        # Elimina caracteres extraños dejando solo letras, números, espacios y guiones
        cleaned = re.sub(r'[^a-zA-Z0-9\s\-]', '', str(text))
        return cleaned

    if 'Description' in df.columns:
        df['Description'] = df['Description'].apply(clean_special_chars)

    # REGLA 2: Estandarización de espaciados en blanco (Trimming interno y externo)
    def normalize_spacing(text):
        if pd.isna(text):
            return text
        # Sustituye múltiples espacios por uno solo y remueve espacios en los extremos
        return re.sub(r'\s+', ' ', str(text)).strip()

    if 'Description' in df.columns:
        df['Description'] = df['Description'].apply(normalize_spacing)
        
    if 'CustomerID' in df.columns:
        df['CustomerID'] = df['CustomerID'].astype(str).str.strip()

    # REGLA 3: Validación estructural de números de Factura (InvoiceNo)
    # Permite únicamente facturas con un patrón de 6 dígitos (opcionalmente precedidos de 'C')
    def validate_invoice_format(invoice):
        inv_str = str(invoice).strip()
        if re.match(r'^C?\d{6}$', inv_str):
            return inv_str
        return "INVALID_INVOICE"

    if 'InvoiceNo' in df.columns:
        df['InvoiceNo'] = df['InvoiceNo'].apply(validate_invoice_format)

    # 3. Configuración del motor de conexión a PostgreSQL
    DB_USER = "uteq_user"
    DB_PASSWORD = "uteq_password"
    DB_DB = "dw_analytics"
    DB_PORT = "5432"
    
    # Usando Alternativa B (Postgres de Docker)
    DB_HOST = "postgres_staging"

    conn_str = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_DB}"
    engine = create_engine(conn_str)

    # 4. Ingesta masiva optimizada por Chunks (Bloques)
    print("Cargando información al esquema de transición (Staging)...")
    df.to_sql(
        name='stg_ecommerce_sales',
        con=engine,
        if_exists='replace', # Sobrescribe la tabla de staging en cada corrida
        index=False,         # Omite el índice de Pandas en la base de datos
        chunksize=10000,     # Segmenta la carga en bloques de 10,000 registros
        method='multi'       # Optimiza la velocidad de inserción grupal
    )
    print("El proceso de ingesta ha finalizado con éxito!")

if __name__ == "__main__":
    run_ingestion()