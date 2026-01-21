import pandas as pd
import boto3
from sqlalchemy import create_engine
import io
import os
from dotenv import load_dotenv

load_dotenv()

DB_USER = os.environ.get("DB_USER")
DB_PASSWORD = os.environ.get("DB_PASSWORD")
DB_ENDPOINT = os.environ.get("DB_ENDPOINT")
DB_NAME = os.environ.get("DB_NAME")
BUCKET_NAME = "teste-winover-nicolas.gracia"
S3_GOLD_PATH = "gold/"

if not all([DB_USER, DB_PASSWORD, DB_ENDPOINT, DB_NAME]):
    raise ValueError("Uma ou mais variaveis de ambiente do banco de dados nao foram definidas.")

def read_parquet_from_s3(bucket, path):
    """le todos os arquivos parquet de um caminho no s3 e retorna um dataframe pandas."""
    print(f"lendo dados da camada gold em s3://{bucket}/{path}...")
    s3_client = boto3.client('s3')
    
    # lista os objetos
    objects = s3_client.list_objects_v2(Bucket=bucket, Prefix=path)
    
    # filtra arquivos parquet
    parquet_files = [obj['Key'] for obj in objects.get('Contents', []) if obj['Key'].endswith('.parquet')]
    
    if not parquet_files:
        print("nenhum arquivo parquet encontrado na camada gold.")
        return None

    # le cada arquivo parquet e concatena em um unico dataframe
    df_list = []
    for file_key in parquet_files:
        response = s3_client.get_object(Bucket=bucket, Key=file_key)
        parquet_object = io.BytesIO(response['Body'].read())
        df_list.append(pd.read_parquet(parquet_object))
        
    full_df = pd.concat(df_list, ignore_index=True)
    print(f"{len(full_df)} registros lidos com sucesso do s3.")
    return full_df

def load_df_to_postgres(df, table_name):
    """carrega um dataframe pandas para uma tabela no postgresql."""
    try:
        db_port = 5432
        connection_string = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_ENDPOINT}:{db_port}/{DB_NAME}"
        
        print(f"conectando ao banco de dados em {DB_ENDPOINT}...")
        engine = create_engine(connection_string)
        
        print(f"carregando dados para a tabela '{table_name}'...")
        df.to_sql(table_name, engine, if_exists='replace', index=False)
        
        print("carga de dados para o banco de dados concluida com sucesso.")
        
    except Exception as e:
        print(f"erro ao carregar dados para o banco de dados: {e}")

def main():
    """funcao principal do script."""
    print("iniciando processo de carga da camada gold para o banco de dados...")
    
    gold_df = read_parquet_from_s3(BUCKET_NAME, S3_GOLD_PATH)
    
    if gold_df is not None and not gold_df.empty:
        load_df_to_postgres(gold_df, "metricas_estacionais_cafe")
    else:
        print("nenhum dado para carregar.")
        
    print("processo finalizado.")

if __name__ == "__main__":
    main()