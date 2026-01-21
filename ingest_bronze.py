import requests
import boto3
import json
from datetime import datetime
import os
from dotenv import load_dotenv

load_dotenv()

# configs do projeto
bucket_name = "teste-winover-nicolas.gracia" 
api_key = os.environ.get('ALPHA_VANTAGE_API_KEY') # chave da alpha vantage
if not api_key:
    raise ValueError("A variavel de ambiente ALPHA_VANTAGE_API_KEY nao foi definida.")

api_function = "COFFEE" # funcao da api para dados de cafe
api_url = f"https://www.alphavantage.co/query?function={api_function}&interval=monthly&apikey={api_key}"

def fetch_data_from_alphavantage(  ):
    # busca os dados da api da alpha vantage
    try:
        print(f"buscando dados da alpha vantage para: {api_function}...")
        response = requests.get(api_url)
        response.raise_for_status() # para o script se a request falhar
        
        data = response.json()
        
        # a api pode retornar um erro mesmo com status 200, entao verificamos
        if "Error Message" in data:
            print(f"erro retornado pela api: {data['Error Message']}")
            return None
        
        print("dados da api obtidos com sucesso.")
        return data
        
    except requests.exceptions.RequestException as e:
        print(f"erro ao buscar dados da api: {e}")
        return None

def save_to_s3(data):
    # salva o json bruto na camada bronze do s3
    if not data:
        print("nenhum dado para salvar.")
        return

    # converte o dict para uma string json
    json_data = json.dumps(data, indent=4)

    # cria um nome de arquivo unico
    now = datetime.now()
    file_name = f"{api_function.lower()}_prices_{now.strftime('%Y-%m-%d_%H-%M-%S')}.json"
    
    # caminho completo do arquivo no bucket
    s3_path = f"bronze/{file_name}"

    try:
        s3_client = boto3.client('s3')
        s3_client.put_object(
            Bucket=bucket_name,
            Key=s3_path,
            Body=json_data
        )
        print(f"arquivo salvo com sucesso em: 's3://{bucket_name}/{s3_path}'")
    except Exception as e:
        print(f"erro ao salvar arquivo no s3: {e}")

def main():
    # funcao principal que executa o processo
    print("iniciando o processo de ingestao para a camada bronze (alpha vantage)...")
    api_data = fetch_data_from_alphavantage()
    save_to_s3(api_data)
    print("processo de ingestao da camada bronze finalizado.")

if __name__ == "__main__":
    main()