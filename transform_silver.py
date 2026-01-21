import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import to_date, col, explode

# inicializacao
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# caminhos
s3_input_path = "s3://teste-winover-nicolas.gracia/bronze/"
s3_output_path = "s3://teste-winover-nicolas.gracia/silver/"

# carrega os dados da camada bronze
dynamic_frame_input = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [s3_input_path], "recurse": True},
    format="json"
)

# converte para dataframe do spark
dataframe = dynamic_frame_input.toDF()

# verifica se o dataframe nao esta vazio antes de prosseguir
if dataframe.count() > 0 and 'data' in dataframe.columns:
        
    exploded_df = dataframe.select(explode(col("data")).alias("d"))
    
    transformed_df = exploded_df.select(
        col("d.date").alias("data_cotacao"),
        col("d.value").alias("valor")
    )

    transformed_df = transformed_df.withColumn("valor", col("valor").cast("float"))
    transformed_df = transformed_df.withColumn("data_cotacao", to_date(col("data_cotacao"), "yyyy-MM-dd"))

    transformed_df = transformed_df.dropna(subset=["data_cotacao", "valor"])

    # se existir, escreve diretamente usando o dataframe do spark
    if transformed_df.count() > 0:
        print(f"escrevendo {transformed_df.count()} registros transformados em: {s3_output_path}")
        
        # escreve o dataframe em formato parquet no s3
        transformed_df.write.mode("overwrite").parquet(s3_output_path)
        
        print("dados salvos com sucesso na camada silver.")
    else:
        print("nenhum dado restou apos as transformacoes. nenhum arquivo foi escrito.")

else:
    print("dataframe de entrada vazio ou coluna 'data' nao encontrada.")

# finaliza o job
job.commit()