import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import year, month, when, col, avg, max, min, round as spark_round

# inicializacao
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# caminhos
s3_input_path = "s3://teste-winover-nicolas.gracia/silver/"
s3_output_path = "s3://teste-winover-nicolas.gracia/gold/"

# leitura da silver
silver_df = spark.read.parquet(s3_input_path)

# validacao de dados
if silver_df.count() > 0:

    #! transformacoes
    
    # converte para dolares e arredonda
    df_dolares = silver_df.withColumn("valor_usd", spark_round(col("valor") / 100, 2))

    # engenharia de features
    df_features = df_dolares.withColumn("ano", year(col("data_cotacao")))
    df_features = df_features.withColumn("mes", month(col("data_cotacao")))

    # logica para estacao do ano
    df_estacoes = df_features.withColumn("estacao_do_ano",
        when((col("mes") >= 1) & (col("mes") <= 3), "Verão")
        .when((col("mes") >= 4) & (col("mes") <= 6), "Outono")
        .when((col("mes") >= 7) & (col("mes") <= 9), "Inverno")
        .when((col("mes") >= 10) & (col("mes") <= 12), "Primavera")
        .otherwise("Indefinido")
    )
    
    # coluna para ordenacao
    df_estacoes = df_estacoes.withColumn("ordem_estacao",
        when(col("estacao_do_ano") == "Verão", 1)
        .when(col("estacao_do_ano") == "Outono", 2)
        .when(col("estacao_do_ano") == "Inverno", 3)
        .when(col("estacao_do_ano") == "Primavera", 4)
    )

    # agregacao por ano e estacao
    df_agregado = df_estacoes.groupBy("ano", "estacao_do_ano", "ordem_estacao").agg(
        spark_round(avg("valor_usd"), 2).alias("cotacao_media_usd_por_libra"),
        spark_round(max("valor_usd"), 2).alias("cotacao_maxima_usd_por_libra"),
        spark_round(min("valor_usd"), 2).alias("cotacao_minima_usd_por_libra")
    )
    
    # calculo volatilidade
    df_volatilidade = df_agregado.withColumn("volatilidade_usd_por_libra",
        spark_round(col("cotacao_maxima_usd_por_libra") - col("cotacao_minima_usd_por_libra"), 2)
    )
    
    # ordenacao
    df_ordenado = df_volatilidade.orderBy("ano", "ordem_estacao")
    
    # selecao final de colunas
    df_final = df_ordenado.select(
        "ano",
        "estacao_do_ano",
        "cotacao_media_usd_por_libra",
        "cotacao_maxima_usd_por_libra",
        "cotacao_minima_usd_por_libra",
        "volatilidade_usd_por_libra"
    )

    # escrita na gold
    if df_final.count() > 0:
        print(f"escrevendo {df_final.count()} registros agregados em: {s3_output_path}")
        df_final.write.mode("overwrite").parquet(s3_output_path)
        print("dados salvos com sucesso na camada gold.")
    else:
        print("nenhum dado restou apos as agregacoes.")

else:
    print("dataframe da camada silver vazio.")

# finaliza o job
job.commit()
