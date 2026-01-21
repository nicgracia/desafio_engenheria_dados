# Pipeline de Dados - Cotações de Café

## Resumo do Projeto

Este projeto implementa um pipeline de dados moderno e cloud-ready na AWS, conforme especificado no desafio técnico. Ele ingere, processa e armazena dados de cotações de café, disponibilizando métricas de negócio em um banco de dados relacional.

---

## Respostas aos Critérios do Desafio

### 1. Arquitetura e Camadas

*   **Arquitetura:** O pipeline segue o modelo de Data Lake com camadas Bronze, Silver e Gold.
*   **Bronze (Ingestão):** Dados brutos da API Alpha Vantage são capturados por uma AWS Lambda e salvos em JSON no S3.
*   **Silver (Limpeza):** Um job AWS Glue (PySpark) limpa e padroniza os dados, salvando o resultado em Parquet no S3.
*   **Gold (Métricas):** Um segundo job AWS Glue (PySpark) agrega os dados limpos, gerando métricas sazonais (média, max, min, volatilidade) e salva em Parquet no S3.
*   **Persistência Final:** A tabela Gold é carregada em um banco de dados PostgreSQL no AWS RDS.

### 2. Stack de Tecnologias Utilizadas

*   **Linguagem:** Python 3.11
*   **Cloud:** AWS (S3, Lambda, EventBridge, Glue, RDS).
*   **Processamento:** PySpark (no Glue), Pandas.
*   **Armazenamento:** S3 (JSON, Parquet).
*   **Banco de Dados:** PostgreSQL (no RDS).
*   **Empacotamento:** Docker (`Dockerfile`).
*   **Orquestração:** AWS Lambda + EventBridge para a ingestão agendada.

### 3. Justificativas das Escolhas Técnicas

*   **Cloud (AWS) vs. On-Premise:** A escolha pela AWS alinha-se à vaga e demonstra proficiência em serviços gerenciados (Glue, RDS, Lambda), que são escaláveis e reduzem a sobrecarga operacional.
*   **Glue (PySpark) para Transformações:** Utilizado para processamento distribuído, mostrando capacidade de lidar com grandes volumes de dados, uma prática padrão da indústria.
*   **Lambda + EventBridge para Ingestão:** Arquitetura serverless, eficiente e de baixo custo para tarefas agendadas.
*   **PostgreSQL no RDS:** Usa a tecnologia de banco de dados preferencial do desafio em um ambiente gerenciado, simplificando a manutenção.
*   **Docker:** Garante a portabilidade e reprodutibilidade do ambiente local, cumprindo um requisito obrigatório e demonstrando boas práticas de DevOps.

### 4. Execução Local (via Docker)

Os scripts de ingestão e carga no banco de dados são executáveis via Docker. As transformações (Silver/Gold) são projetadas para execução no AWS Glue.

1.  **Build da Imagem:**
    `docker build -t desafio-winover .`

2.  **Execução no Container:**
    `docker run -it --rm desafio-winover`
    `aws configure`
    `python ingest_bronze.py`
    `python load_gold_to_db.py`