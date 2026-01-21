# usa uma imagem oficial do python como base
FROM python:3.11-slim

# define o diretorio de trabalho dentro do container
WORKDIR /app

# --- MUDANCA AQUI: Instalar dependencias do sistema e o AWS CLI ---
RUN apt-get update && apt-get install -y \
    unzip \
    curl \
    && rm -rf /var/lib/apt/lists/*

RUN curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o "awscliv2.zip"
RUN unzip awscliv2.zip
RUN ./aws/install
# ----------------------------------------------------------------

# copia o arquivo de requerimentos para o container
COPY requirements.txt .

# instala as bibliotecas listadas no requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# copia todo o resto do codigo do projeto para o diretorio de trabalho
COPY . .

# define um comando padrao para quando o container rodar
CMD ["bash"]
