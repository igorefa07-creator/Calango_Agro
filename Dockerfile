FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /opt/calango

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY calango/ ./calango/
COPY flows/ ./flows/
COPY scripts/ ./scripts/
COPY sql/ ./sql/
COPY deploy.py carteira.csv ./

ENV PYTHONPATH=/opt/calango \
    PYTHONUNBUFFERED=1

# o build falha cedo se faltar dependência ou se o carteira.csv for inválido
RUN python -c "import prefect, psycopg, requests" && python -m calango.carteira carteira.csv
