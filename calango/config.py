"""Nomes, caminhos e regras de negócio em um único lugar."""
import os
from decimal import Decimal
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
CARTEIRA_PATH = Path(os.getenv("CARTEIRA_PATH", RAIZ / "carteira.csv"))

FUSO = "America/Sao_Paulo"
CRON_COLETA = "0 6 * * *"

# Objetos no servidor Prefect
WORK_POOL = "calango-agro-pool"
SECRET_OPENWEATHER = "openweathermap-api-key"
AUTOMATION = "coleta-concluida-dispara-indenizacao"

# Limites de taxa (global concurrency limits): nome -> (rajada, vagas liberadas por segundo)
TAXA_OPEN_METEO = "open-meteo"
TAXA_OPENWEATHER = "openweathermap"
LIMITES_TAXA = {
    TAXA_OPEN_METEO: (10, 2.5),   # ~160 req/min (cada consulta de 37 dias pesa mais de 1 chamada)
    TAXA_OPENWEATHER: (5, 0.9),   # ~59 req/min (plano gratuito: 60/min)
}

# Regras de negócio
DIAS_CHUVA_ACUMULADA = 30
DIAS_PREVISAO = 7
LIMIAR_TEMPERATURA_C = Decimal("3")   # suspeito se a diferença for MAIOR que isto
LIMIAR_FALHAS = Decimal("0.20")       # coleta falha se a fração de falhas for MAIOR que isto
MARGEM_ALERTA = Decimal("1.2")        # limite <= acumulado <= 1,2 x limite
PREVISAO_ALERTA_MM = Decimal("5")     # e previsão de 7 dias MENOR que isto


def regras_vigentes() -> dict:
    """Parâmetros gravados junto de cada coleta, para auditoria."""
    return {
        "dias_chuva_acumulada": DIAS_CHUVA_ACUMULADA,
        "dias_previsao": DIAS_PREVISAO,
        "limiar_temperatura_c": str(LIMIAR_TEMPERATURA_C),
        "limiar_falhas": str(LIMIAR_FALHAS),
        "margem_alerta": str(MARGEM_ALERTA),
        "previsao_alerta_mm": str(PREVISAO_ALERTA_MM),
    }
