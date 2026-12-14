"""Clientes das duas fontes climáticas.

Cuidado com a chave: a mensagem de erro do requests traz a URL completa (com appid).
Por isso o erro original nunca é propagado; levantamos ErroAPI, sem URL, fora do except.
"""
import os
from datetime import date, timedelta
from decimal import Decimal

import requests

from calango.config import DIAS_CHUVA_ACUMULADA, DIAS_PREVISAO, FUSO

URL_OPEN_METEO = os.getenv("OPEN_METEO_URL", "https://api.open-meteo.com/v1/forecast")
URL_OPENWEATHER = os.getenv("OPENWEATHER_URL", "https://api.openweathermap.org/data/2.5/weather")
TIMEOUT = (5, 20)  # conexão, leitura


class ErroAPI(Exception):
    """Erro já higienizado. 'transitorio' indica se vale a pena tentar de novo."""

    def __init__(self, mensagem: str, transitorio: bool = True):
        super().__init__(mensagem)
        self.transitorio = transitorio


def _get_json(fonte: str, url: str, params: dict) -> dict:
    erro, dados = None, None
    try:
        resposta = requests.get(url, params=params, timeout=TIMEOUT)
    except Exception as exc:  # amplo de propósito: nada pode vazar a URL
        erro = ErroAPI(f"{fonte}: falha de comunicação ({type(exc).__name__})")
    else:
        if resposta.status_code != 200:
            repetir = resposta.status_code == 429 or resposta.status_code >= 500
            erro = ErroAPI(f"{fonte}: HTTP {resposta.status_code}", repetir)
        else:
            try:
                dados = resposta.json()
            except ValueError:
                erro = ErroAPI(f"{fonte}: resposta não é um JSON válido")
    if erro:
        raise erro
    return dados


def consultar_open_meteo(latitude: float, longitude: float) -> dict:
    return _get_json("Open-Meteo", URL_OPEN_METEO, {
        "latitude": latitude,
        "longitude": longitude,
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "past_days": DIAS_CHUVA_ACUMULADA,
        "forecast_days": DIAS_PREVISAO,
        "timezone": FUSO,  # sem isto o "dia" seria o de Greenwich
    })


def consultar_openweather(latitude: float, longitude: float, chave: str) -> dict:
    return _get_json("OpenWeatherMap", URL_OPENWEATHER,
                     {"lat": latitude, "lon": longitude, "units": "metric", "appid": chave})


def resumir_open_meteo(dados: dict, hoje: date) -> tuple[Decimal, Decimal, Decimal]:
    """Devolve (chuva acumulada nos 30 dias antes de hoje, chuva prevista em 7 dias, temperatura).

    Dia sem informação NÃO vira zero: chuva "faltando" geraria indenização indevida.
    """
    try:
        diario = dados["daily"]
        chuva = dict(zip(diario["time"], diario["precipitation_sum"]))
        temperatura = dados["current"]["temperature_2m"]
    except (KeyError, TypeError):
        raise ErroAPI("Open-Meteo: resposta sem os campos esperados", False) from None

    passados = [(hoje - timedelta(days=d)).isoformat() for d in range(DIAS_CHUVA_ACUMULADA, 0, -1)]
    futuros = [(hoje + timedelta(days=d)).isoformat() for d in range(DIAS_PREVISAO)]
    faltando = [d for d in passados + futuros if chuva.get(d) is None]
    if faltando or temperatura is None:
        raise ErroAPI(f"Open-Meteo: dados incompletos ({len(faltando)} dia(s) sem chuva)", False)

    acumulado = sum((Decimal(str(chuva[d])) for d in passados), Decimal("0"))
    prevista = sum((Decimal(str(chuva[d])) for d in futuros), Decimal("0"))
    return acumulado, prevista, Decimal(str(temperatura))


def resumir_openweather(dados: dict) -> Decimal:
    try:
        return Decimal(str(float(dados["main"]["temp"])))
    except (KeyError, TypeError, ValueError):
        raise ErroAPI("OpenWeatherMap: resposta sem temperatura", False) from None
