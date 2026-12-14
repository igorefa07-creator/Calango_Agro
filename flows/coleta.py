"""Pipeline de coleta: clima de cada município em paralelo, conferência entre as fontes e gravação."""
import uuid
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, task, unmapped
from prefect.artifacts import create_table_artifact
from prefect.blocks.system import Secret
from prefect.cache_policies import NO_CACHE
from prefect.concurrency.sync import rate_limit
from prefect.runtime import flow_run
from prefect.task_runners import ThreadPoolTaskRunner
from prefect.tasks import exponential_backoff

from calango import banco, carteira, clima, config, regras


class ColetaReprovada(RuntimeError):
    """Mais de 20% dos municípios falharam: a run termina Failed e a indenização não dispara."""


@lru_cache(maxsize=1)
def chave_openweather() -> str:
    # Lida do Secret Block uma vez por execução; nunca é parâmetro de task nem vai para o log.
    return Secret.load(config.SECRET_OPENWEATHER).get()


def repetir_se_transitorio(task, task_run, state) -> bool:
    """Timeout, 429 e 5xx são repetidos; 401 (chave errada) ou dado incompleto, não."""
    try:
        state.result()
    except clima.ErroAPI as erro:
        return erro.transitorio
    except Exception:
        return True
    return False


CAPTURA = dict(
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=2),
    retry_jitter_factor=0.5,
    retry_condition_fn=repetir_se_transitorio,
    cache_policy=NO_CACHE,  # o clima de agora nunca vem de cache
    tags=["captura"],
)


@task(name="capturar-open-meteo", task_run_name="open-meteo | {municipio}", **CAPTURA)
def capturar_open_meteo(municipio: str, latitude: float, longitude: float, data_ref: date) -> dict:
    rate_limit(config.TAXA_OPEN_METEO)
    resposta = clima.consultar_open_meteo(latitude, longitude)
    acumulado, prevista, temperatura = clima.resumir_open_meteo(resposta, data_ref)
    return {"chuva_30d": acumulado, "prevista_7d": prevista,
            "temperatura": temperatura, "resposta": resposta}


@task(name="capturar-openweather", task_run_name="openweather | {municipio}", **CAPTURA)
def capturar_openweather(municipio: str, latitude: float, longitude: float,
                         simular_falha: bool = False) -> dict:
    if simular_falha:
        raise clima.ErroAPI("OpenWeatherMap: falha SIMULADA para demonstração")
    rate_limit(config.TAXA_OPENWEATHER)
    resposta = clima.consultar_openweather(latitude, longitude, chave_openweather())
    return {"temperatura": clima.resumir_openweather(resposta), "resposta": resposta}


def descrever_erro(fonte: str, erro: BaseException) -> str:
    # ErroAPI já vem sem URL; de qualquer outra exceção guardamos só o tipo.
    if isinstance(erro, clima.ErroAPI):
        return str(erro)
    return f"{fonte}: erro inesperado ({type(erro).__name__})"


def consolidar(municipio: carteira.Municipio, open_meteo, openweather, ajustes: dict) -> dict:
    """Junta as duas fontes e classifica o município: OK, SUSPEITO ou FALHA."""
    linha = {
        "municipio": municipio.nome, "latitude": municipio.latitude,
        "longitude": municipio.longitude, "status": "OK", "simulado": bool(ajustes),
        "chuva_30d_mm": None, "chuva_prevista_7d_mm": None, "temp_open_meteo_c": None,
        "temp_openweather_c": None, "diferenca_temp_c": None, "erro": None,
        "resposta_open_meteo": None, "resposta_openweather": None,
    }
    erros = []
    if isinstance(open_meteo, BaseException):
        erros.append(descrever_erro("Open-Meteo", open_meteo))
    else:
        linha.update(chuva_30d_mm=open_meteo["chuva_30d"],
                     chuva_prevista_7d_mm=open_meteo["prevista_7d"],
                     temp_open_meteo_c=open_meteo["temperatura"],
                     resposta_open_meteo=open_meteo["resposta"])
    if isinstance(openweather, BaseException):
        erros.append(descrever_erro("OpenWeatherMap", openweather))
    else:
        linha.update(temp_openweather_c=openweather["temperatura"],
                     resposta_openweather=openweather["resposta"])

    # Demonstração: sobrescreve valores medidos (a linha fica marcada como simulada).
    for coluna, valor in ajustes.items():
        if coluna != "falha":
            linha[coluna] = Decimal(str(valor))

    temp_a, temp_b = linha["temp_open_meteo_c"], linha["temp_openweather_c"]
    if temp_a is not None and temp_b is not None:
        linha["diferenca_temp_c"] = abs(temp_a - temp_b)
    if erros:
        linha.update(status="FALHA", erro="; ".join(erros))
    elif regras.temperatura_suspeita(temp_a, temp_b):
        linha["status"] = "SUSPEITO"
    return linha


@task(name="gravar-auditoria", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def gravar_auditoria(cabecalho: dict, linhas: list[dict]) -> None:
    banco.gravar_coleta(cabecalho, linhas)


def publicar_tabela(data_ref: date, linhas: list[dict]) -> None:
    colunas = ["municipio", "status", "chuva_30d_mm", "chuva_prevista_7d_mm",
               "temp_open_meteo_c", "temp_openweather_c", "erro"]
    create_table_artifact(
        key="coleta-municipios",
        description=f"Coleta de {data_ref}",
        table=[{c: "-" if linha[c] is None else str(linha[c]) for c in colunas} for linha in linhas],
    )


@flow(name="coleta-climatica", task_runner=ThreadPoolTaskRunner(max_workers=20), log_prints=True)
def coleta_climatica(simulacao: dict | None = None) -> str:
    """Coleta o clima da carteira.

    `simulacao` serve só para demonstração (deixe vazio na operação), por exemplo:
    {"Janaúba": {"chuva_30d_mm": 40, "chuva_prevista_7d_mm": 0}, "Salinas": {"falha": true}}
    """
    logger = get_run_logger()
    data_ref = datetime.now(ZoneInfo(config.FUSO)).date()
    municipios = carteira.municipios_unicos(carteira.carregar(config.CARTEIRA_PATH))
    ajustes = carteira.normalizar_simulacao(simulacao, municipios)
    if ajustes:
        logger.warning("SIMULAÇÃO ativa em %s: resultado apenas para demonstração.", ", ".join(ajustes))
    chave_openweather()  # falha logo, com mensagem clara, se o Secret Block não existir
    logger.info("Coleta de %s: %d municípios", data_ref, len(municipios))

    nomes = [m.nome for m in municipios]
    latitudes = [m.latitude for m in municipios]
    longitudes = [m.longitude for m in municipios]
    open_meteo = capturar_open_meteo.map(nomes, latitudes, longitudes, unmapped(data_ref))
    openweather = capturar_openweather.map(
        nomes, latitudes, longitudes, [bool(ajustes.get(n, {}).get("falha")) for n in nomes])

    # raise_on_failure=False: a falha de um município não interrompe os demais
    linhas = [
        consolidar(m, om.result(raise_on_failure=False), ow.result(raise_on_failure=False),
                   ajustes.get(m.nome, {}))
        for m, om, ow in zip(municipios, open_meteo, openweather)
    ]

    falhas = [x for x in linhas if x["status"] == "FALHA"]
    suspeitos = [x for x in linhas if x["status"] == "SUSPEITO"]
    status = "FALHA" if regras.coleta_reprovada(len(falhas), len(linhas)) else "SUCESSO"
    coleta_id = uuid.uuid4()
    gravar_auditoria(
        {"coleta_id": coleta_id, "flow_run_id": str(flow_run.id), "data_ref": data_ref,
         "status": status, "total_municipios": len(linhas), "total_falhas": len(falhas),
         "total_suspeitos": len(suspeitos), "simulado": bool(ajustes),
         "regras": config.regras_vigentes()},
        linhas,
    )

    for x in suspeitos:
        logger.warning("SUSPEITO %s: Open-Meteo %s °C x OpenWeatherMap %s °C (diferença %s °C)",
                       x["municipio"], x["temp_open_meteo_c"], x["temp_openweather_c"],
                       x["diferenca_temp_c"])
    for x in falhas:
        logger.warning("FALHA %s: %s", x["municipio"], x["erro"])
    logger.info("Resumo %s | OK: %d | suspeitos: %d | falhas: %d | coleta %s | status %s",
                data_ref, len(linhas) - len(falhas) - len(suspeitos), len(suspeitos),
                len(falhas), coleta_id, status)
    publicar_tabela(data_ref, linhas)

    if status == "FALHA":
        raise ColetaReprovada(f"{len(falhas)} de {len(linhas)} municípios falharam (mais de 20%). "
                              "A indenização não será disparada.")
    return str(coleta_id)
