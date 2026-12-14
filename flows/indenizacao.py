"""Pipeline de indenização: sem agendamento, disparado pela Automation após uma coleta Completed."""
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_table_artifact
from prefect.cache_policies import NO_CACHE
from prefect.runtime import flow_run

from calango import banco, carteira, config, regras


def reais(valor: Decimal) -> str:
    return f"R$ {valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _decimal(valor) -> Decimal | None:
    return None if valor is None else Decimal(str(valor))


@task(name="ler-coleta", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def ler_coleta(coleta_flow_run_id: str | None, data_ref: str | None) -> tuple[dict, list[dict]]:
    referencia = date.fromisoformat(data_ref) if data_ref else datetime.now(ZoneInfo(config.FUSO)).date()
    coleta = banco.buscar_coleta(coleta_flow_run_id, referencia)
    if coleta is None:
        raise ValueError("Não há coleta bem-sucedida para a execução ou data informada.")
    return coleta, banco.ler_municipios(coleta["coleta_id"])


@task(name="calcular-decisoes", cache_policy=NO_CACHE)
def calcular_decisoes(apolices: list, coleta: dict, municipios: list[dict], run_id: str) -> list[dict]:
    por_municipio = {carteira.normalizar(m["municipio"]): m for m in municipios}
    decisoes = []
    for a in apolices:
        medido = por_municipio.get(carteira.normalizar(a.municipio))
        chuva = _decimal(medido["chuva_30d_mm"]) if medido else None
        prevista = _decimal(medido["chuva_prevista_7d_mm"]) if medido else None
        resultado = regras.avaliar_apolice(
            a.limite_chuva_mm, a.valor_segurado, a.fator,
            medido["status"] if medido else "SEM_COLETA", chuva, prevista)
        decisoes.append({
            "indenizacao_run_id": run_id, "apolice_id": a.apolice_id,
            "coleta_id": coleta["coleta_id"], "data_ref": coleta["data_ref"],
            "municipio": a.municipio, "cultura": a.cultura, "limite_mm": a.limite_chuva_mm,
            "valor_segurado": a.valor_segurado, "fator": a.fator, "chuva_30d_mm": chuva,
            "chuva_prevista_7d_mm": prevista, "decisao": resultado.decisao,
            "valor_indenizacao": resultado.valor, "motivo": resultado.motivo,
            "simulado": bool(coleta["simulado"]),
        })
    return decisoes


@task(name="gravar-decisoes", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def gravar_decisoes(decisoes: list[dict]) -> None:
    banco.gravar_decisoes(decisoes)


@flow(name="indenizacao", log_prints=True)
def indenizacao(coleta_flow_run_id: str | None = None, data_ref: str | None = None) -> dict:
    """A Automation informa apenas o id da run de coleta. Para reprocessar à mão, use data_ref (AAAA-MM-DD)."""
    logger = get_run_logger()
    coleta, municipios = ler_coleta(coleta_flow_run_id, data_ref)
    apolices = carteira.carregar(config.CARTEIRA_PATH)
    decisoes = calcular_decisoes(apolices, coleta, municipios, str(flow_run.id))
    gravar_decisoes(decisoes)

    por_tipo = {tipo: [d for d in decisoes if d["decisao"] == tipo]
                for tipo in (regras.INDENIZAR, regras.ALERTA, regras.CONFERENCIA_MANUAL, regras.SEM_ACAO)}
    if coleta["simulado"]:
        logger.warning("SIMULAÇÃO: demonstração, não enviar ao financeiro.")
    for d in por_tipo[regras.INDENIZAR]:
        logger.info("INDENIZAR %s | %s | %s | %s", d["apolice_id"], d["municipio"],
                    reais(d["valor_indenizacao"]), d["motivo"])
    for d in por_tipo[regras.ALERTA]:
        logger.warning("ALERTA %s | %s | %s", d["apolice_id"], d["municipio"], d["motivo"])
    for d in por_tipo[regras.CONFERENCIA_MANUAL]:
        logger.warning("CONFERÊNCIA MANUAL %s | %s | %s", d["apolice_id"], d["municipio"], d["motivo"])

    total = sum((d["valor_indenizacao"] for d in por_tipo[regras.INDENIZAR]), Decimal("0"))
    logger.info("Resumo %s | indenizações: %d (%s) | alertas: %d | conferência manual: %d | sem ação: %d",
                coleta["data_ref"], len(por_tipo[regras.INDENIZAR]), reais(total),
                len(por_tipo[regras.ALERTA]), len(por_tipo[regras.CONFERENCIA_MANUAL]),
                len(por_tipo[regras.SEM_ACAO]))
    create_table_artifact(
        key="decisoes-apolices",
        description=f"Decisões de {coleta['data_ref']}",
        table=[{"apolice": d["apolice_id"], "municipio": d["municipio"], "decisao": d["decisao"],
                "valor": reais(d["valor_indenizacao"]), "motivo": d["motivo"]}
               for d in decisoes if d["decisao"] != regras.SEM_ACAO],
    )
    return {"data_ref": str(coleta["data_ref"]), "indenizacoes": len(por_tipo[regras.INDENIZAR]),
            "total": str(total), "alertas": len(por_tipo[regras.ALERTA]),
            "conferencia_manual": len(por_tipo[regras.CONFERENCIA_MANUAL])}
