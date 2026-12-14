"""Regras do seguro paramétrico: funções puras, testáveis sem Prefect."""
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

from calango.config import LIMIAR_FALHAS, LIMIAR_TEMPERATURA_C, MARGEM_ALERTA, PREVISAO_ALERTA_MM

INDENIZAR = "INDENIZAR"
ALERTA = "ALERTA"
CONFERENCIA_MANUAL = "CONFERENCIA_MANUAL"
SEM_ACAO = "SEM_ACAO"


@dataclass(frozen=True)
class Resultado:
    decisao: str
    valor: Decimal
    motivo: str


def temperatura_suspeita(temp_a: Decimal, temp_b: Decimal) -> bool:
    return abs(temp_a - temp_b) > LIMIAR_TEMPERATURA_C


def coleta_reprovada(falhas: int, total: int) -> bool:
    return total == 0 or Decimal(falhas) > LIMIAR_FALHAS * total


def avaliar_apolice(limite: Decimal, valor_segurado: Decimal, fator: Decimal,
                    status_municipio: str, chuva_30d: Decimal | None,
                    prevista_7d: Decimal | None) -> Resultado:
    zero = Decimal("0.00")
    if status_municipio != "OK" or chuva_30d is None or prevista_7d is None:
        return Resultado(CONFERENCIA_MANUAL, zero, f"município com status {status_municipio}")
    if chuva_30d < limite:
        valor = (valor_segurado * fator).quantize(Decimal("0.01"), ROUND_HALF_UP)
        return Resultado(INDENIZAR, valor, f"acumulado {chuva_30d} mm < limite {limite} mm")
    if chuva_30d <= MARGEM_ALERTA * limite and prevista_7d < PREVISAO_ALERTA_MM:
        return Resultado(ALERTA, zero,
                         f"acumulado {chuva_30d} mm perto do limite {limite} mm; previsão {prevista_7d} mm")
    return Resultado(SEM_ACAO, zero, f"acumulado {chuva_30d} mm >= limite {limite} mm")
