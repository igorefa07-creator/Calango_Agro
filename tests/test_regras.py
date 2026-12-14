"""Testes das regras e da leitura da carteira (não precisam de Prefect nem de banco)."""
from decimal import Decimal as D

import pytest

from calango import carteira, regras


def avaliar(chuva, previsao=D("0"), status="OK"):
    return regras.avaliar_apolice(D("150"), D("10000"), D("0.4"), status, chuva, previsao)


def test_abaixo_do_limite_indeniza():
    r = avaliar(D("149.9"))
    assert (r.decisao, r.valor) == (regras.INDENIZAR, D("4000.00"))


@pytest.mark.parametrize("chuva", [D("150"), D("180")])
def test_faixa_de_alerta_inclui_as_bordas(chuva):
    assert avaliar(chuva, D("4.9")).decisao == regras.ALERTA


@pytest.mark.parametrize("chuva, previsao", [(D("180.1"), D("0")), (D("160"), D("5"))])
def test_sem_acao(chuva, previsao):
    assert avaliar(chuva, previsao).decisao == regras.SEM_ACAO


@pytest.mark.parametrize("status", ["SUSPEITO", "FALHA"])
def test_suspeito_ou_falha_vai_para_conferencia(status):
    r = avaliar(D("0"), status=status)
    assert (r.decisao, r.valor) == (regras.CONFERENCIA_MANUAL, D("0.00"))


def test_diferenca_de_exatos_3_graus_nao_e_suspeita():
    assert not regras.temperatura_suspeita(D("25.3"), D("22.3"))
    assert regras.temperatura_suspeita(D("25.4"), D("22.3"))


@pytest.mark.parametrize("falhas, total, reprovada",
                         [(4, 20, False), (5, 20, True), (80, 400, False), (81, 400, True)])
def test_limiar_de_falhas(falhas, total, reprovada):
    assert regras.coleta_reprovada(falhas, total) is reprovada


def test_carteira_no_padrao_brasileiro(tmp_path):
    arquivo = tmp_path / "carteira.csv"
    arquivo.write_text(
        "Apólice;Município;Latitude;Longitude;Cultura;Limite de chuva (mm);Valor segurado (R$);Fator de indenização\n"
        "A1;Janaúba;-15,80;-43,31;milho;150;80.000,00;0,5\n"
        "A2;Janaúba;-15,80;-43,31;feijão;120;20.000,00;0,4\n", encoding="utf-8")
    apolices = carteira.carregar(arquivo)
    assert apolices[0].valor_segurado == D("80000.00")
    assert len(carteira.municipios_unicos(apolices)) == 1
