"""Leitura e validação do carteira.csv (somente biblioteca padrão).

Valide o arquivo antes de subir o ambiente:  python -m calango.carteira carteira.csv
"""
import csv
import io
import re
import sys
import unicodedata
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path

# coluna interna -> nomes aceitos no cabeçalho (já normalizados)
SINONIMOS = {
    "apolice_id": ["apolice_id", "id_apolice", "apolice", "numero_apolice", "id"],
    "municipio": ["municipio", "cidade"],
    "latitude": ["latitude", "lat"],
    "longitude": ["longitude", "lon", "lng", "long"],
    "cultura": ["cultura"],
    "limite_chuva_mm": ["limite_chuva_mm", "limite_mm", "limite_chuva", "limite_de_chuva_mm", "limite"],
    "valor_segurado": ["valor_segurado", "valor_segurado_rs", "valor_segurado_r", "valor"],
    "fator": ["fator", "fator_indenizacao", "fator_de_indenizacao"],
}
TRECHOS = {"apolice_id": "apolice", "municipio": "municip", "limite_chuva_mm": "limite",
           "valor_segurado": "valor", "fator": "fator"}
OBRIGATORIAS = ["municipio", "latitude", "longitude", "limite_chuva_mm", "valor_segurado", "fator"]


@dataclass(frozen=True)
class Apolice:
    apolice_id: str
    municipio: str
    latitude: float
    longitude: float
    cultura: str
    limite_chuva_mm: Decimal
    valor_segurado: Decimal
    fator: Decimal


@dataclass(frozen=True)
class Municipio:
    nome: str
    latitude: float
    longitude: float


def normalizar(texto: str) -> str:
    """'Limite de Chuva (mm)' -> 'limite_de_chuva_mm'; 'Janaúba' -> 'janauba'."""
    sem_acento = unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", sem_acento.lower()).strip("_")


def _numero(texto: str, campo: str, linha: int) -> Decimal:
    limpo = texto.replace("R$", "").replace(" ", "").strip()
    if "," in limpo and "." in limpo:        # 80.000,50
        limpo = limpo.replace(".", "").replace(",", ".")
    elif "," in limpo:                        # 0,35
        limpo = limpo.replace(",", ".")
    try:
        return Decimal(limpo)
    except InvalidOperation:
        raise ValueError(f"linha {linha}: valor inválido em '{campo}': {texto!r}") from None


def _mapear_colunas(cabecalho: list[str]) -> dict[str, str]:
    normalizadas = {normalizar(c): c for c in cabecalho}
    mapa = {}
    for interna, nomes in SINONIMOS.items():
        achada = next((normalizadas[n] for n in nomes if n in normalizadas), None)
        if achada is None and interna in TRECHOS:
            achada = next((orig for n, orig in normalizadas.items() if TRECHOS[interna] in n), None)
        if achada is not None:
            mapa[interna] = achada
    faltando = [c for c in OBRIGATORIAS if c not in mapa]
    if faltando:
        raise ValueError(f"carteira: colunas não reconhecidas {faltando}. Cabeçalho lido: {cabecalho}")
    return mapa


def _ler_texto(caminho: Path) -> str:
    try:
        return caminho.read_text(encoding="utf-8-sig")
    except UnicodeDecodeError:
        return caminho.read_text(encoding="cp1252")


def carregar(caminho: Path | str) -> list[Apolice]:
    texto = _ler_texto(Path(caminho))
    primeira = texto.split("\n", 1)[0]
    delimitador = ";" if primeira.count(";") > primeira.count(",") else ","
    leitor = csv.DictReader(io.StringIO(texto), delimiter=delimitador)
    mapa = _mapear_colunas(leitor.fieldnames or [])

    apolices, vistos = [], set()
    for numero, registro in enumerate(leitor, start=2):
        if not any((v or "").strip() for v in registro.values() if isinstance(v, str)):
            continue
        bruto = {interna: (registro.get(coluna) or "").strip() for interna, coluna in mapa.items()}
        apolice = Apolice(
            apolice_id=bruto.get("apolice_id") or f"AP-{numero - 1:04d}",
            municipio=bruto["municipio"],
            latitude=float(_numero(bruto["latitude"], "latitude", numero)),
            longitude=float(_numero(bruto["longitude"], "longitude", numero)),
            cultura=bruto.get("cultura", ""),
            limite_chuva_mm=_numero(bruto["limite_chuva_mm"], "limite", numero),
            valor_segurado=_numero(bruto["valor_segurado"], "valor segurado", numero),
            fator=_numero(bruto["fator"], "fator", numero),
        )
        if not apolice.municipio:
            raise ValueError(f"linha {numero}: município vazio")
        if not (-90 <= apolice.latitude <= 90 and -180 <= apolice.longitude <= 180):
            raise ValueError(f"linha {numero}: coordenadas fora do intervalo")
        if apolice.limite_chuva_mm <= 0 or apolice.valor_segurado <= 0:
            raise ValueError(f"linha {numero}: limite e valor segurado devem ser positivos")
        if not 0 < apolice.fator <= 1:
            raise ValueError(f"linha {numero}: fator deve estar entre 0 e 1 (lido: {apolice.fator})")
        if apolice.apolice_id in vistos:
            raise ValueError(f"linha {numero}: apólice repetida ({apolice.apolice_id})")
        vistos.add(apolice.apolice_id)
        apolices.append(apolice)
    if not apolices:
        raise ValueError("carteira sem apólices")
    return apolices


def municipios_unicos(apolices: list[Apolice]) -> list[Municipio]:
    """Um registro por município: cada um é consultado uma única vez."""
    unicos: dict[str, Municipio] = {}
    for a in apolices:
        unicos.setdefault(normalizar(a.municipio), Municipio(a.municipio, a.latitude, a.longitude))
    return list(unicos.values())


def normalizar_simulacao(simulacao: dict | None, municipios: list[Municipio]) -> dict[str, dict]:
    """Valida o parâmetro de demonstração e devolve {nome_oficial: ajustes}."""
    if not simulacao:
        return {}
    oficiais = {normalizar(m.nome): m.nome for m in municipios}
    aceitas = {"falha", "chuva_30d_mm", "chuva_prevista_7d_mm", "temp_openweather_c"}
    resultado = {}
    for nome, ajustes in simulacao.items():
        if normalizar(nome) not in oficiais:
            raise ValueError(f"simulação: município {nome!r} não está na carteira: {sorted(oficiais.values())}")
        desconhecidas = set(ajustes) - aceitas
        if desconhecidas:
            raise ValueError(f"simulação: chaves desconhecidas {desconhecidas}; use {sorted(aceitas)}")
        resultado[oficiais[normalizar(nome)]] = dict(ajustes)
    return resultado


if __name__ == "__main__":
    from calango.config import CARTEIRA_PATH

    lidas = carregar(sys.argv[1] if len(sys.argv) > 1 else CARTEIRA_PATH)
    municipios = municipios_unicos(lidas)
    print(f"OK: {len(lidas)} apólices em {len(municipios)} municípios. Três primeiras:")
    for a in lidas[:3]:
        print(f"  {a}")
