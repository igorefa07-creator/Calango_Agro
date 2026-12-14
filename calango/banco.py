"""Base de auditoria (Postgres). Acessível por qualquer worker, em qualquer máquina."""
import os
from datetime import date
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


def conectar() -> psycopg.Connection:
    # o "with" confirma a transação ao sair sem erro e desfaz se houver exceção
    return psycopg.connect(os.environ["CALANGO_DB_URL"], row_factory=dict_row, connect_timeout=10)


def criar_schema(caminho_sql: Path) -> None:
    with conectar() as conexao:
        conexao.execute(Path(caminho_sql).read_text(encoding="utf-8"))


def gravar_coleta(cabecalho: dict, municipios: list[dict]) -> None:
    """Cabeçalho e municípios na mesma transação: ou grava tudo, ou nada."""
    with conectar() as conexao:
        conexao.execute(
            """INSERT INTO coleta (coleta_id, flow_run_id, data_ref, status, total_municipios,
                                   total_falhas, total_suspeitos, simulado, regras)
               VALUES (%(coleta_id)s, %(flow_run_id)s, %(data_ref)s, %(status)s, %(total_municipios)s,
                       %(total_falhas)s, %(total_suspeitos)s, %(simulado)s, %(regras)s)""",
            {**cabecalho, "regras": Jsonb(cabecalho["regras"])},
        )
        registros = [
            {**m,
             "coleta_id": cabecalho["coleta_id"],
             "data_ref": cabecalho["data_ref"],
             "resposta_open_meteo": Jsonb(m["resposta_open_meteo"]) if m["resposta_open_meteo"] else None,
             "resposta_openweather": Jsonb(m["resposta_openweather"]) if m["resposta_openweather"] else None}
            for m in municipios
        ]
        with conexao.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO coleta_municipio (coleta_id, data_ref, municipio, latitude, longitude,
                       status, simulado, chuva_30d_mm, chuva_prevista_7d_mm, temp_open_meteo_c,
                       temp_openweather_c, diferenca_temp_c, erro, resposta_open_meteo,
                       resposta_openweather)
                   VALUES (%(coleta_id)s, %(data_ref)s, %(municipio)s, %(latitude)s, %(longitude)s,
                       %(status)s, %(simulado)s, %(chuva_30d_mm)s, %(chuva_prevista_7d_mm)s,
                       %(temp_open_meteo_c)s, %(temp_openweather_c)s, %(diferenca_temp_c)s, %(erro)s,
                       %(resposta_open_meteo)s, %(resposta_openweather)s)""",
                registros,
            )


def buscar_coleta(flow_run_id: str | None = None, data_ref: date | None = None) -> dict | None:
    """Última coleta BEM-SUCEDIDA da execução informada ou, no reprocesso, da data informada.

    No reprocesso por data, coletas simuladas (demonstração) são ignoradas.
    """
    if flow_run_id:
        filtro, valor = "flow_run_id = %s", flow_run_id
    else:
        filtro, valor = "data_ref = %s AND NOT simulado", data_ref
    with conectar() as conexao:
        return conexao.execute(
            f"""SELECT * FROM coleta WHERE {filtro} AND status = 'SUCESSO'
                ORDER BY criado_em DESC LIMIT 1""",  # filtro vem de duas opções fixas acima
            (valor,),
        ).fetchone()


def ler_municipios(coleta_id) -> list[dict]:
    with conectar() as conexao:
        return conexao.execute(
            """SELECT municipio, status, chuva_30d_mm, chuva_prevista_7d_mm
                 FROM coleta_municipio WHERE coleta_id = %s""",
            (coleta_id,),
        ).fetchall()


def gravar_decisoes(decisoes: list[dict]) -> None:
    with conectar() as conexao, conexao.cursor() as cursor:
        cursor.executemany(
            """INSERT INTO decisao_apolice (indenizacao_run_id, apolice_id, coleta_id, data_ref,
                   municipio, cultura, limite_mm, valor_segurado, fator, chuva_30d_mm,
                   chuva_prevista_7d_mm, decisao, valor_indenizacao, motivo, simulado)
               VALUES (%(indenizacao_run_id)s, %(apolice_id)s, %(coleta_id)s, %(data_ref)s,
                   %(municipio)s, %(cultura)s, %(limite_mm)s, %(valor_segurado)s, %(fator)s,
                   %(chuva_30d_mm)s, %(chuva_prevista_7d_mm)s, %(decisao)s, %(valor_indenizacao)s,
                   %(motivo)s, %(simulado)s)
               ON CONFLICT (indenizacao_run_id, apolice_id) DO NOTHING""",
            decisoes,
        )
