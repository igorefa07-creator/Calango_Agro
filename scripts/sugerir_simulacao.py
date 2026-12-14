"""Monta o parâmetro `simulacao` com municípios reais da carteira, para demonstrar
indenização, alerta, suspeito e falha em qualquer época do ano. Não usar na operação."""
import json
from decimal import Decimal

from calango import carteira
from calango.config import CARTEIRA_PATH


def main() -> None:
    apolices = carteira.carregar(CARTEIRA_PATH)
    nomes = [m.nome for m in carteira.municipios_unicos(apolices)]
    if len(nomes) < 5:
        raise SystemExit("São necessários ao menos 5 municípios (1 falha não pode passar de 20%).")

    def maior_limite(nome: str) -> Decimal:
        alvo = carteira.normalizar(nome)
        return max(a.limite_chuva_mm for a in apolices if carteira.normalizar(a.municipio) == alvo)

    simulacao = {
        nomes[0]: {"chuva_30d_mm": float(maior_limite(nomes[0]) / 2), "chuva_prevista_7d_mm": 0},
        nomes[1]: {"chuva_30d_mm": float(maior_limite(nomes[1]) * Decimal("1.1")), "chuva_prevista_7d_mm": 0},
        nomes[2]: {"temp_openweather_c": 60},
        nomes[3]: {"falha": True},
    }
    print("Esperado: 1º indenização, 2º alerta, 3º suspeito, 4º falha.\n")
    print("Valor do parâmetro `simulacao`:")
    print(json.dumps(simulacao, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
