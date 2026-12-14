"""Cria ou atualiza o Secret Block com a chave do OpenWeatherMap sem gravá-la em arquivo."""
from getpass import getpass

from prefect.blocks.system import Secret

from calango.config import SECRET_OPENWEATHER


def main() -> None:
    chave = getpass("Cole a API key do OpenWeatherMap (não aparece na tela) e tecle Enter: ").strip()
    if not chave:
        raise SystemExit("Nenhum valor informado.")
    Secret(value=chave).save(SECRET_OPENWEATHER, overwrite=True)
    print(f"Secret Block '{SECRET_OPENWEATHER}' salvo.")


if __name__ == "__main__":
    main()
