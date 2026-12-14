# Calango Agro — monitoramento climático e indenização paramétrica

Atividade 03 · Orquestração de Workflows · Prefect 3.7.6 em Docker

Dois pipelines: a **coleta** (todo dia às 06:00) consulta Open-Meteo e OpenWeatherMap para cada município da carteira, confere uma fonte com a outra e grava o resultado. Quando ela termina com sucesso, uma **Automation** dispara a **indenização**, que decide cada apólice. Evidências de execução em [`evidencias.pdf`](evidencias.pdf).

## 1. Como executar

Pré-requisitos:

- Docker Desktop em execução e porta 4200 livre (pare stacks de outras atividades; confira com `docker ps`).
- API key do [OpenWeatherMap](https://openweathermap.org/current). Chave recém-criada pode levar algumas horas para ativar (até lá a API responde 401).
- `carteira.csv` na raiz do projeto.

No PowerShell, na pasta do projeto:

```powershell
Copy-Item .env.example .env
docker compose -f docker-compose.server.yml up -d --wait      # Postgres (x2) e Prefect server
docker compose -f docker-compose.workers.yml up -d --build    # imagem, deploy e 2 workers
docker compose -f docker-compose.workers.yml exec worker python scripts/criar_secret.py
docker compose -f docker-compose.workers.yml exec worker prefect deployment run "coleta-climatica/diaria"
```

Interface: <http://localhost:4200>. Depois de alterar código ou carteira, repita o comando `up -d --build`.

Para parar, use `docker compose -f docker-compose.workers.yml down` e `docker compose -f docker-compose.server.yml down` (acrescente `-v` no segundo para apagar os dados).

### Demonstração

Na época de chuva pode não haver indenização nem alerta com dados reais. O parâmetro `simulacao` sobrescreve valores de municípios escolhidos; a coleta e as decisões ficam marcadas como `simulado` e não entram na lista oficial.

```powershell
docker compose -f docker-compose.workers.yml exec worker python scripts/sugerir_simulacao.py
```

Na UI: **Deployments → coleta-climatica/diaria → Run → Custom run**, cole o JSON em `simulacao` e envie.

## 2. Arquitetura

```mermaid
flowchart TD
  CRON["Agenda 06:00 America/Sao_Paulo"] --> COLETA["flow coleta-climatica"]
  COLETA --> OM["task .map() Open-Meteo<br/>1 por município"]
  COLETA --> OW["task .map() OpenWeatherMap<br/>1 por município"]
  OM --> CONS["consolida e marca suspeitos (&gt; 3 °C)"]
  OW --> CONS
  CONS --> DB[("Postgres de auditoria")]
  DB --> Q{"mais de 20% falharam?"}
  Q -- sim --> F["run Failed: nada dispara"]
  Q -- não --> C["run Completed"]
  C -- "Automation: id da run" --> IND["flow indenizacao"]
  IND --> DB
```

| Componente | Papel |
|---|---|
| `prefect-server` + `postgres` | Agenda, estados, logs, Automation, Secret Block e limites de taxa |
| `postgres-dados` | Base de auditoria, acessível pela rede a qualquer worker |
| `worker` (2 réplicas) | Work pool `calango-agro-pool` (process); código dos flows dentro da imagem |
| `deploy-flows` | Executa `deploy.py` uma vez: schema, pool, limites, deployments e Automation |

Entre os dois pipelines trafega só o **id da run de coleta**. Eles não se chamam.

```
calango/    regras, carteira, clientes das APIs e acesso ao banco
flows/      coleta.py e indenizacao.py
sql/        schema da auditoria
scripts/    cadastro do secret e sugestão de simulação
tests/      testes das regras
deploy.py · Dockerfile · docker-compose.server.yml · docker-compose.workers.yml · carteira.csv
```

## 3. Problema → decisão → por quê

| Problema | Decisão | Por quê |
|---|---|---|
| Não termina a tempo (meta: 400 municípios) | `.map()` com 20 threads, 2 workers e limites de taxa do Prefect | Consultas em paralelo sem estourar os planos gratuitos (60/min no OpenWeatherMap). Estimativa para 400 municípios: cerca de 10 min; com plano pago, basta aumentar o limite em `calango/config.py`. |
| Um erro para tudo | Falha isolada por município (`raise_on_failure=False`); 3 retries com backoff e jitter só para erros transitórios; mais de 20% de falhas derruba a coleta | Um município ruim não segura a lista do dia; um problema geral (API fora, chave inválida) não passa como sucesso. |
| Dados perdidos | Agenda no server, containers com `restart`, workers replicáveis em outras máquinas | Sem worker no horário, a run fica `Late` e roda quando um voltar. A chuva de 30 dias é sempre recalculada na fonte. |
| Pagamento indevido | Duas fontes; suspeito ou com falha vai para conferência manual; dia sem dado de chuva é falha, nunca 0 mm; contas em `Decimal` | Na dúvida, ninguém recebe nem perde automaticamente. |
| Sem prova | Postgres guarda, por data e execução, as respostas originais das APIs, as regras vigentes, a decisão e o motivo | Mostra exatamente o que foi usado. Variables não servem (5.000 caracteres) e volume local não é visto por worker em outra máquina. |
| Chave exposta | Secret Block; cadastro com `getpass`; erros de API sem URL | A chave não passa por código, repositório, `.env` nem logs (a URL do `requests` a conteria). |

## 4. Regras de negócio

- **Indenização:** acumulado de 30 dias `<` limite → valor segurado × fator.
- **Alerta:** limite `≤` acumulado `≤` 1,2 × limite **e** previsão de 7 dias `<` 5 mm.
- **Conferência manual:** município suspeito ou com falha (sem indenização nem alerta).
- **Coleta reprovada:** falhas `>` 20% dos municípios.

## 5. Auditoria

Lista oficial de cada dia (execução mais recente, sem simulações): view `decisao_vigente`.

```powershell
docker compose -f docker-compose.server.yml exec postgres-dados psql -U calango -d calango -P pager=off -c "SELECT data_ref, status, total_municipios, total_falhas, total_suspeitos, simulado, criado_em FROM coleta ORDER BY criado_em DESC LIMIT 5;"

docker compose -f docker-compose.server.yml exec postgres-dados psql -U calango -d calango -P pager=off -c "SELECT municipio, status, chuva_30d_mm, chuva_prevista_7d_mm, temp_open_meteo_c, temp_openweather_c, erro FROM coleta_municipio WHERE coleta_id = (SELECT coleta_id FROM coleta WHERE status = 'SUCESSO' AND NOT simulado ORDER BY criado_em DESC LIMIT 1) ORDER BY municipio;"

docker compose -f docker-compose.server.yml exec postgres-dados psql -U calango -d calango -P pager=off -c "SELECT data_ref, apolice_id, municipio, decisao, valor_indenizacao, motivo FROM decisao_vigente ORDER BY data_ref DESC, decisao, apolice_id;"

docker compose -f docker-compose.server.yml exec postgres-dados psql -U calango -d calango -P pager=off -c "SELECT data_ref, municipio, resposta_open_meteo->'current' AS open_meteo, resposta_openweather->'main' AS openweathermap FROM coleta_municipio WHERE resposta_openweather IS NOT NULL ORDER BY data_ref DESC LIMIT 3;"
```

Reprocessar um dia: execute `indenizacao/por-evento` informando `data_ref` (`AAAA-MM-DD`). Usa a coleta real mais recente daquela data.

## 6. Testes

```powershell
python -m calango.carteira carteira.csv     # valida o arquivo
pip install pytest; python -m pytest -q     # regras de negócio
```

## 7. Workers em outra máquina

No servidor, publique a porta do `postgres-dados` (linha comentada no compose) e libere 4200 e 5433. Na outra máquina, clone o repositório, preencha `CALANGO_PREFECT_API_URL` e `CALANGO_DB_URL` no `.env` e rode:

```powershell
docker network create calango-net
docker compose -f docker-compose.workers.yml up -d --build
```

## 8. Limitações conhecidas

- Server e bancos têm instância única (ambiente de laboratório); em produção, host sempre ligado, banco gerenciado e backup. Não há autenticação na UI.
- A conferência cruzada valida a **temperatura**, como pede o enunciado, mas o gatilho é a **chuva**: um erro só na chuva não é detectado.
- O enunciado não impede que a mesma apólice apareça como indenizável em dias seguidos; falta a regra (por exemplo, uma indenização por safra).
- Os dados do Open-Meteo vêm de modelos meteorológicos. O plano gratuito é para uso não comercial; produção exige assinatura. Dados climáticos: [Open-Meteo.com](https://open-meteo.com) (CC BY 4.0).
