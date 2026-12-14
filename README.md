# incremental-etl-prefect

[![tests](https://github.com/Hiago-Dantas/incremental-etl-prefect/actions/workflows/tests.yml/badge.svg)](https://github.com/Hiago-Dantas/incremental-etl-prefect/actions)

🇧🇷 Português · [🇺🇸 English](README.en.md)

Pipeline de **carga incremental** de um sistema transacional (estilo ERP) para um Data Warehouse, orquestrado com **Prefect 3**.
Mostra como trocar uma carga *full reload* (apaga tudo e recarrega) por uma carga que lê **só o que mudou**, sem perder updates atrasados nem registros apagados na origem.

> Projeto de estudo com dados fictícios. Reproduz um padrão que apliquei no trabalho: tabelas que eram recarregadas inteiras várias vezes por dia passaram a carregar só a diferença. O tempo caiu de horas para minutos e a pressão sobre o banco do ERP em produção diminuiu.

## Como funciona

```mermaid
flowchart LR
    A[(Origem<br/>ERP)] -->|updated_at > watermark - overlap| B[Extrai alterados]
    B --> C[Upsert no DW<br/>uma transação]
    C --> D[Reconcilia deletes<br/>por faixa de chave]
    D --> E[Avança watermark]
    E --> F{Volume anormal?}
    F -- sim --> G[Alerta]
```

| Problema | Solução no projeto |
|---|---|
| Ler a tabela toda a cada execução | **Watermark** em `updated_at`, guardado numa tabela de controle no DW |
| Linha gravada com `updated_at` antigo depois da última leitura (commit atrasado) | **Janela de sobreposição** (`OVERLAP_MINUTES`): relê alguns minutos para trás; o upsert torna isso seguro |
| Registro apagado na origem continua no DW | **Reconciliação por faixa de chave**: compara contagens por faixa e só busca as chaves das faixas divergentes |
| Carga parcial em caso de erro | Upsert, deletes e watermark na **mesma transação** |
| Bug ou update em massa passando despercebido | **Alerta de anomalia** quando a execução mexe em mais de X% da tabela |
| Falha momentânea de rede/banco | `retries` do Prefect na task de carga |

## Rodando

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

python -m etl.seed create --rows 50000   # cria a "origem" com dados fictícios
python -m etl.flows                      # 1ª execução: carga full
python -m etl.seed simulate              # simula um dia de ERP (novos, baixas, exclusões)
python -m etl.flows                      # execução incremental
```

Saída da segunda execução:

```
mode=incremental extracted=1338 deleted=30 dw_rows=20470 watermark 2026-12-13 13:13:05 -> 2026-12-14 13:13:15
```

Para agendar a cada 15 minutos e acompanhar na interface do Prefect:

```bash
prefect server start          # em outro terminal, UI em http://127.0.0.1:4200
python -m etl.flows --serve
```

Por padrão usa SQLite para não depender de nada. Para usar PostgreSQL (ou SQL Server), basta trocar as URLs:

```bash
docker compose up -d && pip install "psycopg[binary]"
export SOURCE_URL=postgresql+psycopg://etl:etl@localhost:5433/erp
export DW_URL=postgresql+psycopg://etl:etl@localhost:5433/dw
```

## Testes

```bash
pytest
```

Os testes cobrem: primeira carga full, inserts/updates/deletes no incremental, commit atrasado capturado pela janela de sobreposição, execução sem alterações e detecção de anomalia.

## Estrutura

```
etl/
  schema.py        tabelas da origem, do DW e de controle
  incremental.py   lógica de carga (não depende do orquestrador)
  flows.py         flow Prefect com retries e alertas
  seed.py          gerador de dados fictícios
tests/
```

A lógica fica separada do Prefect de propósito: dá para testar sem orquestrador e trocar por Airflow/Dagster sem reescrever a carga.

## Stack
Python · Prefect 3 · SQLAlchemy 2 · SQLite/PostgreSQL/SQL Server · pytest · Docker

## Licença
MIT
