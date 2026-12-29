# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Visão geral

Dados abertos do CNPJ (Receita Federal) → Parquet → app Streamlit para pesquisar empresas e gerar listas frias de prospecção. Código, logs e interface em português.

## Comandos

Windows, Python 3.11 em `.venv`. Rodar tudo a partir da raiz: os caminhos são relativos.

```powershell
.venv\Scripts\python.exe -m pip install -r requirements.txt
.venv\Scripts\python.exe 01_download.py            # baixa os ZIPs (~7 GB)
.venv\Scripts\python.exe pipeline.py               # ZIPs -> Parquet
.venv\Scripts\python.exe -m streamlit run app.py   # http://localhost:8501
.venv\Scripts\python.exe test_pipeline.py          # único teste, sem framework
```

Não há lint configurado.

## Fluxo de dados

1. `01_download.py` grava em `./dados_cnpj`. O mês (`2025-11`) está fixo na URL, no fim do arquivo. **A URL respondia 404 em 2026-12-29**; o script precisa ser ajustado ao novo endereço da Receita. Arquivo já existente é pulado, mesmo que o download tenha ficado incompleto.
2. `pipeline.py` lê os CSVs direto dos ZIPs (extraídos somam ~26 GB), identifica a tabela pelo nome do ZIP e grava um Parquet por tabela em `data/cnpj_parquet/`. Grava em `.tmp` e só substitui o anterior se a tabela inteira for lida; erro interrompe o pipeline. Os CSVs não têm cabeçalho: nomes e ordem das colunas vêm de `_definir_schemas`.
3. `app.py` consulta os Parquets direto pelo DuckDB em memória, sem banco persistente. Usa só `empresas`, `estabelecimentos`, `cnaes` e `municipios`.

`data/`, `dados_cnpj/` e `*.parquet` estão no `.gitignore`.

## Modelo de dados

- `empresas` (chave `cnpj_basico`, 8 dígitos) 1:N `estabelecimentos` (CNPJ completo = `cnpj_basico` + `cnpj_ordem` + `cnpj_dv`). Localização, CNAE, contato e situação ficam no estabelecimento; razão social, porte e capital ficam na empresa.
- Todas as colunas são texto, de propósito: com tipo inferido, o schema mudava entre chunks (linhas perdidas) e os códigos perdiam o zero à esquerda, quebrando filtros e JOINs. Converter na query quando precisar de número ou data.
- `capital_social` é texto com vírgula decimal (`'1000,00'`); trocar por ponto antes do `TRY_CAST`.

## Em `app.py`

- A Lista Fria monta a própria query dentro de `main()`; não usa `pesquisar_empresas`. Mudança de filtro costuma precisar ser feita nos dois lugares.
- As queries são montadas por concatenação de texto; valores do usuário passam por `_sql_escape`.
- `executar_query` engole o erro: mostra `st.error` e devolve DataFrame vazio.
