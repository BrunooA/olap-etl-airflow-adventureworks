# Pipeline ETL Incremental e Data Warehouse OLAP (AdventureWorks)

Implementação de um **Data Warehouse (OLAP)** modelado em **Esquema Estrela (Star Schema)** no **PostgreSQL**, alimentado por um pipeline **ETL incremental** desenvolvido em **Python** e orquestrado via **Apache Airflow**.

Projeto acadêmico desenvolvido para a disciplina de **Business Intelligence / Banco de Dados** do curso de **Sistemas de Informação** — Centro Universitário Salesiano (**UniSales**).

---

## Arquitetura e Fluxo de Dados

```text
[SQL Server / Fonte OLTP AdventureWorks]
                  │
                  ▼  Extração Incremental (Watermark / etl_control)
         [Python (Pandas + SQLAlchemy)]
                  │
                  ▼  Saneamento, Tipagem e Hash SCD Tipo 2
       [PostgreSQL DW (dw_adventureworks)]
                  │
                  ├──► Dimensões: dim_date, dim_customer, dim_product,
                  │               dim_territory, dim_salesperson,
                  │               dim_promotion, dim_ship_method
                  └──► Fato:      fact_sales
                  │
                  ▼  Consultas Analíticas (03_kpi_queries.sql)
           [10 Indicadores (KPIs)]
Estrutura do Repositório
Plaintext
olap-etl-airflow-adventureworks/
├── artigo/                      # Artigo científico final no formato UniSales (.docx / .pdf)
├── dags/
│   └── dag_etl_adventureworks.py    # Definição da DAG no Apache Airflow (etl_incremental_adventureworks_dw)
├── diagrams/
│   ├── star_schema.puml             # Código PlantUML do modelo dimensional
│   └── star_schema.png              # Diagrama visual do Esquema Estrela
├── docs/
│   └── dicionario_dados.md          # Dicionário de dados das tabelas fato, dimensões e controle
├── etl/
│   ├── etl_incremental.py           # Script Python de extração, transformação e carga (SCD Tipo 2 + Upsert)
│   └── requirements.txt             # Dependências Python do pipeline
├── sql/
│   ├── 01_ddl_star_schema.sql       # Criação do schema dw, tabelas fato, dimensões e logs ETL
│   ├── 02_populate_dim_date.sql     # Carga da dimensão temporal (dim_date)
│   ├── 03_kpi_queries.sql           # Consultas SQL dos 10 indicadores de desempenho (KPIs)
│   ├── 04_alter_unique_indexes.sql  # Criação de índices únicos para garantir idempotência
│   └── 05_fix_nan_values.sql        # Saneamento de valores 'NaN' e padronização de nulos
├── .gitignore
└── README.md
Tecnologias Utilizadas
Banco de Dados Analítico (DW): PostgreSQL (dw_adventureworks, schema dw)

Linguagem e Bibliotecas ETL: Python 3, Pandas, SQLAlchemy, Psycopg2, PyODBC

Orquestração: Apache Airflow (dag_etl_adventureworks.py)

Modelagem e Administração: DBeaver, PlantUML

Como Executar o Projeto
1. Preparação do Data Warehouse (PostgreSQL)
Crie o banco dw_adventureworks no PostgreSQL e execute os scripts da pasta sql/ na seguinte ordem:

sql/01_ddl_star_schema.sql — Cria o schema dw, as dimensões, a tabela fact_sales e as tabelas de auditoria (etl_control e etl_batch_log).

sql/02_populate_dim_date.sql — Popula o calendário na dw.dim_date.

sql/04_alter_unique_indexes.sql — Aplica os índices únicos de negócio para cargas idempotentes.

2. Configuração do Ambiente Python
Bash
python -m venv .venv
source .venv/bin/activate      # Linux/WSL
# .venv\Scripts\activate       # Windows PowerShell

pip install -r etl/requirements.txt
Crie um arquivo .env na raiz do projeto com as strings de conexão:

Snippet de código
SRC_MSSQL_CONN=mssql+pyodbc://usuario:senha@localhost:1433/AdventureWorks2019?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes
DW_PG_CONN=postgresql+psycopg2://postgres:senha@localhost:5432/dw_adventureworks
3. Execução do ETL e Orquestração
Execução manual do ETL:

Bash
python etl/etl_incremental.py
Orquestração via Apache Airflow:
Copie dags/dag_etl_adventureworks.py para a pasta ~/airflow/dags/ e inicie o Airflow (airflow standalone) para acionar a DAG etl_incremental_adventureworks_dw.
