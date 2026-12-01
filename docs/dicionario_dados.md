# Dicionário de Dados — Data Warehouse AdventureWorks (schema `dw`)

## FACT_SALES (grão: 1 linha por item de pedido de venda)

| Coluna | Tipo | Descrição |
|---|---|---|
| sales_fact_id | BIGSERIAL (PK) | Chave substituta da fato |
| date_order_key | INT (FK dim_date) | Data do pedido |
| date_due_key | INT (FK dim_date) | Data de vencimento/compromisso de entrega |
| date_ship_key | INT (FK dim_date) | Data de envio (pode ser nulo se ainda não enviado) |
| customer_key | BIGINT (FK dim_customer) | Cliente que realizou a compra |
| product_key | BIGINT (FK dim_product) | Produto vendido |
| salesperson_key | BIGINT (FK dim_salesperson) | Vendedor responsável |
| territory_key | BIGINT (FK dim_territory) | Território de vendas |
| promotion_key | BIGINT (FK dim_promotion) | Oferta especial aplicada, se houver |
| ship_method_key | BIGINT (FK dim_ship_method) | Método de envio utilizado |
| sales_order_number | VARCHAR | Número do pedido (dimensão degenerada) |
| sales_order_line_number | SMALLINT | Número da linha do pedido |
| order_qty | INT | Quantidade vendida |
| unit_price | NUMERIC | Preço unitário |
| unit_price_discount | NUMERIC | Percentual de desconto aplicado (0–1) |
| line_total | NUMERIC | Receita da linha: unit_price × (1‑discount) × qty |
| tax_amt | NUMERIC | Imposto rateado da linha |
| freight | NUMERIC | Frete rateado da linha |
| standard_cost | NUMERIC | Custo padrão do produto na data da venda |
| total_product_cost | NUMERIC | standard_cost × order_qty |
| gross_profit | NUMERIC | line_total − total_product_cost |
| src_sales_order_id | INT | Chave natural de origem (SalesOrderID) |
| src_sales_order_detail_id | INT | Chave natural de origem (SalesOrderDetailID) |
| src_modified_date | TIMESTAMP | Data de modificação na origem (controle incremental) |
| dw_batch_id | INT | Identificador do lote de carga do ETL |
| dw_load_date | TIMESTAMP | Data/hora em que a linha foi carregada/atualizada no DW |

## DIM_DATE

| Coluna | Tipo | Descrição |
|---|---|---|
| date_key | INT (PK) | Chave no formato YYYYMMDD |
| full_date | DATE | Data completa |
| day_of_month, month_number, year_number | SMALLINT | Componentes de calendário |
| day_name, month_name | VARCHAR | Nomes por extenso |
| day_of_week | SMALLINT | 1=domingo … 7=sábado |
| is_weekend | BOOLEAN | Indica fim de semana |
| week_of_year, quarter_number | SMALLINT | Semana/trimestre do ano |
| fiscal_year, fiscal_quarter | SMALLINT | Ano/trimestre fiscal (jul–jun, padrão AdventureWorks) |

## DIM_CUSTOMER (SCD Tipo 2)

| Coluna | Tipo | Descrição |
|---|---|---|
| customer_key | BIGSERIAL (PK) | Chave substituta |
| customer_id | INT | Chave natural (Sales.Customer.CustomerID) |
| customer_type | VARCHAR | 'Individual' ou 'Store' |
| full_name, email, phone | VARCHAR | Dados de contato |
| store_name | VARCHAR | Nome da loja (quando customer_type = 'Store') |
| city, state_province, country_region, postal_code | VARCHAR | Localização |
| row_hash | VARCHAR | Hash MD5 dos atributos, usado para detectar mudanças (SCD2) |
| effective_date, end_date | DATE | Vigência da versão do registro |
| is_current | BOOLEAN | Indica a versão vigente |

## DIM_PRODUCT (SCD Tipo 2)

| Coluna | Tipo | Descrição |
|---|---|---|
| product_key | BIGSERIAL (PK) | Chave substituta |
| product_id | INT | Chave natural (Production.Product.ProductID) |
| product_name, product_number, color, size, weight | — | Atributos descritivos do produto |
| list_price, standard_cost | NUMERIC | Preço de venda e custo padrão vigentes |
| subcategory_name, category_name, model_name | VARCHAR | Hierarquia de produto (para drill-down) |
| is_discontinued | BOOLEAN | Indica produto descontinuado |
| row_hash, effective_date, end_date, is_current | — | Controle de histórico (SCD2) |

## DIM_SALESPERSON

| Coluna | Tipo | Descrição |
|---|---|---|
| salesperson_key | BIGSERIAL (PK) | Chave substituta |
| salesperson_id | INT | Chave natural (Sales.SalesPerson.BusinessEntityID) |
| full_name, job_title | VARCHAR | Identificação do vendedor |
| sales_quota | NUMERIC | Meta de vendas |
| commission_pct | NUMERIC | Percentual de comissão |

## DIM_TERRITORY

| Coluna | Tipo | Descrição |
|---|---|---|
| territory_key | BIGSERIAL (PK) | Chave substituta |
| territory_id | INT | Chave natural (Sales.SalesTerritory.TerritoryID) |
| territory_name | VARCHAR | Nome do território |
| country_region_code | VARCHAR | Código do país/região |
| territory_group | VARCHAR | Agrupamento regional (ex.: North America, Europe) |

## DIM_PROMOTION

| Coluna | Tipo | Descrição |
|---|---|---|
| promotion_key | BIGSERIAL (PK) | Chave substituta |
| special_offer_id | INT | Chave natural (Sales.SpecialOffer.SpecialOfferID) |
| description, offer_type, category | VARCHAR | Descrição da promoção |
| discount_pct | NUMERIC | Percentual de desconto da oferta |
| start_date, end_date | DATE | Vigência da promoção |

## DIM_SHIP_METHOD

| Coluna | Tipo | Descrição |
|---|---|---|
| ship_method_key | BIGSERIAL (PK) | Chave substituta |
| ship_method_id | INT | Chave natural (Purchasing.ShipMethod.ShipMethodID) |
| method_name | VARCHAR | Nome do método de envio |
| ship_base, ship_rate | NUMERIC | Componentes de cálculo de frete |

## Tabelas de controle do ETL

| Tabela | Finalidade |
|---|---|
| dw.etl_control | Guarda o *watermark* (última data processada) por tabela de origem, garantindo que cada execução do ETL processe apenas registros novos/alterados |
| dw.etl_batch_log | Log de auditoria de cada execução do ETL: linhas extraídas, inseridas/atualizadas, status e erros |
