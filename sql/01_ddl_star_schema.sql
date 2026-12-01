-- =====================================================================
-- PROJETO: Data Warehouse AdventureWorks - Modelo Estrela (Star Schema)
-- SGBD alvo: PostgreSQL 14+
-- Grão da fato: 1 linha por item de pedido de venda (SalesOrderDetail)
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS dw;

-- =====================================================================
-- 1. DIMENSÃO DATA (role-playing: pedido, vencimento, envio)
-- =====================================================================
CREATE TABLE dw.dim_date (
    date_key            INT PRIMARY KEY,          -- formato YYYYMMDD
    full_date            DATE NOT NULL,
    day_of_month          SMALLINT NOT NULL,
    day_name             VARCHAR(15) NOT NULL,
    day_of_week           SMALLINT NOT NULL,        -- 1=domingo ... 7=sábado
    is_weekend            BOOLEAN NOT NULL,
    week_of_year          SMALLINT NOT NULL,
    month_number          SMALLINT NOT NULL,
    month_name            VARCHAR(15) NOT NULL,
    quarter_number         SMALLINT NOT NULL,
    year_number            SMALLINT NOT NULL,
    fiscal_year           SMALLINT NOT NULL,        -- ano fiscal AdventureWorks (jul-jun)
    fiscal_quarter         SMALLINT NOT NULL
);

-- =====================================================================
-- 2. DIMENSÃO CLIENTE (SCD Tipo 2)
-- =====================================================================
CREATE TABLE dw.dim_customer (
    customer_key          BIGSERIAL PRIMARY KEY,      -- surrogate key
    customer_id           INT NOT NULL,              -- business key (Sales.Customer.CustomerID)
    customer_type          VARCHAR(20) NOT NULL,        -- 'Individual' ou 'Store'
    full_name             VARCHAR(150),
    email                VARCHAR(100),
    phone                VARCHAR(30),
    store_name             VARCHAR(150),
    city                 VARCHAR(60),
    state_province         VARCHAR(60),
    country_region         VARCHAR(60),
    postal_code            VARCHAR(20),
    row_hash              VARCHAR(64) NOT NULL,        -- hash dos atributos p/ detectar mudança (SCD2)
    effective_date         DATE NOT NULL,
    end_date              DATE,
    is_current            BOOLEAN NOT NULL DEFAULT TRUE,
    dw_created_at          TIMESTAMP NOT NULL DEFAULT now(),
    dw_updated_at          TIMESTAMP NOT NULL DEFAULT now()
);
CREATE INDEX ix_dim_customer_bk ON dw.dim_customer (customer_id, is_current);

-- =====================================================================
-- 3. DIMENSÃO PRODUTO (SCD Tipo 2)
-- =====================================================================
CREATE TABLE dw.dim_product (
    product_key            BIGSERIAL PRIMARY KEY,
    product_id             INT NOT NULL,              -- Production.Product.ProductID
    product_name           VARCHAR(150) NOT NULL,
    product_number          VARCHAR(30),
    color                 VARCHAR(30),
    size                 VARCHAR(10),
    weight                NUMERIC(10,2),
    list_price             NUMERIC(12,2),
    standard_cost           NUMERIC(12,4),
    subcategory_name         VARCHAR(80),
    category_name           VARCHAR(80),
    model_name             VARCHAR(120),
    is_discontinued          BOOLEAN NOT NULL DEFAULT FALSE,
    row_hash               VARCHAR(64) NOT NULL,
    effective_date          DATE NOT NULL,
    end_date               DATE,
    is_current             BOOLEAN NOT NULL DEFAULT TRUE,
    dw_created_at           TIMESTAMP NOT NULL DEFAULT now(),
    dw_updated_at           TIMESTAMP NOT NULL DEFAULT now()
);
CREATE INDEX ix_dim_product_bk ON dw.dim_product (product_id, is_current);

-- =====================================================================
-- 4. DIMENSÃO VENDEDOR
-- =====================================================================
CREATE TABLE dw.dim_salesperson (
    salesperson_key         BIGSERIAL PRIMARY KEY,
    salesperson_id          INT NOT NULL,             -- Sales.SalesPerson.BusinessEntityID
    full_name              VARCHAR(150),
    job_title              VARCHAR(80),
    sales_quota             NUMERIC(14,2),
    commission_pct           NUMERIC(6,4),
    row_hash               VARCHAR(64) NOT NULL,
    effective_date          DATE NOT NULL,
    end_date               DATE,
    is_current             BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE INDEX ix_dim_salesperson_bk ON dw.dim_salesperson (salesperson_id, is_current);

-- =====================================================================
-- 5. DIMENSÃO TERRITÓRIO DE VENDAS
-- =====================================================================
CREATE TABLE dw.dim_territory (
    territory_key           BIGSERIAL PRIMARY KEY,
    territory_id            INT NOT NULL,             -- Sales.SalesTerritory.TerritoryID
    territory_name           VARCHAR(80) NOT NULL,
    country_region_code       VARCHAR(10),
    territory_group           VARCHAR(50),             -- ex: Europe, North America
    is_current              BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE INDEX ix_dim_territory_bk ON dw.dim_territory (territory_id);

-- =====================================================================
-- 6. DIMENSÃO PROMOÇÃO / OFERTA ESPECIAL
-- =====================================================================
CREATE TABLE dw.dim_promotion (
    promotion_key           BIGSERIAL PRIMARY KEY,
    special_offer_id         INT NOT NULL,             -- Sales.SpecialOffer.SpecialOfferID
    description             VARCHAR(255),
    discount_pct             NUMERIC(6,4),
    offer_type              VARCHAR(80),
    category                VARCHAR(80),
    start_date              DATE,
    end_date                DATE,
    is_current              BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE INDEX ix_dim_promotion_bk ON dw.dim_promotion (special_offer_id);

-- =====================================================================
-- 7. DIMENSÃO MÉTODO DE ENVIO
-- =====================================================================
CREATE TABLE dw.dim_ship_method (
    ship_method_key          BIGSERIAL PRIMARY KEY,
    ship_method_id           INT NOT NULL,             -- Purchasing.ShipMethod.ShipMethodID
    method_name             VARCHAR(80) NOT NULL,
    ship_base               NUMERIC(10,2),
    ship_rate               NUMERIC(10,2)
);
CREATE INDEX ix_dim_ship_method_bk ON dw.dim_ship_method (ship_method_id);

-- =====================================================================
-- 8. TABELA FATO: VENDAS (grão = item do pedido)
-- =====================================================================
CREATE TABLE dw.fact_sales (
    sales_fact_id           BIGSERIAL PRIMARY KEY,

    -- chaves estrangeiras para dimensões
    date_order_key           INT NOT NULL REFERENCES dw.dim_date (date_key),
    date_due_key            INT NOT NULL REFERENCES dw.dim_date (date_key),
    date_ship_key            INT REFERENCES dw.dim_date (date_key),
    customer_key            BIGINT NOT NULL REFERENCES dw.dim_customer (customer_key),
    product_key             BIGINT NOT NULL REFERENCES dw.dim_product (product_key),
    salesperson_key           BIGINT REFERENCES dw.dim_salesperson (salesperson_key),
    territory_key            BIGINT REFERENCES dw.dim_territory (territory_key),
    promotion_key            BIGINT REFERENCES dw.dim_promotion (promotion_key),
    ship_method_key           BIGINT REFERENCES dw.dim_ship_method (ship_method_key),

    -- dimensões degeneradas (identificam o pedido sem dimensão própria)
    sales_order_number         VARCHAR(30) NOT NULL,
    sales_order_line_number      SMALLINT NOT NULL,

    -- métricas / measures
    order_qty               INT NOT NULL,
    unit_price              NUMERIC(12,4) NOT NULL,
    unit_price_discount        NUMERIC(6,4) NOT NULL DEFAULT 0,
    line_total              NUMERIC(14,4) NOT NULL,     -- (UnitPrice * (1-Discount)) * Qty
    tax_amt                 NUMERIC(12,4) NOT NULL DEFAULT 0,
    freight                 NUMERIC(12,4) NOT NULL DEFAULT 0,
    standard_cost             NUMERIC(12,4) NOT NULL,
    total_product_cost         NUMERIC(14,4) NOT NULL,     -- standard_cost * order_qty
    gross_profit             NUMERIC(14,4) NOT NULL,     -- line_total - total_product_cost

    -- chaves de origem (para idempotência do ETL incremental)
    src_sales_order_id         INT NOT NULL,
    src_sales_order_detail_id     INT NOT NULL,
    src_modified_date          TIMESTAMP NOT NULL,

    -- metadados de carga
    dw_batch_id              INT NOT NULL,
    dw_load_date             TIMESTAMP NOT NULL DEFAULT now(),

    CONSTRAINT uq_fact_sales_src UNIQUE (src_sales_order_id, src_sales_order_detail_id)
);

CREATE INDEX ix_fact_sales_date_order ON dw.fact_sales (date_order_key);
CREATE INDEX ix_fact_sales_customer  ON dw.fact_sales (customer_key);
CREATE INDEX ix_fact_sales_product   ON dw.fact_sales (product_key);
CREATE INDEX ix_fact_sales_territory  ON dw.fact_sales (territory_key);
CREATE INDEX ix_fact_sales_salesperson ON dw.fact_sales (salesperson_key);

-- =====================================================================
-- 9. TABELA DE CONTROLE DO ETL INCREMENTAL (watermark)
-- =====================================================================
CREATE TABLE dw.etl_control (
    source_table            VARCHAR(100) PRIMARY KEY,
    last_watermark            TIMESTAMP NOT NULL,
    last_batch_id             INT NOT NULL DEFAULT 0,
    last_run_status            VARCHAR(20),
    last_run_at              TIMESTAMP
);

CREATE TABLE dw.etl_batch_log (
    batch_id               SERIAL PRIMARY KEY,
    source_table            VARCHAR(100) NOT NULL,
    started_at              TIMESTAMP NOT NULL,
    finished_at              TIMESTAMP,
    rows_extracted            INT,
    rows_inserted             INT,
    rows_updated             INT,
    status                 VARCHAR(20),
    error_message             TEXT
);

-- Watermark inicial (época zero) para forçar carga full no primeiro ETL
INSERT INTO dw.etl_control (source_table, last_watermark, last_batch_id)
VALUES
    ('Sales.Customer', '1900-01-01', 0),
    ('Production.Product', '1900-01-01', 0),
    ('Sales.SalesPerson', '1900-01-01', 0),
    ('Sales.SalesTerritory', '1900-01-01', 0),
    ('Sales.SpecialOffer', '1900-01-01', 0),
    ('Purchasing.ShipMethod', '1900-01-01', 0),
    ('Sales.SalesOrderHeader_Detail', '1900-01-01', 0);
