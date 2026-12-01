-- =====================================================================
-- CONSULTAS DOS 10 INDICADORES (KPIs) - Data Warehouse AdventureWorks
-- Todas as consultas operam exclusivamente sobre o schema dw (estrela)
-- =====================================================================

-- ---------------------------------------------------------------------
-- KPI 01 - Receita Total de Vendas
-- Objetivo: medir o faturamento bruto total gerado pelas vendas
-- ---------------------------------------------------------------------
SELECT
    ROUND(SUM(f.line_total), 2) AS receita_total
FROM dw.fact_sales f;


-- ---------------------------------------------------------------------
-- KPI 02 - Ticket Médio por Pedido (Average Order Value)
-- Objetivo: valor médio faturado por pedido de venda
-- ---------------------------------------------------------------------
SELECT
    ROUND(SUM(f.line_total) / COUNT(DISTINCT f.sales_order_number), 2) AS ticket_medio_pedido
FROM dw.fact_sales f;


-- ---------------------------------------------------------------------
-- KPI 03 - Margem de Lucro Bruta (%)
-- Objetivo: percentual de lucro bruto sobre a receita
-- ---------------------------------------------------------------------
SELECT
    ROUND(SUM(f.gross_profit) / NULLIF(SUM(f.line_total), 0) * 100, 2) AS margem_bruta_pct
FROM dw.fact_sales f;


-- ---------------------------------------------------------------------
-- KPI 04 - Quantidade Total de Itens Vendidos
-- Objetivo: volume de unidades comercializadas no período
-- ---------------------------------------------------------------------
SELECT
    SUM(f.order_qty) AS quantidade_total_itens
FROM dw.fact_sales f;


-- ---------------------------------------------------------------------
-- KPI 05 - Receita por Categoria de Produto
-- Objetivo: identificar quais categorias mais contribuem para a receita
-- ---------------------------------------------------------------------
SELECT
    p.category_name,
    ROUND(SUM(f.line_total), 2) AS receita,
    ROUND(100.0 * SUM(f.line_total) / SUM(SUM(f.line_total)) OVER (), 2) AS pct_receita
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.category_name
ORDER BY receita DESC;


-- ---------------------------------------------------------------------
-- KPI 06 - Receita por Território de Vendas
-- Objetivo: comparar o desempenho comercial entre territórios
-- ---------------------------------------------------------------------
SELECT
    t.territory_name,
    t.territory_group,
    ROUND(SUM(f.line_total), 2) AS receita
FROM dw.fact_sales f
JOIN dw.dim_territory t ON t.territory_key = f.territory_key
GROUP BY t.territory_name, t.territory_group
ORDER BY receita DESC;


-- ---------------------------------------------------------------------
-- KPI 07 - Percentual Médio de Desconto Aplicado
-- Objetivo: acompanhar o impacto de descontos/promoções na receita
-- ---------------------------------------------------------------------
SELECT
    ROUND(AVG(f.unit_price_discount) * 100, 2) AS desconto_medio_pct
FROM dw.fact_sales f
WHERE f.unit_price_discount > 0;


-- ---------------------------------------------------------------------
-- KPI 08 - Receita por Vendedor (Desempenho de Vendas)
-- Objetivo: ranquear vendedores por receita gerada
-- ---------------------------------------------------------------------
SELECT
    sp.full_name AS vendedor,
    ROUND(SUM(f.line_total), 2) AS receita_gerada,
    sp.sales_quota,
    ROUND(SUM(f.line_total) / NULLIF(sp.sales_quota, 0) * 100, 2) AS pct_atingimento_meta
FROM dw.fact_sales f
JOIN dw.dim_salesperson sp ON sp.salesperson_key = f.salesperson_key
GROUP BY sp.full_name, sp.sales_quota
ORDER BY receita_gerada DESC;


-- ---------------------------------------------------------------------
-- KPI 09 - Taxa de Crescimento de Vendas Mês a Mês (MoM %)
-- Objetivo: identificar tendência de crescimento/queda das vendas
-- ---------------------------------------------------------------------
WITH receita_mensal AS (
    SELECT
        d.year_number,
        d.month_number,
        SUM(f.line_total) AS receita
    FROM dw.fact_sales f
    JOIN dw.dim_date d ON d.date_key = f.date_order_key
    GROUP BY d.year_number, d.month_number
)
SELECT
    year_number,
    month_number,
    receita,
    LAG(receita) OVER (ORDER BY year_number, month_number) AS receita_mes_anterior,
    ROUND(
        (receita - LAG(receita) OVER (ORDER BY year_number, month_number))
        / NULLIF(LAG(receita) OVER (ORDER BY year_number, month_number), 0) * 100
    , 2) AS crescimento_mom_pct
FROM receita_mensal
ORDER BY year_number, month_number;


-- ---------------------------------------------------------------------
-- KPI 10 - Prazo Médio de Entrega / Lead Time de Envio (dias)
-- Objetivo: tempo médio entre a data do pedido e a data de envio
-- ---------------------------------------------------------------------
SELECT
    ROUND(AVG(ship.full_date - ord.full_date), 2) AS lead_time_medio_dias
FROM dw.fact_sales f
JOIN dw.dim_date ord  ON ord.date_key = f.date_order_key
JOIN dw.dim_date ship ON ship.date_key = f.date_ship_key
WHERE f.date_ship_key IS NOT NULL;
