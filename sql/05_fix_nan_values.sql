-- =====================================================================
-- Correção: NULLs numéricos vindos do SQL Server (ex.: SalesQuota do
-- Stephen Jiang, que não tem meta cadastrada) foram gravados como o
-- valor especial NUMERIC 'NaN' em vez de NULL de verdade. Isso acontece
-- porque, ao passar por uma coluna float do pandas, um NULL do SQL
-- Server vira NaN — e esse NaN foi inserido "cru" no Postgres nas
-- dimensões que ainda usam INSERT linha a linha (Vendedor, Produto,
-- Promoção), diferente da tabela fato, que já trata isso.
--
-- Rode este script uma única vez para normalizar os dados já carregados.
-- =====================================================================

UPDATE dw.dim_salesperson SET sales_quota    = NULL WHERE sales_quota = 'NaN';
UPDATE dw.dim_salesperson SET commission_pct = NULL WHERE commission_pct = 'NaN';

UPDATE dw.dim_product SET weight     = NULL WHERE weight = 'NaN';
UPDATE dw.dim_product SET list_price = NULL WHERE list_price = 'NaN';

UPDATE dw.dim_promotion SET discount_pct = NULL WHERE discount_pct = 'NaN';

-- Confirma que não sobrou nenhum 'NaN' nas colunas numéricas do schema
SELECT 'dim_salesperson.sales_quota'    AS coluna, COUNT(*) FROM dw.dim_salesperson WHERE sales_quota = 'NaN'
UNION ALL
SELECT 'dim_salesperson.commission_pct', COUNT(*) FROM dw.dim_salesperson WHERE commission_pct = 'NaN'
UNION ALL
SELECT 'dim_product.weight',             COUNT(*) FROM dw.dim_product WHERE weight = 'NaN'
UNION ALL
SELECT 'dim_product.list_price',         COUNT(*) FROM dw.dim_product WHERE list_price = 'NaN'
UNION ALL
SELECT 'dim_promotion.discount_pct',     COUNT(*) FROM dw.dim_promotion WHERE discount_pct = 'NaN';
-- todas as linhas acima devem mostrar count = 0
