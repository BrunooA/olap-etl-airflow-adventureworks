-- =====================================================================
-- Correção: índices únicos exigidos pelas cláusulas ON CONFLICT usadas em
-- load_current_dimension() (dim_territory, dim_promotion, dim_ship_method).
-- O DDL original (01_ddl_star_schema.sql) só criou índices NÃO únicos
-- nessas colunas, o que faz "ON CONFLICT (coluna)" falhar em tempo de
-- execução com: "there is no unique or exclusion constraint matching
-- the ON CONFLICT specification".
-- Rode este script uma única vez no banco dw_adventureworks já existente.
-- =====================================================================

-- dim_territory e dim_promotion têm is_current -> índice único PARCIAL
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_territory_current
    ON dw.dim_territory (territory_id) WHERE is_current = TRUE;

CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_promotion_current
    ON dw.dim_promotion (special_offer_id) WHERE is_current = TRUE;

-- dim_ship_method não tem is_current -> índice único simples
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_ship_method_id
    ON dw.dim_ship_method (ship_method_id);
