"""
ETL Incremental - AdventureWorks (OLTP / SQL Server) -> Data Warehouse (PostgreSQL)
=====================================================================================
Estratégia de incremento:
    - Cada tabela de origem relevante possui coluna ModifiedDate.
    - dw.etl_control guarda o "watermark" (última data processada) por tabela.
    - A cada execução: extrai apenas registros com ModifiedDate > watermark,
      aplica as transformações e grava no DW dentro de uma transação.
    - Dimensões Cliente, Produto e Vendedor usam SCD Tipo 2 processado em Lote (Bulk),
      comparando um hash MD5 dos atributos relevantes (row_hash).
    - A tabela fato usa UPSERT (INSERT ... ON CONFLICT) pela chave natural
      garantindo idempotência e processamento em lote via execute_values.
"""

import argparse
import hashlib
import logging
import os
import sys
from datetime import datetime

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text
from psycopg2.extras import execute_values
from dotenv import load_dotenv

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
)
log = logging.getLogger("etl_incremental")

load_dotenv()
SRC_CONN = os.environ.get("SRC_MSSQL_CONN")
DW_CONN = os.environ.get("DW_POSTGRES_CONN")


def get_engines():
    if not SRC_CONN or not DW_CONN:
        log.error("Defina as variáveis de ambiente SRC_MSSQL_CONN e DW_POSTGRES_CONN.")
        sys.exit(1)
    src_engine = create_engine(SRC_CONN)
    dw_engine = create_engine(DW_CONN)
    return src_engine, dw_engine


def row_hash(row: pd.Series, cols: list) -> str:
    """Gera hash MD5 determinístico dos atributos relevantes (para SCD2)."""
    raw = "|".join(str(row[c]) for c in cols)
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


def clean_value(v):
    """Converte valores vazios/nulos do Pandas e tipos do Numpy em tipos nativos 
    do Python para evitar erros de tipagem no PostgreSQL (psycopg2)."""
    if v is None or (isinstance(v, float) and pd.isna(v)) or v is pd.NaT:
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(v, np.generic):
        return v.item()
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    return v


def get_watermark(dw_engine, table_name: str) -> datetime:
    with dw_engine.connect() as conn:
        result = conn.execute(
            text("SELECT last_watermark FROM dw.etl_control WHERE source_table = :t"),
            {"t": table_name},
        ).fetchone()
    return result[0] if result else datetime(1900, 1, 1)


def set_watermark(dw_engine, table_name: str, new_watermark: datetime, batch_id: int, status: str):
    with dw_engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE dw.etl_control
                   SET last_watermark = :wm,
                       last_batch_id = :bid,
                       last_run_status = :st,
                       last_run_at = now()
                 WHERE source_table = :t
                """
            ),
            {"wm": new_watermark, "bid": batch_id, "st": status, "t": table_name},
        )


def log_batch(dw_engine, table_name, started_at, finished_at, extracted, inserted, updated, status, error=None):
    with dw_engine.begin() as conn:
        result = conn.execute(
            text(
                """
                INSERT INTO dw.etl_batch_log
                    (source_table, started_at, finished_at, rows_extracted,
                     rows_inserted, rows_updated, status, error_message)
                VALUES (:t, :s, :f, :e, :i, :u, :st, :err)
                RETURNING batch_id
                """
            ),
            {
                "t": table_name, "s": started_at, "f": finished_at, "e": extracted,
                "i": inserted, "u": updated, "st": status, "err": error,
            },
        )
        return result.scalar()


# ---------------------------------------------------------------------------
# HELPERS DE CARGA EM LOTE (BULK)
# ---------------------------------------------------------------------------

def load_scd2_bulk(dw_engine, df: pd.DataFrame, table_name: str,
                   bk_col: str, sk_col: str, hash_cols: list) -> int:
    """Função genérica e performática para carregar dimensões SCD2 em lote."""
    if df.empty:
        return 0

    df["row_hash"] = df.apply(lambda r: row_hash(r, hash_cols), axis=1)

    # 1. Busca os registros atualmente ativos na dimensão
    with dw_engine.connect() as conn:
        query = text(f"SELECT {bk_col}, {sk_col}, row_hash FROM {table_name} WHERE is_current = TRUE")
        existing_df = pd.read_sql(query, conn)

    # 2. Cruza DataFrame extraído com os registros do DW em memória
    merged = df.merge(existing_df, on=bk_col, how="left", suffixes=("", "_existing"))

    is_new = merged[sk_col].isna()
    is_changed = (~is_new) & (merged["row_hash"] != merged["row_hash_existing"])

    keys_to_expire = merged.loc[is_changed, sk_col].dropna().astype(int).tolist()
    records_to_insert = merged[is_new | is_changed].copy()

    if not keys_to_expire and records_to_insert.empty:
        return 0

    # Limpa colunas indesejadas
    cols_to_drop = [c for c in records_to_insert.columns if c.endswith("_existing") or c in [sk_col, "modified_date"]]
    records_to_insert = records_to_insert.drop(columns=cols_to_drop)

    # Seta chaves de controle da dimensão
    records_to_insert["effective_date"] = pd.Timestamp.now().date()
    records_to_insert["is_current"] = True

    affected = 0
    schema, table = table_name.split(".")

    with dw_engine.begin() as conn:
        # Bulk Update para invalidar os registros antigos
        if keys_to_expire:
            update_stmt = text(f"""
                UPDATE {table_name}
                SET is_current = FALSE, end_date = CURRENT_DATE
                WHERE {sk_col} = ANY(:keys)
            """)
            conn.execute(update_stmt, {"keys": keys_to_expire})
            affected += len(keys_to_expire)

        # Bulk Insert das versões novas via Pandas .to_sql iterando sobre a engine
        if not records_to_insert.empty:
            records_to_insert.to_sql(
                name=table,
                schema=schema,
                con=conn,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=2000
            )
            affected += len(records_to_insert)

    return affected


def load_current_dimension(dw_engine, df: pd.DataFrame, table: str, key_column: str,
                           columns: list[str], has_current: bool = True) -> int:
    """Insere ou atualiza dimensões menores em lote usando execute_values (s/ SCD2)."""
    if df.empty:
        return 0

    update_cols = [c for c in columns if c != key_column]
    assignments = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
    conflict = f"({key_column})" + (" WHERE is_current = TRUE" if has_current else "")

    sql = f"""
        INSERT INTO {table} ({", ".join(columns)}) VALUES %s
        ON CONFLICT {conflict} DO UPDATE SET {assignments}
    """

    # Extrai as tuplas no formato exato da cláusula INSERT
    df_subset = df[columns]
    records = [tuple(clean_value(x) for x in row) for row in df_subset.itertuples(index=False)]

    raw_conn = dw_engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            execute_values(cur, sql, records, page_size=2000)
        raw_conn.commit()
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()

    return len(df)


# ---------------------------------------------------------------------------
# EXTRAÇÃO E CARGA (DIMENSÕES)
# ---------------------------------------------------------------------------

def extract_products(src_engine, watermark):
    query = text("""
        SELECT
            p.ProductID          AS product_id,
            p.Name               AS product_name,
            p.ProductNumber       AS product_number,
            p.Color              AS color,
            p.Size               AS size,
            p.Weight              AS weight,
            p.ListPrice           AS list_price,
            p.StandardCost         AS standard_cost,
            CASE WHEN p.DiscontinuedDate IS NOT NULL THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END AS is_discontinued,
            sc.Name              AS subcategory_name,
            c.Name               AS category_name,
            pm.Name              AS model_name,
            p.ModifiedDate         AS modified_date
        FROM Production.Product p
        LEFT JOIN Production.ProductSubcategory sc ON sc.ProductSubcategoryID = p.ProductSubcategoryID
        LEFT JOIN Production.ProductCategory c ON c.ProductCategoryID = sc.ProductCategoryID
        LEFT JOIN Production.ProductModel pm ON pm.ProductModelID = p.ProductModelID
        WHERE p.ModifiedDate > :wm
    """)
    return pd.read_sql(query, src_engine, params={"wm": watermark})


def load_dim_product_scd2(dw_engine, df: pd.DataFrame) -> int:
    hash_cols = ["product_name", "product_number", "color", "size", "weight",
                 "list_price", "standard_cost", "subcategory_name",
                 "category_name", "model_name", "is_discontinued"]
    return load_scd2_bulk(dw_engine, df, "dw.dim_product", "product_id", "product_key", hash_cols)


def extract_customers(src_engine, watermark):
    query = text("""
        SELECT
            c.CustomerID       AS customer_id,
            CASE WHEN c.StoreID IS NOT NULL THEN 'Store' ELSE 'Individual' END AS customer_type,
            COALESCE(p.FirstName + ' ' + p.LastName, s.Name) AS full_name,
            ea.EmailAddress      AS email,
            ph.PhoneNumber       AS phone,
            s.Name            AS store_name,
            a.City            AS city,
            sp.Name            AS state_province,
            cr.Name            AS country_region,
            a.PostalCode        AS postal_code,
            c.ModifiedDate       AS modified_date
        FROM Sales.Customer c
        LEFT JOIN Person.Person p ON p.BusinessEntityID = c.PersonID
        LEFT JOIN Sales.Store s ON s.BusinessEntityID = c.StoreID
        OUTER APPLY (SELECT TOP (1) EmailAddress FROM Person.EmailAddress WHERE BusinessEntityID = c.PersonID ORDER BY EmailAddressID) ea
        OUTER APPLY (SELECT TOP (1) PhoneNumber FROM Person.PersonPhone WHERE BusinessEntityID = c.PersonID ORDER BY PhoneNumberTypeID) ph
        OUTER APPLY (
            SELECT TOP (1) a.City, a.PostalCode, a.StateProvinceID
            FROM Person.BusinessEntityAddress bea
            JOIN Person.Address a ON a.AddressID = bea.AddressID
            WHERE bea.BusinessEntityID = c.PersonID
            ORDER BY bea.AddressTypeID, bea.AddressID
        ) a
        LEFT JOIN Person.StateProvince sp ON sp.StateProvinceID = a.StateProvinceID
        LEFT JOIN Person.CountryRegion cr ON cr.CountryRegionCode = sp.CountryRegionCode
        WHERE c.ModifiedDate > :wm
    """)
    return pd.read_sql(query, src_engine, params={"wm": watermark})


def load_dim_customer_scd2(dw_engine, df: pd.DataFrame) -> int:
    hash_cols = ["customer_type", "full_name", "email", "phone", "store_name",
                 "city", "state_province", "country_region", "postal_code"]
    return load_scd2_bulk(dw_engine, df, "dw.dim_customer", "customer_id", "customer_key", hash_cols)


def extract_salespeople(src_engine, watermark):
    return pd.read_sql(text("""
        SELECT sp.BusinessEntityID AS salesperson_id,
               CONCAT(p.FirstName, ' ', p.LastName) AS full_name,
               e.JobTitle AS job_title, sp.SalesQuota AS sales_quota,
               sp.CommissionPct AS commission_pct, sp.ModifiedDate AS modified_date
        FROM Sales.SalesPerson sp
        JOIN Person.Person p ON p.BusinessEntityID = sp.BusinessEntityID
        JOIN HumanResources.Employee e ON e.BusinessEntityID = sp.BusinessEntityID
        WHERE sp.ModifiedDate > :wm
    """), src_engine, params={"wm": watermark})


def load_dim_salesperson_scd2(dw_engine, df: pd.DataFrame) -> int:
    hash_cols = ["full_name", "job_title", "sales_quota", "commission_pct"]
    return load_scd2_bulk(dw_engine, df, "dw.dim_salesperson", "salesperson_id", "salesperson_key", hash_cols)


def extract_territories(src_engine, watermark):
    return pd.read_sql(text("""
        SELECT TerritoryID AS territory_id, Name AS territory_name,
               CountryRegionCode AS country_region_code, [Group] AS territory_group,
               ModifiedDate AS modified_date
        FROM Sales.SalesTerritory
        WHERE ModifiedDate > :wm
    """), src_engine, params={"wm": watermark})


def load_dim_territory(dw_engine, df: pd.DataFrame) -> int:
    return load_current_dimension(dw_engine, df, "dw.dim_territory", "territory_id",
                                  ["territory_id", "territory_name", "country_region_code", "territory_group"])


def extract_promotions(src_engine, watermark):
    return pd.read_sql(text("""
        SELECT SpecialOfferID AS special_offer_id, Description AS description,
               DiscountPct AS discount_pct, Type AS offer_type, Category AS category,
               StartDate AS start_date, EndDate AS end_date, ModifiedDate AS modified_date
        FROM Sales.SpecialOffer
        WHERE ModifiedDate > :wm
    """), src_engine, params={"wm": watermark})


def load_dim_promotion(dw_engine, df: pd.DataFrame) -> int:
    return load_current_dimension(dw_engine, df, "dw.dim_promotion", "special_offer_id",
                                  ["special_offer_id", "description", "discount_pct", "offer_type", "category", "start_date", "end_date"])


def extract_ship_methods(src_engine, watermark):
    return pd.read_sql(text("""
        SELECT ShipMethodID AS ship_method_id, Name AS method_name,
               ShipBase AS ship_base, ShipRate AS ship_rate, ModifiedDate AS modified_date
        FROM Purchasing.ShipMethod
        WHERE ModifiedDate > :wm
    """), src_engine, params={"wm": watermark})


def load_dim_ship_method(dw_engine, df: pd.DataFrame) -> int:
    return load_current_dimension(dw_engine, df, "dw.dim_ship_method", "ship_method_id",
                                  ["ship_method_id", "method_name", "ship_base", "ship_rate"], has_current=False)


# ---------------------------------------------------------------------------
# FATO VENDAS (upsert idempotente em lote)
# ---------------------------------------------------------------------------

def extract_sales(src_engine, watermark):
    query = text("""
        SELECT
            soh.SalesOrderID     AS src_sales_order_id,
            sod.SalesOrderDetailID  AS src_sales_order_detail_id,
            soh.SalesOrderNumber   AS sales_order_number,
            ROW_NUMBER() OVER (PARTITION BY sod.SalesOrderID ORDER BY sod.SalesOrderDetailID) AS sales_order_line_number,
            soh.OrderDate       AS order_date,
            soh.DueDate         AS due_date,
            soh.ShipDate        AS ship_date,
            soh.CustomerID       AS customer_id,
            sod.ProductID       AS product_id,
            soh.SalesPersonID     AS salesperson_id,
            soh.TerritoryID      AS territory_id,
            sod.SpecialOfferID    AS special_offer_id,
            soh.ShipMethodID     AS ship_method_id,
            sod.OrderQty        AS order_qty,
            sod.UnitPrice       AS unit_price,
            sod.UnitPriceDiscount   AS unit_price_discount,
            sod.LineTotal       AS line_total,
            COALESCE(soh.TaxAmt * (sod.LineTotal / NULLIF(soh.SubTotal, 0)), 0)  AS tax_amt,
            COALESCE(soh.Freight * (sod.LineTotal / NULLIF(soh.SubTotal, 0)), 0) AS freight,
            p.StandardCost       AS standard_cost,
            CASE WHEN soh.ModifiedDate >= sod.ModifiedDate THEN soh.ModifiedDate ELSE sod.ModifiedDate END AS modified_date
        FROM Sales.SalesOrderHeader soh
        JOIN Sales.SalesOrderDetail sod ON sod.SalesOrderID = soh.SalesOrderID
        JOIN Production.Product p ON p.ProductID = sod.ProductID
        WHERE soh.ModifiedDate > :wm OR sod.ModifiedDate > :wm
    """)
    return pd.read_sql(query, src_engine, params={"wm": watermark})


DIMENSION_LOOKUP = {
    "dw.dim_customer": ("customer_id", "customer_key", True),
    "dw.dim_product": ("product_id", "product_key", True),
    "dw.dim_salesperson": ("salesperson_id", "salesperson_key", True),
    "dw.dim_territory": ("territory_id", "territory_key", True),
    "dw.dim_promotion": ("special_offer_id", "promotion_key", True),
    "dw.dim_ship_method": ("ship_method_id", "ship_method_key", False),
}


def load_dimension_maps(dw_engine) -> dict:
    maps = {}
    with dw_engine.connect() as conn:
        for table, (bk_col, sk_col, has_current) in DIMENSION_LOOKUP.items():
            current_filter = " WHERE is_current = TRUE" if has_current else ""
            rows = conn.execute(text(f"SELECT {bk_col}, {sk_col} FROM {table}{current_filter}")).fetchall()
            maps[table] = {r[0]: r[1] for r in rows}
    return maps


FACT_INSERT_COLUMNS = [
    "date_order_key", "date_due_key", "date_ship_key", "customer_key", "product_key",
    "salesperson_key", "territory_key", "promotion_key", "ship_method_key",
    "sales_order_number", "sales_order_line_number",
    "order_qty", "unit_price", "unit_price_discount", "line_total", "tax_amt", "freight",
    "standard_cost", "total_product_cost", "gross_profit",
    "src_sales_order_id", "src_sales_order_detail_id", "src_modified_date", "dw_batch_id",
]

FACT_UPSERT_SQL = f"""
    INSERT INTO dw.fact_sales ({", ".join(FACT_INSERT_COLUMNS)})
    VALUES %s
    ON CONFLICT (src_sales_order_id, src_sales_order_detail_id) DO UPDATE SET
        date_order_key = EXCLUDED.date_order_key,
        date_due_key = EXCLUDED.date_due_key,
        date_ship_key = EXCLUDED.date_ship_key,
        customer_key = EXCLUDED.customer_key,
        product_key = EXCLUDED.product_key,
        salesperson_key = EXCLUDED.salesperson_key,
        territory_key = EXCLUDED.territory_key,
        promotion_key = EXCLUDED.promotion_key,
        ship_method_key = EXCLUDED.ship_method_key,
        order_qty = EXCLUDED.order_qty,
        unit_price = EXCLUDED.unit_price,
        unit_price_discount = EXCLUDED.unit_price_discount,
        line_total = EXCLUDED.line_total,
        tax_amt = EXCLUDED.tax_amt,
        freight = EXCLUDED.freight,
        standard_cost = EXCLUDED.standard_cost,
        total_product_cost = EXCLUDED.total_product_cost,
        gross_profit = EXCLUDED.gross_profit,
        src_modified_date = EXCLUDED.src_modified_date,
        dw_batch_id = EXCLUDED.dw_batch_id,
        dw_load_date = now()
"""

def load_fact_sales(dw_engine, df: pd.DataFrame, batch_id: int) -> int:
    if df.empty:
        return 0

    df["date_order_key"] = pd.to_datetime(df.order_date).dt.strftime("%Y%m%d").astype(int)
    df["date_due_key"] = pd.to_datetime(df.due_date).dt.strftime("%Y%m%d").astype(int)
    df["date_ship_key"] = pd.to_datetime(df.ship_date).dt.strftime("%Y%m%d").astype("Int64")
    df["total_product_cost"] = df.standard_cost * df.order_qty
    df["gross_profit"] = df.line_total - df.total_product_cost

    dim_maps = load_dimension_maps(dw_engine)
    df["customer_key"] = df["customer_id"].astype("Int64").map(dim_maps["dw.dim_customer"]).astype("Int64")
    df["product_key"] = df["product_id"].astype("Int64").map(dim_maps["dw.dim_product"]).astype("Int64")
    df["salesperson_key"] = df["salesperson_id"].astype("Int64").map(dim_maps["dw.dim_salesperson"]).astype("Int64")
    df["territory_key"] = df["territory_id"].astype("Int64").map(dim_maps["dw.dim_territory"]).astype("Int64")
    df["promotion_key"] = df["special_offer_id"].astype("Int64").map(dim_maps["dw.dim_promotion"]).astype("Int64")
    df["ship_method_key"] = df["ship_method_id"].astype("Int64").map(dim_maps["dw.dim_ship_method"]).astype("Int64")

    missing = df["customer_key"].isna() | df["product_key"].isna()
    if missing.any():
        log.warning("%d registros ignorados: dimensão de cliente/produto ainda não carregada. "
                    "Reprocessar após carga das dimensões.", int(missing.sum()))
    df = df.loc[~missing]
    if df.empty:
        return 0

    records = [
        tuple(clean_value(v) for v in row) + (batch_id,)
        for row in df.rename(columns={"modified_date": "src_modified_date"})[FACT_INSERT_COLUMNS[:-1]].itertuples(index=False)
    ]

    raw_conn = dw_engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            execute_values(cur, FACT_UPSERT_SQL, records, page_size=2000)
        raw_conn.commit()
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()

    return len(records)


# ---------------------------------------------------------------------------
# ORQUESTRAÇÃO
# ---------------------------------------------------------------------------

def run_step(dw_engine, table_name, extract_fn, load_fn, src_engine, force_full=False):
    started_at = datetime.now()
    watermark = datetime(1900, 1, 1) if force_full else get_watermark(dw_engine, table_name)
    log.info("[%s] watermark atual: %s", table_name, watermark)

    df = extract_fn(src_engine, watermark)
    log.info("[%s] registros extraídos: %d", table_name, len(df))

    try:
        batch_id = get_next_batch_id(dw_engine) if table_name == "Sales.SalesOrderHeader_Detail" else 0
        affected = load_fn(dw_engine, df) if table_name != "Sales.SalesOrderHeader_Detail" \
            else load_fn(dw_engine, df, batch_id)
        new_watermark = df.modified_date.max() if not df.empty else watermark
        set_watermark(dw_engine, table_name, new_watermark, batch_id, "SUCCESS")
        log_batch(dw_engine, table_name, started_at, datetime.now(), len(df), affected, 0, "SUCCESS")
        log.info("[%s] carga concluída. Linhas afetadas: %d. Novo watermark: %s",
                  table_name, affected, new_watermark)
    except Exception as exc:
        log_batch(dw_engine, table_name, started_at, datetime.now(), len(df), 0, 0, "ERROR", str(exc))
        log.exception("[%s] falha no ETL", table_name)
        raise


def get_next_batch_id(dw_engine) -> int:
    with dw_engine.connect() as conn:
        return conn.execute(text("SELECT COALESCE(MAX(batch_id),0)+1 FROM dw.etl_batch_log")).scalar()


def main():
    parser = argparse.ArgumentParser(description="ETL incremental AdventureWorks -> DW")
    parser.add_argument("--full", action="store_true", help="força carga completa (ignora watermark)")
    args = parser.parse_args()

    src_engine, dw_engine = get_engines()

    run_step(dw_engine, "Production.Product", extract_products, load_dim_product_scd2, src_engine, args.full)
    run_step(dw_engine, "Sales.Customer", extract_customers, load_dim_customer_scd2, src_engine, args.full)
    run_step(dw_engine, "Sales.SalesPerson", extract_salespeople, load_dim_salesperson_scd2, src_engine, args.full)
    run_step(dw_engine, "Sales.SalesTerritory", extract_territories, load_dim_territory, src_engine, args.full)
    run_step(dw_engine, "Sales.SpecialOffer", extract_promotions, load_dim_promotion, src_engine, args.full)
    run_step(dw_engine, "Purchasing.ShipMethod", extract_ship_methods, load_dim_ship_method, src_engine, args.full)
    run_step(dw_engine, "Sales.SalesOrderHeader_Detail", extract_sales, load_fact_sales, src_engine, args.full)

    log.info("ETL incremental finalizado com sucesso.")


if __name__ == "__main__":
    main()