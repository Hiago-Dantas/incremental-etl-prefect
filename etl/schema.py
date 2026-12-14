"""Table definitions shared by the source (an ERP-like OLTP) and the data warehouse."""
from sqlalchemy import Column, DateTime, Integer, MetaData, Numeric, String, Table

source_meta = MetaData()
dw_meta = MetaData()


def _receivable_columns():
    return [
        Column("id", Integer, primary_key=True),
        Column("branch_id", Integer, nullable=False),
        Column("customer_id", Integer, nullable=False),
        Column("due_date", DateTime, nullable=False),
        Column("amount", Numeric(14, 2), nullable=False),
        Column("balance", Numeric(14, 2), nullable=False),
        Column("status", String(10), nullable=False),
        Column("updated_at", DateTime, nullable=False, index=True),
    ]


source_receivables = Table("receivables", source_meta, *_receivable_columns())

dw_receivables = Table("fact_receivables", dw_meta, *_receivable_columns(), Column("loaded_at", DateTime))

etl_control = Table(
    "etl_control",
    dw_meta,
    Column("table_name", String(100), primary_key=True),
    Column("watermark", DateTime, nullable=False),
    Column("last_run_at", DateTime),
    Column("last_rows", Integer),
)
