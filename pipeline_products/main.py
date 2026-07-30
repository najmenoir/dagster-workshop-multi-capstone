import pandas as pd
from dagster import (
    AssetCheckResult,
    Definitions,
    ScheduleDefinition,
    asset,
    asset_check,
    define_asset_job,
)

import db
import source


@asset
def raw_products() -> pd.DataFrame:
    products = source.fetch_products()

    return (
        pd.DataFrame(products)[
            ["id", "title", "category", "price"]
        ]
        .rename(
            columns={
                "id": "product_id",
                "title": "name",
            }
        )
    )


@asset
def raw_orders() -> pd.DataFrame:
    carts = source.fetch_carts()
    rows = []

    for cart in carts:
        for item in cart["products"]:
            rows.append(
                {
                    "order_id": cart["id"],
                    "customer_id": cart["userId"],
                    "product_id": item["productId"],
                    "quantity": item["quantity"],
                    "order_date": cart["date"],
                }
            )

    return pd.DataFrame(rows)


@asset
def products_table(
    raw_products: pd.DataFrame,
) -> int:
    return db.load_table(
        raw_products,
        "products",
    )


@asset
def orders_table(
    raw_orders: pd.DataFrame,
) -> int:
    return db.load_table(
        raw_orders,
        "orders",
    )


@asset
def top_selling_products(
    raw_orders: pd.DataFrame,
    raw_products: pd.DataFrame,
) -> pd.DataFrame:
    """
    Menggabungkan order dan produk, lalu menghitung
    lima produk dengan jumlah penjualan tertinggi.
    """

    merged = raw_orders.merge(
        raw_products,
        on="product_id",
        how="inner",
    )

    top_products = (
        merged.groupby(
            [
                "product_id",
                "name",
            ],
            as_index=False,
        )
        .agg(
            total_quantity=(
                "quantity",
                "sum",
            )
        )
        .sort_values(
            "total_quantity",
            ascending=False,
        )
        .head(5)
        .reset_index(drop=True)
    )

    return top_products


@asset_check(asset=raw_orders)
def raw_orders_quantity_check(
    raw_orders: pd.DataFrame,
) -> AssetCheckResult:
    """
    Memastikan semua quantity lebih besar dari nol.
    """

    invalid_quantity_count = int(
        (raw_orders["quantity"] <= 0).sum()
    )

    passed = bool(
        invalid_quantity_count == 0
    )

    return AssetCheckResult(
        passed=passed,
        description=(
            "All order quantities must be greater than zero."
        ),
        metadata={
            "invalid_quantity_count": invalid_quantity_count,
            "row_count": int(len(raw_orders)),
        },
    )


refresh_products_job = define_asset_job(
    name="refresh_products_job"
)


refresh_products_daily = ScheduleDefinition(
    name="refresh_products_daily",
    job=refresh_products_job,
    cron_schedule="0 6 * * *",
)


defs = Definitions(
    assets=[
        raw_products,
        raw_orders,
        products_table,
        orders_table,
        top_selling_products,
    ],
    asset_checks=[
        raw_orders_quantity_check,
    ],
    jobs=[
        refresh_products_job,
    ],
    schedules=[
        refresh_products_daily,
    ],
)