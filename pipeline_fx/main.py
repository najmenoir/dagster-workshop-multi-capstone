import pandas as pd
from dagster import Definitions, ScheduleDefinition, asset, define_asset_job

import db
import source


@asset
def raw_exchange_rates() -> pd.DataFrame:
    payload = source.fetch_latest_rates(base="USD")
    rows = [
        {"base_currency": "USD", "quote_currency": currency, "rate": rate}
        for currency, rate in payload["rates"].items()
    ]
    return pd.DataFrame(rows)


@asset
def exchange_rates_table(raw_exchange_rates: pd.DataFrame) -> int:
    return db.load_table(raw_exchange_rates, "exchange_rates")


# TODO(exercise-2): add an `orders_in_eur` asset that reads the `orders` and
# `products` tables written by pipeline_products, joins them with
# exchange_rates_table, and converts order totals to EUR — see
# docs/exercises.md. This is a cross-container exercise: pipeline_fx and
# pipeline_products both write to the same warehouse Postgres, so this asset
# can just read those tables directly with the Warehouse engine.
@asset
def orders_in_eur() -> pd.DataFrame:
    engine = db.get_engine()

    orders = pd.read_sql("SELECT * FROM orders", engine)
    products = pd.read_sql("SELECT * FROM products", engine)
    exchange_rates = pd.read_sql("SELECT * FROM exchange_rates", engine)

    eur_rate = exchange_rates.loc[
        exchange_rates["quote_currency"] == "EUR", "rate"
    ].iloc[0]

    merged = orders.merge(products, on="product_id")

    merged["total_usd"] = merged["quantity"] * merged["price"]
    merged["total_eur"] = merged["total_usd"] * eur_rate

    return merged[
        [
            "order_id",
            "customer_id",
            "product_id",
            "name",
            "quantity",
            "total_usd",
            "total_eur",
        ]
    ]

refresh_fx_job = define_asset_job(name="refresh_fx_job")

refresh_fx_daily = ScheduleDefinition(
    name="refresh_fx_daily",
    job=refresh_fx_job,
    cron_schedule="0 6 * * *",
)

defs = Definitions(
    assets=[raw_exchange_rates,exchange_rates_table,orders_in_eur,],
    jobs=[refresh_fx_job],
    schedules=[refresh_fx_daily],
)
