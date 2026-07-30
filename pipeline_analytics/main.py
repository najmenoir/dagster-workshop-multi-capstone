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


def build_cross_pipeline_order_analytics(
    orders: pd.DataFrame,
    products: pd.DataFrame,
    exchange_rates: pd.DataFrame,
    predictions: pd.DataFrame,
) -> pd.DataFrame:
    """
    Menggabungkan data dari pipeline products, FX, dan ML.

    Hasil akhirnya terdiri dari satu baris untuk setiap order.
    """

    # Mengambil kurs USD ke EUR.
    eur_rates = exchange_rates.loc[
        (exchange_rates["base_currency"] == "USD")
        & (exchange_rates["quote_currency"] == "EUR"),
        "rate",
    ]

    # Harus terdapat tepat satu kurs USD-EUR.
    if len(eur_rates) != 1:
        raise ValueError(
            "Expected exactly one USD-to-EUR exchange rate"
        )

    eur_rate = float(eur_rates.iloc[0])

    # Menggabungkan order dengan harga produk.
    order_lines = orders.merge(
        products[
            [
                "product_id",
                "price",
            ]
        ],
        on="product_id",
        how="inner",
    )

    # Menghitung nilai setiap baris order.
    order_lines["line_total_usd"] = (
        order_lines["quantity"]
        * order_lines["price"]
    )

    # Membuat total per order.
    order_totals = (
        order_lines.groupby(
            [
                "order_id",
                "customer_id",
                "order_date",
            ],
            as_index=False,
        )
        .agg(
            total_quantity=(
                "quantity",
                "sum",
            ),
            order_total_usd=(
                "line_total_usd",
                "sum",
            ),
        )
        .sort_values("order_id")
    )

    # Menambahkan kurs dan nilai dalam EUR.
    order_totals["eur_rate"] = eur_rate

    order_totals["order_total_eur"] = (
        order_totals["order_total_usd"]
        * eur_rate
    )

    # Data prediksi pipeline ML masih dapat memiliki beberapa
    # baris untuk order yang sama karena prediksi dibuat per item.
    # Karena itu, prediksi diagregasi berdasarkan order_id.
    order_predictions = (
        predictions.groupby(
            "order_id",
            as_index=False,
        )
        .agg(
            predicted_high_value=(
                "predicted_label",
                "max",
            ),
            actual_high_value=(
                "actual_label",
                "max",
            ),
            average_high_value_probability=(
                "probability",
                "mean",
            ),
        )
    )

    # Menggabungkan total order dengan hasil model machine learning.
    result = order_totals.merge(
        order_predictions,
        on="order_id",
        how="left",
    )

    return result.reset_index(drop=True)


def build_daily_order_analytics(
    order_analytics: pd.DataFrame,
) -> pd.DataFrame:
    """
    Membuat laporan ringkasan transaksi berdasarkan tanggal.
    """

    working = order_analytics.copy()

    # Memastikan format tanggal konsisten.
    working["order_date"] = (
        pd.to_datetime(working["order_date"])
        .dt.strftime("%Y-%m-%d")
    )

    # Bernilai 1 ketika prediksi benar dan 0 ketika salah.
    working["prediction_correct"] = (
        working["predicted_high_value"]
        == working["actual_high_value"]
    ).astype(float)

    # Membuat ringkasan harian.
    daily = (
        working.groupby(
            "order_date",
            as_index=False,
        )
        .agg(
            order_count=(
                "order_id",
                "nunique",
            ),
            customer_count=(
                "customer_id",
                "nunique",
            ),
            units_sold=(
                "total_quantity",
                "sum",
            ),
            total_value_usd=(
                "order_total_usd",
                "sum",
            ),
            total_value_eur=(
                "order_total_eur",
                "sum",
            ),
            predicted_high_value_orders=(
                "predicted_high_value",
                "sum",
            ),
            actual_high_value_orders=(
                "actual_high_value",
                "sum",
            ),
            average_high_value_probability=(
                "average_high_value_probability",
                "mean",
            ),
            prediction_accuracy=(
                "prediction_correct",
                "mean",
            ),
        )
        .sort_values("order_date")
        .reset_index(drop=True)
    )

    return daily


@asset
def cross_pipeline_order_analytics() -> pd.DataFrame:
    """
    Asset pertama Track B.

    Membaca hasil dari ketiga pipeline sebelumnya melalui
    shared PostgreSQL warehouse.
    """

    orders = db.read_table("orders")
    products = db.read_table("products")
    exchange_rates = db.read_table("exchange_rates")
    predictions = db.read_table(
        "order_value_predictions"
    )

    return build_cross_pipeline_order_analytics(
        orders=orders,
        products=products,
        exchange_rates=exchange_rates,
        predictions=predictions,
    )


@asset_check(asset=cross_pipeline_order_analytics)
def analytics_data_quality_check(
    cross_pipeline_order_analytics: pd.DataFrame,
) -> AssetCheckResult:
    """
    Memeriksa kualitas data sebelum laporan harian disimpan.

    Pemeriksaan:
    1. Tidak ada hasil prediksi yang kosong.
    2. Nilai order dalam EUR harus positif.
    3. Setiap order_id harus unik.
    """

    prediction_columns = [
        "predicted_high_value",
        "actual_high_value",
        "average_high_value_probability",
    ]

    missing_prediction_count = int(
        cross_pipeline_order_analytics[
            prediction_columns
        ]
        .isna()
        .any(axis=1)
        .sum()
    )

    non_positive_total_count = int(
        (
            cross_pipeline_order_analytics[
                "order_total_eur"
            ]
            <= 0
        ).sum()
    )

    duplicate_order_count = int(
        cross_pipeline_order_analytics[
            "order_id"
        ]
        .duplicated()
        .sum()
    )

    passed = (
        missing_prediction_count == 0
        and non_positive_total_count == 0
        and duplicate_order_count == 0
    )

    return AssetCheckResult(
        passed=passed,
        metadata={
            "missing_prediction_count": (
                missing_prediction_count
            ),
            "non_positive_total_count": (
                non_positive_total_count
            ),
            "duplicate_order_count": (
                duplicate_order_count
            ),
            "row_count": len(
                cross_pipeline_order_analytics
            ),
        },
    )


@asset
def daily_order_analytics_table(
    cross_pipeline_order_analytics: pd.DataFrame,
) -> int:
    """
    Asset kedua Track B.

    Mengubah data order-level menjadi ringkasan harian,
    kemudian menyimpannya ke tabel daily_order_analytics.
    """

    daily_summary = build_daily_order_analytics(
        cross_pipeline_order_analytics
    )

    return db.load_table(
        daily_summary,
        "daily_order_analytics",
    )


# Membuat job untuk seluruh asset pipeline analytics.
refresh_analytics_job = define_asset_job(
    name="refresh_analytics_job"
)


# Pipeline analytics berjalan setiap hari pukul 07.00.
# Pipeline upstream dijadwalkan sekitar pukul 06.00.
refresh_analytics_daily = ScheduleDefinition(
    name="refresh_analytics_daily",
    job=refresh_analytics_job,
    cron_schedule="0 7 * * *",
)


defs = Definitions(
    assets=[
        cross_pipeline_order_analytics,
        daily_order_analytics_table,
    ],
    asset_checks=[
        analytics_data_quality_check,
    ],
    jobs=[
        refresh_analytics_job,
    ],
    schedules=[
        refresh_analytics_daily,
    ],
)