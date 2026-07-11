"""
Live dashboard for the real-time e-commerce streaming pipeline.

Polls Postgres tables that Spark Structured Streaming keeps updated
(revenue_by_minute, activity_by_category, raw_events) and renders
auto-refreshing charts.
"""

import os
import time

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine

PG_HOST = os.environ.get("POSTGRES_HOST", "localhost")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "ecommerce")
PG_USER = os.environ.get("POSTGRES_USER", "analytics")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "analytics")

ENGINE = create_engine(
    f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
)

st.set_page_config(page_title="Real-Time E-Commerce Pipeline", layout="wide")
st.title("🛒 Real-Time E-Commerce Streaming Pipeline")
st.caption("Kafka -> Spark Structured Streaming -> Postgres -> Streamlit (auto-refreshes every 10s)")


def load_df(query: str) -> pd.DataFrame:
    try:
        return pd.read_sql(query, ENGINE)
    except Exception as e:
        st.warning(f"Query failed (pipeline may still be warming up): {e}")
        return pd.DataFrame()


placeholder = st.empty()

while True:
    with placeholder.container():
        revenue_df = load_df(
            "SELECT window_start, total_orders, total_revenue "
            "FROM revenue_by_minute ORDER BY window_start DESC LIMIT 30"
        )
        category_df = load_df(
            "SELECT category, event_type, SUM(event_count) AS event_count "
            "FROM activity_by_category "
            "WHERE window_start > now() - interval '15 minutes' "
            "GROUP BY category, event_type"
        )
        totals_df = load_df(
            "SELECT COUNT(*) FILTER (WHERE event_type = 'order_placed') AS total_orders, "
            "COALESCE(SUM(price * quantity) FILTER (WHERE event_type = 'order_placed'), 0) AS total_revenue, "
            "COUNT(*) FILTER (WHERE event_type = 'product_clicked') AS total_clicks "
            "FROM raw_events"
        )

        col1, col2, col3 = st.columns(3)
        if not totals_df.empty:
            col1.metric("Total Orders", int(totals_df["total_orders"][0]))
            col2.metric("Total Revenue", f"${float(totals_df['total_revenue'][0]):,.2f}")
            col3.metric("Total Clicks", int(totals_df["total_clicks"][0]))

        st.subheader("Revenue per minute (last 30 windows)")
        if not revenue_df.empty:
            revenue_df = revenue_df.sort_values("window_start")
            fig = px.line(
                revenue_df, x="window_start", y="total_revenue",
                markers=True, labels={"window_start": "Window", "total_revenue": "Revenue ($)"},
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Waiting for the first aggregated windows to arrive...")

        st.subheader("Activity by category (last 15 minutes)")
        if not category_df.empty:
            fig2 = px.bar(
                category_df, x="category", y="event_count", color="event_type",
                barmode="group",
            )
            st.plotly_chart(fig2, use_container_width=True)
        else:
            st.info("No category activity yet.")

    time.sleep(10)
