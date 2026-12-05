
import sqlite3
import pandas as pd
import streamlit as st

from streamlit_autorefresh import st_autorefresh


# =====================================
# PAGE CONFIGURATION
# =====================================

st.set_page_config(
    page_title="Stock Market Analytics",
    page_icon="📈",
    layout="wide"
)

st.title("📈 Real-Time Stock Market Analytics")

st.caption(
    "Live market events powered by Apache Kafka"
)


# =====================================
# AUTO REFRESH
# =====================================

st_autorefresh(
    interval=2000,
    key="stock_refresh"
)


# =====================================
# DATABASE CONNECTION
# =====================================

def load_data():

    conn = sqlite3.connect("stock_market.db")

    query = """
        SELECT *
        FROM stock_trades
        ORDER BY timestamp DESC
        LIMIT 2000
    """

    df = pd.read_sql_query(query, conn)

    conn.close()

    return df


df = load_data()


# =====================================
# EMPTY STATE
# =====================================

if df.empty:

    st.warning(
        "No stock events received yet. "
        "Start the Kafka producer and consumer."
    )

    st.stop()


# =====================================
# LATEST STOCK PRICES
# =====================================

latest = (
    df.sort_values("timestamp")
      .groupby("symbol")
      .tail(1)
      .sort_values("symbol")
)


st.subheader("Latest Stock Prices")

columns = st.columns(len(latest))

for column, (_, stock) in zip(
    columns,
    latest.iterrows()
):

    with column:

        st.metric(
            label=stock["symbol"],
            value=f"${stock['price']:,.2f}"
        )


# =====================================
# MARKET STATISTICS
# =====================================

st.divider()

col1, col2, col3 = st.columns(3)

col1.metric(
    "Total Trade Events",
    f"{len(df):,}"
)

col2.metric(
    "Unique Stocks",
    df["symbol"].nunique()
)

col3.metric(
    "Total Reported Volume",
    f"{df['volume'].sum():,.0f}"
)


# =====================================
# PRICE CHART
# =====================================

# st.divider()

# st.subheader("Stock Price Movement")

# selected_symbol = st.selectbox(
#     "Select Stock",
#     sorted(df["symbol"].unique())
# )


# stock_df = df[
#     df["symbol"] == selected_symbol
# ].copy()

# stock_df = stock_df.sort_values("timestamp")

# stock_df["time"] = pd.to_datetime(
#     stock_df["timestamp"],
#     unit="ms",
#     utc=True
# )

# chart_data = stock_df.set_index("time")[
#     ["price"]
# ]

# st.line_chart(
#     chart_data,
#     y="price",
#     use_container_width=True
# )


# =====================================
# IMPROVED STOCK PRICE CHART
# =====================================

import altair as alt

st.divider()

st.subheader("📈 Stock Price Movement")

selected_symbol = st.selectbox(
    "Select Stock",
    sorted(df["symbol"].unique())
)

# Filter selected stock
stock_df = df[
    df["symbol"] == selected_symbol
].copy()

# Sort records by timestamp
stock_df = stock_df.sort_values("timestamp")

# Convert timestamp to datetime
stock_df["time"] = pd.to_datetime(
    stock_df["timestamp"],
    unit="ms",
    utc=True
)

# Calculate dynamic Y-axis limits
min_price = stock_df["price"].min()
max_price = stock_df["price"].max()

price_range = max_price - min_price

margin = max(
    price_range * 0.20,
    abs(min_price) * 0.001,
    0.01
)

# Create interactive chart
chart = alt.Chart(stock_df).mark_line(
    point=alt.OverlayMarkDef(size=35),
    strokeWidth=2.5
).encode(

    x=alt.X(
        "time:T",
        title="Time",
        axis=alt.Axis(
            format="%H:%M:%S",
            labelAngle=-45
        )
    ),

    y=alt.Y(
        "price:Q",
        title="Stock Price ($)",
        scale=alt.Scale(
            domain=[
                min_price - margin,
                max_price + margin
            ],
            zero=False
        )
    ),

    tooltip=[
        alt.Tooltip("symbol:N", title="Stock"),
        alt.Tooltip("price:Q", title="Price", format=".2f"),
        alt.Tooltip("volume:Q", title="Volume"),
        alt.Tooltip("time:T", title="Time")
    ]

).properties(
    height=400,
    title=f"{selected_symbol} Live Price Movement"
).interactive()

st.altair_chart(
    chart,
    use_container_width=True
)


# =====================================
# LATEST TRADES
# =====================================

st.divider()

st.subheader("Latest Market Transactions")

display_df = df.sort_values(
    "timestamp",
    ascending=False
).head(20)

st.dataframe(
    display_df[
        [
            "symbol",
            "price",
            "volume",
            "event_time"
        ]
    ],
    use_container_width=True,
    hide_index=True
)
