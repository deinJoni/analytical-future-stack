import os
import time
from typing import Optional, Tuple

import pandas as pd
import psycopg2
import streamlit as st


st.set_page_config(page_title="Pools Dashboard", layout="wide")


def get_db_params() -> Tuple[str, int, str, str, str]:
    host = os.getenv("POSTGRES_HOST", "postgres-datawarehouse")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    dbname = os.getenv("POSTGRES_DB") or os.getenv("POSTGRES_DB_WAREHOUSE")
    user = os.getenv("POSTGRES_USER") or os.getenv("POSTGRES_USER_WAREHOUSE")
    password = os.getenv("POSTGRES_PASSWORD") or os.getenv("POSTGRES_PASSWORD_WAREHOUSE")
    return host, port, dbname, user, password


def _connect_once() -> psycopg2.extensions.connection:
    host, port, dbname, user, password = get_db_params()
    if not all([host, port, dbname, user, password]):
        raise RuntimeError(
            "Database connection env vars are not fully set. Expected POSTGRES_HOST/PORT/DB/USER/PASSWORD."
        )
    return psycopg2.connect(host=host, port=port, dbname=dbname, user=user, password=password)


def wait_for_db(max_wait_seconds: int = 30) -> Optional[str]:
    deadline = time.time() + max_wait_seconds
    last_error: Optional[str] = None
    while time.time() < deadline:
        try:
            with _connect_once() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    return None
        except Exception as e:  # noqa: BLE001
            last_error = str(e)
            time.sleep(1.0)
    return last_error


@st.cache_data(ttl=60)
def load_pools() -> pd.DataFrame:
    query = """
        SELECT
          pool_id,
          token0_symbol,
          token0_address,
          token1_symbol,
          token1_address,
          fee_tier,
          created_at
        FROM pools
        ORDER BY created_at NULLS LAST, pool_id
    """
    with _connect_once() as conn:
        df = pd.read_sql(query, conn)
    # Normalize dtypes
    if "created_at" in df.columns:
        df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce")
    if "fee_tier" in df.columns:
        df["fee_tier"] = pd.to_numeric(df["fee_tier"], errors="coerce")
    return df


def sidebar_filters(df: pd.DataFrame) -> dict:
    st.sidebar.header("Filters")

    # Token filter: build a unified token list from token0 and token1 symbols
    token_symbols = pd.unique(
        pd.concat([df["token0_symbol"].dropna(), df["token1_symbol"].dropna()], ignore_index=True)
    )
    token_symbols = sorted([t for t in token_symbols if str(t).strip() != ""])
    selected_tokens = st.sidebar.multiselect("Token symbols", options=token_symbols, default=[])

    # Fee tier filter
    fee_tiers = sorted(df["fee_tier"].dropna().unique().tolist()) if "fee_tier" in df else []
    selected_fee_tiers = st.sidebar.multiselect("Fee tiers", options=fee_tiers, default=[])

    # Date range filter
    min_date = pd.to_datetime(df["created_at"].min()) if df["created_at"].notna().any() else None
    max_date = pd.to_datetime(df["created_at"].max()) if df["created_at"].notna().any() else None
    date_range = None
    if min_date is not None and max_date is not None:
        date_range = st.sidebar.date_input(
            "Created at range",
            value=(min_date.date(), max_date.date()),
            min_value=min_date.date(),
            max_value=max_date.date(),
        )

    return {
        "tokens": selected_tokens,
        "fee_tiers": selected_fee_tiers,
        "date_range": date_range,
    }


def apply_filters(df: pd.DataFrame, filters: dict) -> pd.DataFrame:
    result = df.copy()

    tokens = filters.get("tokens") or []
    if tokens:
        token_mask = result["token0_symbol"].isin(tokens) | result["token1_symbol"].isin(tokens)
        result = result[token_mask]

    fee_tiers = filters.get("fee_tiers") or []
    if fee_tiers:
        result = result[result["fee_tier"].isin(fee_tiers)]

    date_range = filters.get("date_range")
    if date_range and len(date_range) == 2 and pd.api.types.is_datetime64_any_dtype(result["created_at"]):
        # Convert chosen dates to start-of-day and start-of-next-day, matching series timezone if present
        start_date = pd.to_datetime(date_range[0])
        end_date = pd.to_datetime(date_range[1])

        start_ts = pd.Timestamp.combine(start_date.date(), pd.Timestamp.min.time())
        end_ts_exclusive = pd.Timestamp.combine(end_date.date(), pd.Timestamp.min.time()) + pd.Timedelta(days=1)

        created_at_series = result["created_at"]
        tz = getattr(created_at_series.dtype, "tz", None)
        if tz is not None:
            if start_ts.tzinfo is None:
                start_ts = start_ts.tz_localize(tz)
            else:
                start_ts = start_ts.tz_convert(tz)
            if end_ts_exclusive.tzinfo is None:
                end_ts_exclusive = end_ts_exclusive.tz_localize(tz)
            else:
                end_ts_exclusive = end_ts_exclusive.tz_convert(tz)

        mask = (created_at_series >= start_ts) & (created_at_series < end_ts_exclusive)
        result = result[mask]

    return result


def render_kpis(df: pd.DataFrame) -> None:
    total_pools = len(df)
    unique_tokens = pd.unique(
        pd.concat([df["token0_symbol"].dropna(), df["token1_symbol"].dropna()], ignore_index=True)
    )
    num_unique_tokens = len([t for t in unique_tokens if str(t).strip() != ""])

    top_fee = (
        df["fee_tier"].value_counts().index[0]
        if "fee_tier" in df and df["fee_tier"].notna().any()
        else "—"
    )

    c1, c2, c3 = st.columns(3)
    c1.metric("Total pools", f"{total_pools:,}")
    c2.metric("Unique tokens", f"{num_unique_tokens:,}")
    c3.metric("Most common fee tier", f"{top_fee}")


def render_charts(df: pd.DataFrame) -> None:
    st.subheader("Fee tier distribution")
    if "fee_tier" in df and not df.empty:
        fee_counts = df["fee_tier"].value_counts().sort_index()
        st.bar_chart(fee_counts)
    else:
        st.info("No fee tier data available.")

    st.subheader("Top token pairs by count")
    if {"token0_symbol", "token1_symbol"}.issubset(df.columns) and not df.empty:
        pairs = (
            df.assign(pair=df["token0_symbol"].fillna("") + "/" + df["token1_symbol"].fillna(""))
              .groupby("pair")
              .size()
              .sort_values(ascending=False)
              .head(20)
        )
        st.bar_chart(pairs)
    else:
        st.info("No token pair data available.")

    st.subheader("Pools created over time")
    if "created_at" in df and df["created_at"].notna().any():
        # Build a continuous daily time series with zeros for missing days
        tmp = df.dropna(subset=["created_at"]).copy()
        tmp = tmp.sort_values("created_at").set_index("created_at")
        daily_counts = tmp.resample("D").size()
        # Ensure full continuous index (already continuous via resample) and integers
        daily_counts = daily_counts.astype(int)
        st.line_chart(daily_counts)

        st.subheader("Cumulative pools created")
        cumulative_counts = daily_counts.cumsum()
        st.line_chart(cumulative_counts)
    else:
        st.info("No creation timestamps available.")


def render_table(df: pd.DataFrame) -> None:
    st.subheader("Pools table")
    st.dataframe(df, use_container_width=True, hide_index=True)


def main() -> None:
    st.title("Pools Dashboard")

    with st.sidebar:
        st.caption("Data source: Postgres → table `pools`")
        if st.button("Refresh data"):
            load_pools.clear()

    error = wait_for_db(max_wait_seconds=30)
    if error is not None:
        st.error(f"Could not connect to the database: {error}")
        st.stop()

    try:
        df = load_pools()
    except Exception as e:  # noqa: BLE001
        st.error(f"Failed to query pools: {e}")
        st.stop()

    if df.empty:
        st.warning(
            "The `pools` table is empty or not yet populated. Run your ingestion/dbt jobs and try again."
        )
        st.stop()

    filters = sidebar_filters(df)
    filtered = apply_filters(df, filters)

    render_kpis(filtered)
    render_charts(filtered)
    render_table(filtered)


if __name__ == "__main__":
    main()