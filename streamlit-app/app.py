import os
import time
from typing import Optional, Tuple

import pandas as pd
import psycopg2
import streamlit as st


# =============================================================================
# CONFIGURATION & DATABASE SETUP
# =============================================================================

st.set_page_config(
    page_title="DeFi Analytics Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)


def get_db_params() -> Tuple[str, int, str, str, str]:
    """Get database connection parameters from environment variables."""
    host = os.getenv("POSTGRES_HOST", "postgres-datawarehouse")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    dbname = os.getenv("POSTGRES_DB") or os.getenv("POSTGRES_DB_WAREHOUSE")
    user = os.getenv("POSTGRES_USER") or os.getenv("POSTGRES_USER_WAREHOUSE")
    password = os.getenv("POSTGRES_PASSWORD") or os.getenv("POSTGRES_PASSWORD_WAREHOUSE")
    return host, port, dbname, user, password


def create_db_connection():
    """Create a database connection."""
    host, port, dbname, user, password = get_db_params()
    if not all([host, port, dbname, user, password]):
        raise RuntimeError(
            "Database connection env vars are not fully set. Expected POSTGRES_HOST/PORT/DB/USER/PASSWORD."
        )
    return psycopg2.connect(host=host, port=port, dbname=dbname, user=user, password=password)


def wait_for_db(max_wait_seconds: int = 30) -> Optional[str]:
    """Wait for database to be ready."""
    deadline = time.time() + max_wait_seconds
    last_error: Optional[str] = None
    while time.time() < deadline:
        try:
            with create_db_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    return None
        except Exception as e:
            last_error = str(e)
            time.sleep(1.0)
    return last_error


# =============================================================================
# DATA LOADING
# =============================================================================

@st.cache_data(ttl=300)  # Cache for 5 minutes
def load_pools_data() -> pd.DataFrame:
    """Load pools data from the database."""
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
        ORDER BY created_at DESC NULLS LAST
    """

    with create_db_connection() as conn:
        df = pd.read_sql(query, conn)

    # Data type normalization
    if "created_at" in df.columns:
        df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce")
    if "fee_tier" in df.columns:
        df["fee_tier"] = pd.to_numeric(df["fee_tier"], errors="coerce")

    return df


# =============================================================================
# SIDEBAR CONTROLS
# =============================================================================

def create_sidebar(df: pd.DataFrame):
    """Create sidebar with filters and controls."""
    st.sidebar.title("🎛️ Controls")

    # Refresh button
    if st.sidebar.button("🔄 Refresh Data", use_container_width=True):
        load_pools_data.clear()
        st.rerun()

    st.sidebar.divider()

    # Quick stats
    st.sidebar.subheader("📈 Quick Stats")
    if not df.empty:
        st.sidebar.metric("Total Pools", f"{len(df):,}")
        unique_tokens = len(set(
            df["token0_symbol"].dropna().tolist() +
            df["token1_symbol"].dropna().tolist()
        ))
        st.sidebar.metric("Unique Tokens", f"{unique_tokens:,}")

    st.sidebar.divider()

    # Filters
    st.sidebar.subheader("🔍 Filters")

    # Token filter
    all_tokens = sorted(set(
        df["token0_symbol"].dropna().tolist() +
        df["token1_symbol"].dropna().tolist()
    ))
    selected_tokens = st.sidebar.multiselect(
        "Filter by Token",
        options=all_tokens,
        default=[],
        help="Select tokens to filter pools"
    )

    # Fee tier filter
    if "fee_tier" in df.columns and not df["fee_tier"].empty:
        fee_tiers = sorted(df["fee_tier"].dropna().unique())
        selected_fee_tiers = st.sidebar.multiselect(
            "Filter by Fee Tier",
            options=fee_tiers,
            default=[],
            help="Select fee tiers to filter pools"
        )
    else:
        selected_fee_tiers = []

    # Date range filter
    if "created_at" in df.columns and not df["created_at"].empty:
        min_date = df["created_at"].min().date()
        max_date = df["created_at"].max().date()
        date_range = st.sidebar.date_input(
            "Date Range",
            value=(min_date, max_date),
            min_value=min_date,
            max_value=max_date,
            help="Filter pools by creation date"
        )
    else:
        date_range = None

    return {
        "tokens": selected_tokens,
        "fee_tiers": selected_fee_tiers,
        "date_range": date_range
    }


def apply_filters(df: pd.DataFrame, filters: dict) -> pd.DataFrame:
    """Apply filters to the dataframe."""
    filtered_df = df.copy()

    # Token filter
    if filters["tokens"]:
        token_mask = (
            filtered_df["token0_symbol"].isin(filters["tokens"]) |
            filtered_df["token1_symbol"].isin(filters["tokens"])
        )
        filtered_df = filtered_df[token_mask]

    # Fee tier filter
    if filters["fee_tiers"]:
        filtered_df = filtered_df[filtered_df["fee_tier"].isin(filters["fee_tiers"])]

    # Date range filter
    if filters["date_range"] and len(filters["date_range"]) == 2:
        start_date, end_date = filters["date_range"]
        date_mask = (
            (filtered_df["created_at"].dt.date >= start_date) &
            (filtered_df["created_at"].dt.date <= end_date)
        )
        filtered_df = filtered_df[date_mask]

    return filtered_df


# =============================================================================
# VISUALIZATION COMPONENTS
# =============================================================================

def display_metrics(df: pd.DataFrame):
    """Display key metrics in a nice layout."""
    if df.empty:
        st.warning("No data to display")
        return

    # Calculate metrics
    total_pools = len(df)

    # Unique tokens
    unique_tokens = len(set(
        df["token0_symbol"].dropna().tolist() +
        df["token1_symbol"].dropna().tolist()
    ))

    # Most common fee tier
    if "fee_tier" in df.columns and not df["fee_tier"].empty:
        top_fee = df["fee_tier"].value_counts().index[0]
    else:
        top_fee = "N/A"

    # Most recent pool
    if "created_at" in df.columns and not df["created_at"].empty:
        latest_pool = df["created_at"].max().strftime("%Y-%m-%d")
    else:
        latest_pool = "N/A"

    # Display metrics
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("🏊 Total Pools", f"{total_pools:,}")
    with col2:
        st.metric("🪙 Unique Tokens", f"{unique_tokens:,}")
    with col3:
        st.metric("💰 Top Fee Tier", str(top_fee))
    with col4:
        st.metric("📅 Latest Pool", latest_pool)


def display_charts(df: pd.DataFrame):
    """Display various charts and visualizations."""
    if df.empty:
        st.info("No data available for charts")
        return

    # Fee tier distribution
    if "fee_tier" in df.columns and not df["fee_tier"].empty:
        st.subheader("📊 Fee Tier Distribution")
        fee_counts = df["fee_tier"].value_counts().sort_index()
        st.bar_chart(fee_counts)

    # Token pair popularity
    if {"token0_symbol", "token1_symbol"}.issubset(df.columns):
        st.subheader("🔗 Top Token Pairs")
        pairs = (
            df.assign(
                pair=df["token0_symbol"].fillna("Unknown") + "/" +
                     df["token1_symbol"].fillna("Unknown")
            )
            .groupby("pair")
            .size()
            .sort_values(ascending=False)
            .head(15)
        )
        st.bar_chart(pairs)

    # Creation timeline
    if "created_at" in df.columns and not df["created_at"].empty:
        st.subheader("📈 Pool Creation Timeline")

        # Daily counts
        daily_data = df.dropna(subset=["created_at"]).copy()
        daily_data = daily_data.set_index("created_at")
        daily_counts = daily_data.resample("D").size()

        col1, col2 = st.columns(2)
        with col1:
            st.line_chart(daily_counts)

        with col2:
            st.line_chart(daily_counts.cumsum())


def display_data_table(df: pd.DataFrame):
    """Display the data table with pagination."""
    if df.empty:
        st.info("No data to display")
        return

    st.subheader("📋 Pool Details")

    # Format the dataframe for display
    display_df = df.copy()

    # Format addresses for better readability
    if "token0_address" in display_df.columns:
        display_df["token0_address"] = display_df["token0_address"].str[:10] + "..."
    if "token1_address" in display_df.columns:
        display_df["token1_address"] = display_df["token1_address"].str[:10] + "..."

    # Format dates
    if "created_at" in display_df.columns:
        display_df["created_at"] = display_df["created_at"].dt.strftime("%Y-%m-%d %H:%M")

    # Display with pagination
    st.dataframe(
        display_df,
        use_container_width=True,
        hide_index=True,
        column_config={
            "pool_id": st.column_config.TextColumn("Pool ID", width="small"),
            "token0_symbol": st.column_config.TextColumn("Token 0", width="small"),
            "token0_address": st.column_config.TextColumn("Token 0 Address", width="medium"),
            "token1_symbol": st.column_config.TextColumn("Token 1", width="small"),
            "token1_address": st.column_config.TextColumn("Token 1 Address", width="medium"),
            "fee_tier": st.column_config.NumberColumn("Fee Tier", format="%.4f"),
            "created_at": st.column_config.TextColumn("Created", width="medium")
        }
    )


# =============================================================================
# MAIN APPLICATION
# =============================================================================

def main():
    """Main application function."""
    st.title("📊 DeFi Analytics Dashboard")
    st.markdown("---")

    # Check database connection
    with st.spinner("Connecting to database..."):
        error = wait_for_db(30)

    if error:
        st.error(f"❌ Database connection failed: {error}")
        st.info("💡 Make sure your database is running and environment variables are set correctly.")
        return

    # Load data
    with st.spinner("Loading pool data..."):
        try:
            df = load_pools_data()
        except Exception as e:
            st.error(f"❌ Failed to load data: {e}")
            return

    if df.empty:
        st.warning("⚠️ No pool data found in the database.")
        st.info("💡 Run your data ingestion pipelines to populate the database.")
        return

    # Create sidebar and get filters
    filters = create_sidebar(df)

    # Apply filters
    filtered_df = apply_filters(df, filters)

    # Display content
    st.markdown("---")

    # Metrics
    display_metrics(filtered_df)

    st.markdown("---")

    # Charts
    display_charts(filtered_df)

    st.markdown("---")

    # Data table
    display_data_table(filtered_df)

    # Footer
    st.markdown("---")
    st.caption("🔄 Data refreshes every 5 minutes | 📊 Built with Streamlit")


if __name__ == "__main__":
    main()