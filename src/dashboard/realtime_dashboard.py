import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text


st.set_page_config(
    page_title="Food Delivery Real-Time Dashboard",
    page_icon="🍔",
    layout="wide",
)


def get_postgres_url():
    """
    Build PostgreSQL connection URL.

    Local Mac connection:
        localhost:5434
    """

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5434")
    database = os.getenv("POSTGRES_DB", "food_delivery")
    user = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "postgres")

    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"


@st.cache_resource
def create_postgres_engine():
    """
    Create cached PostgreSQL engine for Streamlit.
    """

    return create_engine(get_postgres_url())


def read_sql(query):
    """
    Read SQL query into pandas DataFrame.
    """

    engine = create_postgres_engine()

    try:
        return pd.read_sql(text(query), engine)

    except Exception as error:
        st.error(f"Failed to read from PostgreSQL: {error}")
        return pd.DataFrame()


def get_metric_value(metrics_df, metric_name):
    """
    Return metric value from a metric DataFrame.
    """

    if metrics_df.empty:
        return 0

    row = metrics_df[metrics_df["metric_name"] == metric_name]

    if row.empty:
        return 0

    return row["metric_value"].iloc[0]


def load_order_metrics():
    return read_sql(
        """
        SELECT metric_name, metric_value, updated_at
        FROM analytics.live_order_metrics
        ORDER BY metric_name;
        """
    )


def load_customer_app_metrics():
    return read_sql(
        """
        SELECT metric_name, metric_value, updated_at
        FROM analytics.customer_app_event_metrics
        ORDER BY metric_name;
        """
    )


def load_customer_funnel_metrics():
    return read_sql(
        """
        SELECT metric_name, metric_value, updated_at
        FROM analytics.customer_funnel_metrics
        ORDER BY metric_name;
        """
    )


def load_latest_orders():
    return read_sql(
        """
        SELECT
            order_id,
            customer_id,
            restaurant_id,
            rider_id,
            order_total,
            payment_status,
            restaurant_decision,
            latest_delivery_status,
            created_at,
            delivered_at,
            updated_at
        FROM analytics.order_lifecycle_state
        ORDER BY updated_at DESC
        LIMIT 20;
        """
    )


def load_latest_customer_sessions():
    return read_sql(
        """
        SELECT
            session_id,
            customer_id,
            restaurant_id,
            menu_item_id,
            latest_event_type,
            event_count,
            first_event_at,
            latest_event_at,
            updated_at
        FROM analytics.customer_app_session_state
        ORDER BY updated_at DESC
        LIMIT 20;
        """
    )


def load_latest_alerts():
    return read_sql(
        """
        SELECT
            alert_id,
            alert_type,
            severity,
            order_id,
            alert_message,
            created_at,
            is_resolved
        FROM monitoring.realtime_alerts
        ORDER BY created_at DESC
        LIMIT 20;
        """
    )

def load_rider_metrics():
    return read_sql(
        """
        SELECT metric_name, metric_value, updated_at
        FROM analytics.rider_metrics
        ORDER BY metric_name;
        """
    )


def load_latest_rider_states():
    return read_sql(
        """
        SELECT
            rider_id,
            current_order_id,
            latest_delivery_status,
            latest_latitude,
            latest_longitude,
            latest_speed_kmph,
            last_location_at,
            last_delivery_event_at,
            updated_at
        FROM analytics.rider_realtime_state
        ORDER BY updated_at DESC
        LIMIT 20;
        """
    )


def load_rider_delivery_summary():
    return read_sql(
        """
        SELECT
            rider_id,
            assigned_count,
            picked_up_count,
            on_the_way_count,
            delivered_count,
            delivery_failed_count,
            updated_at
        FROM analytics.rider_delivery_summary
        ORDER BY delivered_count DESC, updated_at DESC
        LIMIT 20;
        """
    )

def display_header():
    st.title("🍔 Food Delivery Real-Time Data Platform")
    st.caption(
        "Kafka → Python Consumers → PostgreSQL → Streamlit Dashboard"
    )

    if st.button("Refresh dashboard"):
        st.cache_data.clear()
        st.rerun()


def display_executive_overview(order_metrics_df, customer_metrics_df):
    st.subheader("Executive Overview")

    total_orders = get_metric_value(
        order_metrics_df,
        "total_orders_created",
    )
    total_revenue = get_metric_value(
        order_metrics_df,
        "total_revenue_created",
    )
    delivered_count = get_metric_value(
        order_metrics_df,
        "delivered_count",
    )
    payment_failed_count = get_metric_value(
        order_metrics_df,
        "payment_failed_count",
    )
    cart_abandon_count = get_metric_value(
        customer_metrics_df,
        "cart_abandon_count",
    )

    col1, col2, col3, col4, col5 = st.columns(5)

    col1.metric("Total Orders", int(total_orders))
    col2.metric("Total Revenue", f"AED {float(total_revenue):,.2f}")
    col3.metric("Delivered Orders", int(delivered_count))
    col4.metric("Payment Failures", int(payment_failed_count))
    col5.metric("Cart Abandons", int(cart_abandon_count))


def display_order_lifecycle_metrics(order_metrics_df):
    st.subheader("Order Lifecycle Metrics")

    if order_metrics_df.empty:
        st.warning("No order lifecycle metrics available yet.")
        return

    display_df = order_metrics_df.copy()
    display_df["metric_name"] = display_df["metric_name"].str.replace(
        "_",
        " ",
    ).str.title()

    fig = px.bar(
        display_df,
        x="metric_name",
        y="metric_value",
        title="Order Lifecycle Metrics",
        text="metric_value",
    )

    st.plotly_chart(fig, use_container_width=True)

    with st.expander("View raw order metrics"):
        st.dataframe(order_metrics_df, use_container_width=True)


def display_customer_funnel(customer_metrics_df, funnel_metrics_df):
    st.subheader("Customer App Funnel")

    if customer_metrics_df.empty:
        st.warning("No customer app metrics available yet.")
        return

    funnel_counts = customer_metrics_df.copy()
    funnel_counts["metric_name"] = funnel_counts["metric_name"].str.replace(
        "_count",
        "",
    ).str.replace(
        "_",
        " ",
    ).str.title()

    fig = px.bar(
        funnel_counts,
        x="metric_name",
        y="metric_value",
        title="Customer App Event Counts",
        text="metric_value",
    )

    st.plotly_chart(fig, use_container_width=True)

    st.markdown("### Funnel Conversion Rates")

    if funnel_metrics_df.empty:
        st.warning("No funnel rates available yet.")
        return

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "View → Cart",
        f"{get_metric_value(funnel_metrics_df, 'view_to_cart_rate'):.2f}%",
    )
    col2.metric(
        "Cart → Checkout",
        f"{get_metric_value(funnel_metrics_df, 'cart_to_checkout_rate'):.2f}%",
    )
    col3.metric(
        "Checkout → Order",
        f"{get_metric_value(funnel_metrics_df, 'checkout_to_order_rate'):.2f}%",
    )
    col4.metric(
        "Cart Abandon Rate",
        f"{get_metric_value(funnel_metrics_df, 'cart_abandon_rate'):.2f}%",
    )

    with st.expander("View raw customer funnel metrics"):
        st.dataframe(funnel_metrics_df, use_container_width=True)


def display_latest_orders(latest_orders_df):
    st.subheader("Latest Order States")

    if latest_orders_df.empty:
        st.warning("No order lifecycle state available yet.")
        return

    st.dataframe(latest_orders_df, use_container_width=True)


def display_latest_customer_sessions(latest_sessions_df):
    st.subheader("Latest Customer App Sessions")

    if latest_sessions_df.empty:
        st.warning("No customer session state available yet.")
        return

    st.dataframe(latest_sessions_df, use_container_width=True)


def display_alerts(alerts_df):
    st.subheader("Realtime Alerts")

    if alerts_df.empty:
        st.success("No realtime alerts yet.")
        return

    high_alerts = alerts_df[alerts_df["severity"] == "HIGH"]
    medium_alerts = alerts_df[alerts_df["severity"] == "MEDIUM"]

    col1, col2 = st.columns(2)
    col1.metric("High Severity Alerts", len(high_alerts))
    col2.metric("Medium Severity Alerts", len(medium_alerts))

    st.dataframe(alerts_df, use_container_width=True)

def display_rider_operations(
    rider_metrics_df,
    latest_rider_states_df,
    rider_delivery_summary_df,
):
    st.subheader("Rider Operations")

    if rider_metrics_df.empty:
        st.warning("No rider metrics available yet.")
        return

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Unique Riders Seen",
        int(get_metric_value(rider_metrics_df, "unique_riders_seen")),
    )
    col2.metric(
        "Location Updates",
        int(get_metric_value(rider_metrics_df, "rider_location_update_count")),
    )
    col3.metric(
        "Orders Assigned",
        int(get_metric_value(rider_metrics_df, "rider_assigned_count")),
    )
    col4.metric(
        "Orders Delivered",
        int(get_metric_value(rider_metrics_df, "rider_delivered_count")),
    )

    st.markdown("### Rider Activity Metrics")

    display_df = rider_metrics_df.copy()
    display_df["metric_name"] = display_df["metric_name"].str.replace(
        "_",
        " ",
    ).str.title()

    fig = px.bar(
        display_df,
        x="metric_name",
        y="metric_value",
        title="Rider Operations Metrics",
        text="metric_value",
    )

    st.plotly_chart(fig, use_container_width=True)

    st.markdown("### Latest Rider States")

    if latest_rider_states_df.empty:
        st.warning("No latest rider states available yet.")
    else:
        st.dataframe(latest_rider_states_df, use_container_width=True)

    st.markdown("### Top Riders by Delivered Orders")

    if rider_delivery_summary_df.empty:
        st.warning("No rider delivery summary available yet.")
    else:
        st.dataframe(rider_delivery_summary_df, use_container_width=True)

def main():
    display_header()

    order_metrics_df = load_order_metrics()
    customer_metrics_df = load_customer_app_metrics()
    funnel_metrics_df = load_customer_funnel_metrics()
    latest_orders_df = load_latest_orders()
    latest_sessions_df = load_latest_customer_sessions()
    alerts_df = load_latest_alerts()
    rider_metrics_df = load_rider_metrics()
    latest_rider_states_df = load_latest_rider_states()
    rider_delivery_summary_df = load_rider_delivery_summary()

    display_executive_overview(
        order_metrics_df,
        customer_metrics_df,
    )

    st.divider()

    tab1, tab2, tab3, tab4, tab5 = st.tabs(
    [
        "Order Operations",
        "Customer Funnel",
        "Rider Operations",
        "Latest States",
        "Alerts",
    ]
    )

    with tab1:
        display_order_lifecycle_metrics(order_metrics_df)

    with tab2:
        display_customer_funnel(
            customer_metrics_df,
            funnel_metrics_df,
        )

    with tab3:
        display_rider_operations(
        rider_metrics_df,
        latest_rider_states_df,
        rider_delivery_summary_df,
        )
    
    with tab4:
        col1, col2 = st.columns(2)

        with col1:
            display_latest_orders(latest_orders_df)

        with col2:
            display_latest_customer_sessions(latest_sessions_df)

    with tab5:
        display_alerts(alerts_df)


if __name__ == "__main__":
    main()