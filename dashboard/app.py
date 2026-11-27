"""Dashboard Streamlit + Plotly untuk E-Commerce Monitoring (Hybrid PG + MongoDB)."""

import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st
from confluent_kafka import Consumer, TopicPartition
from pymongo import MongoClient
from streamlit_autorefresh import st_autorefresh

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_TOPIC_ORDERS,
    KAFKA_TOPIC_REVIEWS,
    MONGO_DB,
    MONGO_URI,
    PG_CONFIG,
)
from src.status_tracker import read_component_status

st.set_page_config(
    page_title="MSBD E-Commerce Monitoring (Olist Hybrid DB)",
    page_icon="📊",
    layout="wide",
)

st.markdown(
    """
    <style>
    .status-card {
        border: 1px solid rgba(128, 128, 128, 0.25);
        border-radius: 8px;
        padding: 10px 12px;
        text-align: center;
    }
    .status-title {
        font-size: 0.78rem;
        opacity: 0.75;
        margin-bottom: 4px;
    }
    .status-badge-ok { color: #16a34a; font-weight: 700; font-size: 0.92rem; }
    .status-badge-warn { color: #d97706; font-weight: 700; font-size: 0.92rem; }
    .status-badge-err { color: #dc2626; font-weight: 700; font-size: 0.92rem; }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_resource
def get_mongo_client() -> MongoClient:
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)


def query_pg(sql: str) -> pd.DataFrame:
    with psycopg.connect(**PG_CONFIG, connect_timeout=3) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [desc[0] for desc in cur.description]
            rows = cur.fetchall()
    return pd.DataFrame(rows, columns=cols)


@st.cache_data(ttl=3)
def check_infra_and_kafka_lag() -> dict:
    """Memeriksa status aktual PostgreSQL, MongoDB, Kafka, dan consumer lag."""
    pg_ok = False
    try:
        with psycopg.connect(**PG_CONFIG, connect_timeout=2) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                pg_ok = True
    except Exception:
        pg_ok = False

    mongo_ok = False
    try:
        get_mongo_client().admin.command("ping")
        mongo_ok = True
    except Exception:
        mongo_ok = False

    kafka_ok = False
    total_lag = None
    total_kafka_msgs = None
    try:
        c = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "group.id": KAFKA_CONSUMER_GROUP,
                "socket.timeout.ms": 2000,
            }
        )
        try:
            meta = c.list_topics(timeout=2.0)
            kafka_ok = True
            partitions = []
            for topic_name in (KAFKA_TOPIC_ORDERS, KAFKA_TOPIC_REVIEWS):
                if topic_name in meta.topics:
                    for pid in meta.topics[topic_name].partitions:
                        partitions.append(TopicPartition(topic_name, pid))

            if partitions:
                committed = c.committed(partitions, timeout=2.0)
                lag_sum = 0
                end_sum = 0
                for tp in committed:
                    _, high = c.get_watermark_offsets(tp, timeout=2.0, cached=False)
                    end_sum += max(0, high)
                    curr = tp.offset if tp.offset >= 0 else 0
                    lag_sum += max(0, high - curr)
                total_lag = lag_sum
                total_kafka_msgs = end_sum
        finally:
            c.close()
    except Exception:
        kafka_ok = False

    return {
        "pg_ok": pg_ok,
        "mongo_ok": mongo_ok,
        "kafka_ok": kafka_ok,
        "kafka_lag": total_lag,
        "kafka_end_offset": total_kafka_msgs,
    }


@st.cache_data(ttl=3)
def load_kpis() -> dict:
    pg_kpi = query_pg(
        """
        SELECT
            (SELECT COUNT(*) FROM orders) AS total_orders,
            (SELECT COALESCE(SUM(price + freight_value), 0) FROM order_items) AS total_revenue,
            (SELECT COUNT(*) FROM shipments WHERE shipping_status = 'delivered_late') AS late_count,
            (SELECT COUNT(*) FROM shipments WHERE shipping_status LIKE 'delivered_%') AS delivered_count,
            (SELECT COUNT(*) FROM rejected_records) AS total_rejected,
            (SELECT COUNT(*) FROM kafka_processed_events) AS total_kafka_events
        """
    ).iloc[0]

    total_orders = int(pg_kpi["total_orders"])
    total_revenue = float(pg_kpi["total_revenue"])
    aov = total_revenue / total_orders if total_orders > 0 else 0.0
    delivered_count = int(pg_kpi["delivered_count"])
    late_pct = (int(pg_kpi["late_count"]) / delivered_count) * 100.0 if delivered_count > 0 else 0.0

    mongo_db = get_mongo_client()[MONGO_DB]
    agg = list(
        mongo_db["reviews"].aggregate(
            [{"$group": {"_id": None, "avg_score": {"$avg": "$score"}, "total_reviews": {"$sum": 1}}}]
        )
    )
    avg_rating = float(agg[0]["avg_score"]) if agg else 0.0
    total_reviews = int(agg[0]["total_reviews"]) if agg else 0

    return {
        "total_orders": total_orders,
        "total_revenue": total_revenue,
        "aov": aov,
        "late_pct": late_pct,
        "avg_rating": avg_rating,
        "total_reviews": total_reviews,
        "total_rejected": int(pg_kpi["total_rejected"]),
        "total_kafka_events": int(pg_kpi["total_kafka_events"]),
    }


@st.cache_data(ttl=3)
def load_sales_per_minute() -> pd.DataFrame:
    return query_pg(
        """
        SELECT minute_bucket, order_count, items_sold, revenue
        FROM sales_per_minute
        ORDER BY minute_bucket ASC
        """
    )


@st.cache_data(ttl=60)
def load_historical_monthly_trend() -> pd.DataFrame:
    return query_pg(
        """
        SELECT
            DATE_TRUNC('month', o.purchase_ts) AS bulan,
            COUNT(DISTINCT o.order_id) AS total_orders,
            COALESCE(SUM(oi.price + oi.freight_value), 0) AS revenue
        FROM orders o
        LEFT JOIN order_items oi ON o.order_id = oi.order_id
        WHERE o.purchase_ts IS NOT NULL
        GROUP BY 1
        ORDER BY 1 ASC
        """
    )


@st.cache_data(ttl=60)
def load_top_categories_and_products() -> tuple[pd.DataFrame, pd.DataFrame]:
    prod_sales = query_pg(
        """
        SELECT
            product_id,
            COUNT(*) AS items_sold,
            SUM(price + freight_value) AS revenue
        FROM order_items
        GROUP BY product_id
        """
    )
    if prod_sales.empty:
        return (
            pd.DataFrame(columns=["category", "items_sold", "revenue"]),
            pd.DataFrame(columns=["product_id", "category", "items_sold", "revenue", "avg_rating"]),
        )

    mongo_db = get_mongo_client()[MONGO_DB]
    product_ids = prod_sales["product_id"].tolist()
    docs = list(
        mongo_db["products"].find(
            {"_id": {"$in": product_ids}},
            {"_id": 1, "category.en": 1, "stats": 1},
        )
    )
    cat_map = {}
    rating_map = {}
    for d in docs:
        pid = d["_id"]
        cat_map[pid] = (d.get("category", {}) or {}).get("en", "uncategorized")
        stats = d.get("stats", {}) or {}
        rc = stats.get("review_count", 0) or 0
        rs = stats.get("rating_sum", 0) or 0
        rating_map[pid] = round(rs / rc, 2) if rc > 0 else None

    prod_sales["category"] = prod_sales["product_id"].map(cat_map).fillna("uncategorized")
    prod_sales["avg_rating"] = prod_sales["product_id"].map(rating_map)
    prod_sales["revenue"] = prod_sales["revenue"].astype(float)

    top_cat = (
        prod_sales.groupby("category", as_index=False)[["items_sold", "revenue"]]
        .sum()
        .sort_values("revenue", ascending=False)
        .head(10)
    )
    top_prod = (
        prod_sales.sort_values("revenue", ascending=False)
        .head(10)[["product_id", "category", "items_sold", "revenue", "avg_rating"]]
    )
    return top_cat, top_prod


@st.cache_data(ttl=60)
def load_order_and_shipping_status() -> tuple[pd.DataFrame, pd.DataFrame]:
    ship_df = query_pg(
        """
        SELECT shipping_status, COUNT(*) AS total
        FROM shipments
        GROUP BY shipping_status
        ORDER BY total DESC
        """
    )
    ord_df = query_pg(
        """
        SELECT order_status, COUNT(*) AS total
        FROM orders
        GROUP BY order_status
        ORDER BY total DESC
        """
    )
    return ship_df, ord_df


@st.cache_data(ttl=60)
def load_rating_distribution_and_category() -> tuple[pd.DataFrame, pd.DataFrame]:
    mongo_db = get_mongo_client()[MONGO_DB]
    agg = list(
        mongo_db["reviews"].aggregate(
            [
                {"$group": {"_id": "$score", "total": {"$sum": 1}}},
                {"$sort": {"_id": 1}},
            ]
        )
    )
    if not agg:
        dist_df = pd.DataFrame(columns=["score", "total"])
    else:
        dist_df = pd.DataFrame(agg).rename(columns={"_id": "score"})
        dist_df["score"] = dist_df["score"].astype(str)

    cat_agg = list(
        mongo_db["products"].aggregate(
            [
                {"$match": {"stats.review_count": {"$gt": 0}}},
                {
                    "$group": {
                        "_id": "$category.en",
                        "total_reviews": {"$sum": "$stats.review_count"},
                        "total_rating": {"$sum": "$stats.rating_sum"},
                    }
                },
                {
                    "$project": {
                        "category": "$_id",
                        "total_reviews": 1,
                        "avg_rating": {"$divide": ["$total_rating", "$total_reviews"]},
                    }
                },
                {"$match": {"total_reviews": {"$gte": 20}}},
                {"$sort": {"avg_rating": -1}},
                {"$limit": 10},
            ]
        )
    )
    cat_rate_df = (
        pd.DataFrame(cat_agg)
        if cat_agg
        else pd.DataFrame(columns=["category", "avg_rating", "total_reviews"])
    )
    return dist_df, cat_rate_df


@st.cache_data(ttl=5)
def load_audit_and_rejections() -> tuple[pd.DataFrame, pd.DataFrame]:
    audit_df = query_pg(
        """
        SELECT id, stage, source, rows_in, rows_ok, rows_rejected, reason, created_at
        FROM etl_audit_log
        ORDER BY id DESC
        LIMIT 15
        """
    )
    rej_df = query_pg(
        """
        SELECT source, reason, COUNT(*) AS total
        FROM rejected_records
        GROUP BY source, reason
        ORDER BY total DESC
        LIMIT 15
        """
    )
    return audit_df, rej_df


def _render_status_badge(col, title: str, label: str, tone: str) -> None:
    css = f"status-badge-{tone}"
    col.markdown(
        f'<div class="status-card"><div class="status-title">{title}</div>'
        f'<div class="{css}">{label}</div></div>',
        unsafe_allow_html=True,
    )


def _format_proc_state(status: dict) -> tuple[str, str]:
    state = status.get("state", "not_started")
    if state == "running":
        return "● RUNNING", "ok"
    if state == "completed":
        return "✓ COMPLETED", "ok"
    if state == "idle":
        return "◐ IDLE", "warn"
    if state == "stopped":
        return "○ STOPPED", "warn"
    if state == "error":
        return "✕ ERROR", "err"
    return "○ NOT STARTED", "warn"


# ==========================================
# SIDEBAR & AUTO-REFRESH
# ==========================================
st.sidebar.title("Pengaturan Dashboard")
refresh_sec = st.sidebar.selectbox(
    "Auto-refresh (detik)",
    options=[0, 3, 5, 10],
    index=2,
    help="Interval refresh untuk metrik live & Kafka replay. Query historis di-cache 60 detik.",
)
if refresh_sec > 0:
    st_autorefresh(interval=refresh_sec * 1000, key="olist_autorefresh")

if st.sidebar.button("🔄 Refresh Data Sekarang", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

st.sidebar.markdown("---")
st.sidebar.markdown(
    "**Arsitektur Polyglot:**\n"
    "- PostgreSQL 16 (Transaksi & Agregasi)\n"
    "- MongoDB 7 (Produk & Ulasan)\n"
    "- Apache Kafka KRaft (Replay Stream)\n"
    "- APScheduler (Rekonsiliasi Lintas-DB)"
)

# ==========================================
# HEADER & DISCLAIMER
# ==========================================
st.title("📊 E-Commerce Monitoring — Hybrid DB & Kafka Replay")
st.info(
    "**Simulasi Real-Time (Replay Data Historis):** Seluruh transaksi berasal dari dataset historis "
    "Olist Brazilian E-Commerce (2016–2018, BRL). Kolom `sales_per_minute.minute_bucket` dan "
    "`ingested_at` mencatat **waktu replay simulasi (UTC)** saat event melewati Kafka, sedangkan "
    "`purchase_ts` dan `created_at` adalah waktu historis transaksi."
)

# ==========================================
# SYSTEM STATUS STRIP (ACTUAL CONDITION)
# ==========================================
infra = check_infra_and_kafka_lag()
prod_st = read_component_status("producer")
cons_st = read_component_status("consumer")
sched_st = read_component_status("scheduler")

st.subheader("🔌 Status Layanan & Pipeline (Aktual)")
s_cols = st.columns(6)
_render_status_badge(s_cols[0], "PostgreSQL 16", "● ONLINE" if infra["pg_ok"] else "✕ OFFLINE", "ok" if infra["pg_ok"] else "err")
_render_status_badge(s_cols[1], "MongoDB 7", "● ONLINE" if infra["mongo_ok"] else "✕ OFFLINE", "ok" if infra["mongo_ok"] else "err")
_render_status_badge(s_cols[2], "Kafka KRaft", "● ONLINE" if infra["kafka_ok"] else "✕ OFFLINE", "ok" if infra["kafka_ok"] else "err")

p_lbl, p_tone = _format_proc_state(prod_st)
c_lbl, c_tone = _format_proc_state(cons_st)
sc_lbl, sc_tone = _format_proc_state(sched_st)
_render_status_badge(s_cols[3], "Replay Producer", p_lbl, p_tone)
_render_status_badge(s_cols[4], "ETL Consumer", c_lbl, c_tone)
_render_status_badge(s_cols[5], "APScheduler", sc_lbl, sc_tone)

if not (infra["pg_ok"] and infra["mongo_ok"]):
    st.error("PostgreSQL atau MongoDB sedang offline. Pastikan `docker compose up -d` berjalan.")
    st.stop()

kpis = load_kpis()

# ==========================================
# STREAMING EVENT MONITORING (REAL DATA)
# ==========================================
st.markdown("#### 📡 Monitoring Event Kafka & ETL")
m1, m2, m3, m4, m5, m6 = st.columns(6)

sent_val = prod_st.get("sent", 0)
target_val = prod_st.get("target", 0)
sent_label = f"{sent_val:,} / {target_val:,}" if target_val else f"{sent_val:,}"

m1.metric("Event Sent (Run Terakhir)", sent_label, f"Failed: {prod_st.get('failed', 0)}")
m2.metric("Processed (Run Terakhir)", f"{cons_st.get('processed', 0):,}", f"OK: {cons_st.get('ok', 0):,}")
m3.metric("Event Duplikat Diblokir", f"{cons_st.get('duplicates', 0):,}", f"Unik di PG: {kpis['total_kafka_events']:,}")
m4.metric("Rejected / Failed (DB)", f"{kpis['total_rejected']:,}", f"Run errors: {cons_st.get('errors', 0)}")
lag_str = f"{infra['kafka_lag']:,}" if infra["kafka_lag"] is not None else "N/A"
end_str = f"Total offset: {infra['kafka_end_offset']:,}" if infra["kafka_end_offset"] is not None else "Kafka offline"
m5.metric("Consumer Lag (Kafka)", lag_str, end_str)
hist_ts_short = str(prod_st.get("last_historical_ts") or "-")[:19]
speed_str = f"Speed: {prod_st.get('speed_factor', '-')}x"
m6.metric("Posisi Replay Historis", hist_ts_short, speed_str)

st.markdown("---")

# ==========================================
# KPI CARDS
# ==========================================
col1, col2, col3, col4, col5 = st.columns(5)
col1.metric("Total Orders (PG)", f"{kpis['total_orders']:,}")
col2.metric("Total Revenue (BRL)", f"R$ {kpis['total_revenue']:,.2f}")
col3.metric("Avg Order Value", f"R$ {kpis['aov']:,.2f}")
col4.metric("Keterlambatan Kirim", f"{kpis['late_pct']:.2f}%")
col5.metric("Avg Rating (Mongo)", f"{kpis['avg_rating']:.2f} / 5", f"{kpis['total_reviews']:,} ulasan")

st.markdown("---")

# ==========================================
# ROW 1: TREN PER MENIT (REPLAY) & HISTORIS
# ==========================================
tab_live, tab_hist = st.tabs(
    ["⏱️ Tren Replay per Menit (`sales_per_minute`)", "📅 Tren Historis Olist (2016–2018)"]
)

with tab_live:
    spm_df = load_sales_per_minute()
    if spm_df.empty:
        st.warning(
            "Tabel `sales_per_minute` masih kosong. Jalankan `python -m src.kafka_consumer` dan "
            "`python -m src.kafka_producer` untuk melihat metrik replay per menit secara dinamis."
        )
    else:
        spm_df["revenue"] = spm_df["revenue"].astype(float)
        spm_df["minute_label"] = pd.to_datetime(spm_df["minute_bucket"]).dt.strftime("%H:%M")

        r_sum1, r_sum2, r_sum3, r_sum4 = st.columns(4)
        r_sum1.metric("Bucket Menit Replay", f"{len(spm_df):,}")
        r_sum2.metric("Order Tereplay", f"{int(spm_df['order_count'].sum()):,}")
        r_sum3.metric("Item Terjual (Replay)", f"{int(spm_df['items_sold'].sum()):,}")
        r_sum4.metric("Revenue Tereplay", f"R$ {spm_df['revenue'].sum():,.2f}")

        c_left, c_right = st.columns(2)
        with c_left:
            fig_rev = px.area(
                spm_df,
                x="minute_bucket",
                y="revenue",
                markers=True,
                title="Revenue per Minute (Waktu Replay UTC)",
                labels={"minute_bucket": "Menit Replay (UTC)", "revenue": "Revenue (BRL)"},
            )
            fig_rev.update_layout(height=340, hovermode="x unified")
            st.plotly_chart(fig_rev, use_container_width=True)
        with c_right:
            fig_ord = px.bar(
                spm_df,
                x="minute_bucket",
                y="order_count",
                text_auto=True,
                title="Orders per Minute (Waktu Replay UTC)",
                labels={"minute_bucket": "Menit Replay (UTC)", "order_count": "Jumlah Order"},
            )
            fig_ord.update_layout(height=340)
            st.plotly_chart(fig_ord, use_container_width=True)

with tab_hist:
    hist_df = load_historical_monthly_trend()
    hist_df["revenue"] = hist_df["revenue"].astype(float)
    fig_hist = px.line(
        hist_df,
        x="bulan",
        y="revenue",
        markers=True,
        title="Tren Pendapatan Historis Bulanan Olist (BRL)",
        labels={"bulan": "Bulan (Historis)", "revenue": "Revenue (BRL)"},
    )
    fig_hist.update_layout(height=360)
    st.plotly_chart(fig_hist, use_container_width=True)

# ==========================================
# ROW 2: TOP KATEGORI/PRODUK (CROSS-DB) & STATUS ORDER/PENGIRIMAN
# ==========================================
c1, c2 = st.columns(2)

with c1:
    st.subheader("🏆 Top 10 Kategori & Produk (PG + MongoDB)")
    top_cat_df, top_prod_df = load_top_categories_and_products()
    t_cat, t_prod = st.tabs(["Top Kategori", "Top Produk"])
    with t_cat:
        fig_cat = px.bar(
            top_cat_df.sort_values("revenue", ascending=True),
            x="revenue",
            y="category",
            orientation="h",
            text_auto=".2s",
            labels={"revenue": "Revenue (BRL)", "category": "Kategori (EN)"},
        )
        fig_cat.update_layout(height=340)
        st.plotly_chart(fig_cat, use_container_width=True)
    with t_prod:
        st.dataframe(top_prod_df, use_container_width=True, hide_index=True, height=340)

with c2:
    st.subheader("🚚 Status Pengiriman & Order (PG)")
    ship_df, ord_df = load_order_and_shipping_status()
    t_ship, t_ord = st.tabs(["Status Pengiriman", "Status Order"])
    with t_ship:
        fig_ship = px.pie(ship_df, names="shipping_status", values="total", hole=0.4)
        fig_ship.update_layout(height=340)
        st.plotly_chart(fig_ship, use_container_width=True)
    with t_ord:
        fig_ord_st = px.bar(
            ord_df,
            x="order_status",
            y="total",
            text_auto=True,
            labels={"order_status": "Status Order", "total": "Jumlah Order"},
        )
        fig_ord_st.update_layout(height=340)
        st.plotly_chart(fig_ord_st, use_container_width=True)

# ==========================================
# ROW 3: RATING 1-5 & AVG RATING PER KATEGORI (MONGODB)
# ==========================================
st.subheader("⭐ Analisis Ulasan Pelanggan (MongoDB Aggregation)")
rating_df, cat_rate_df = load_rating_distribution_and_category()
r_left, r_right = st.columns(2)
with r_left:
    fig_rate = px.bar(
        rating_df,
        x="score",
        y="total",
        text_auto=True,
        title="Distribusi Rating 1–5",
        labels={"score": "Skor Ulasan", "total": "Jumlah Ulasan"},
    )
    fig_rate.update_layout(height=340)
    st.plotly_chart(fig_rate, use_container_width=True)
with r_right:
    if cat_rate_df.empty:
        st.info("Statistik rating per kategori belum tersedia di koleksi `products.stats`.")
    else:
        fig_cat_rate = px.bar(
            cat_rate_df.sort_values("avg_rating", ascending=True),
            x="avg_rating",
            y="category",
            orientation="h",
            text_auto=".2f",
            title="Top 10 Kategori dengan Rating Tertinggi (min. 20 ulasan)",
            labels={"avg_rating": "Rata-rata Rating", "category": "Kategori (EN)"},
        )
        fig_cat_rate.update_xaxes(range=[0, 5])
        fig_cat_rate.update_layout(height=340)
        st.plotly_chart(fig_cat_rate, use_container_width=True)

# ==========================================
# ROW 4: AUDIT LOG & REJECTED RECORDS
# ==========================================
with st.expander("🛡️ Audit Log & Kualitas Data (`etl_audit_log` & `rejected_records`)", expanded=False):
    audit_df, rej_df = load_audit_and_rejections()
    a_col, r_col = st.columns(2)
    with a_col:
        st.markdown("**ETL Audit Log Terbaru**")
        st.dataframe(audit_df, use_container_width=True, hide_index=True)
    with r_col:
        st.markdown("**Ringkasan Rejected Records**")
        st.dataframe(rej_df, use_container_width=True, hide_index=True)
