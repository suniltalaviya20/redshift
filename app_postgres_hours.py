# app.py
# ============================================================
# Real-time playback from CSV: show 1 bucket row every 5 seconds
# Your bucket_start is separated by 5 mins (00:00,00:05,00:10,...)
# ============================================================

import time
import pandas as pd
import streamlit as st
import plotly.graph_objects as go
import plotly.express as px

CSV_PATH = "system_metrics_5min.csv"   # put this CSV next to app.py
DEFAULT_REFRESH_SECONDS = 5

st.set_page_config(page_title="Live Bucket Playback", layout="wide")
st.title("📡 Real-time Bucket Playback (CSV)")
st.caption("Plays your CSV bucket-by-bucket: every 5 seconds it reveals the next 5-minute bucket.")

# -----------------------------
# Load CSV
# -----------------------------
@st.cache_data(show_spinner=False)
def load_csv(path: str) -> pd.DataFrame:
    df = pd.read_csv(path)

    # Parse timestamps
    df["bucket_start"] = pd.to_datetime(df["bucket_start"], utc=True, errors="coerce")
    df = df.dropna(subset=["bucket_start"]).sort_values("bucket_start")

    # Ensure deployment_type
    if "deployment_type" not in df.columns:
        df["deployment_type"] = "unknown"

    # Ensure numeric columns exist
    for col in ["queue_pressure", "spill_pressure", "throughput_mb_s", "running_count", "queued_count"]:
        if col not in df.columns:
            df[col] = 0.0
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)

    # Total pressure (max of queue/spill)
    df["total_pressure"] = df[["queue_pressure", "spill_pressure"]].max(axis=1)

    return df

df_all = load_csv(CSV_PATH)
if df_all.empty:
    st.warning("CSV is empty or bucket_start could not be parsed.")
    st.stop()

all_times = sorted(df_all["bucket_start"].unique())
max_steps = len(all_times)

# -----------------------------
# Session state
# -----------------------------
if "cursor_i" not in st.session_state:
    st.session_state.cursor_i = 1
if "playing" not in st.session_state:
    st.session_state.playing = False
if "last_tick" not in st.session_state:
    st.session_state.last_tick = None

# -----------------------------
# Sidebar controls
# -----------------------------
with st.sidebar:
    st.header("⏯ Playback Controls")
    refresh_seconds = st.number_input("Update every (seconds)", 1, 60, DEFAULT_REFRESH_SECONDS)

    c1, c2, c3 = st.columns(3)
    with c1:
        if st.button("▶ Start", use_container_width=True):
            st.session_state.playing = True
            st.session_state.last_tick = time.time()
            st.rerun()
    with c2:
        if st.button("⏸ Stop", use_container_width=True):
            st.session_state.playing = False
            st.rerun()
    with c3:
        if st.button("🔄 Reset", use_container_width=True):
            st.session_state.playing = False
            st.session_state.cursor_i = 1
            st.session_state.last_tick = None
            st.rerun()

    st.markdown("---")
    st.subheader("Filters")
    dep_options = sorted(df_all["deployment_type"].unique().tolist())
    dep_filter = st.multiselect("Deployment types", dep_options, default=dep_options)

    st.markdown("---")
    st.subheader("Jump to bucket")
    slider_val = st.slider("Bucket position", 1, max_steps, st.session_state.cursor_i)
    if slider_val != st.session_state.cursor_i:
        st.session_state.cursor_i = slider_val
        st.rerun()

# -----------------------------
# Playback tick: advance 1 bucket each refresh_seconds
# -----------------------------
if st.session_state.playing:
    now = time.time()
    last = st.session_state.last_tick or 0
    if now - last >= float(refresh_seconds):
        st.session_state.cursor_i = min(st.session_state.cursor_i + 1, max_steps)
        st.session_state.last_tick = now
        st.rerun()

# -----------------------------
# Visible data up to cursor
# -----------------------------
visible_until = all_times[st.session_state.cursor_i - 1]
df_vis = df_all[df_all["bucket_start"] <= visible_until].copy()

if dep_filter:
    df_vis = df_vis[df_vis["deployment_type"].isin(dep_filter)].copy()

st.info(
    f"Showing buckets up to: {visible_until} | "
    f"Bucket step: ~5 minutes | "
    f"Buckets shown: {st.session_state.cursor_i}/{max_steps} | Rows: {len(df_vis)}"
)

# -----------------------------
# Charts (real-time updates)
# -----------------------------
st.markdown("## 📈 Pressures (real-time playback)")

def line_chart(df, y_col, title, yrange=None):
    fig = go.Figure()
    for dep in sorted(df["deployment_type"].unique()):
        d = df[df["deployment_type"] == dep]
        fig.add_trace(go.Scatter(x=d["bucket_start"], y=d[y_col], mode="lines+markers", name=dep))
    fig.update_layout(height=300, hovermode="x unified", title=title)
    if yrange:
        fig.update_yaxes(range=yrange)
    return fig

st.plotly_chart(line_chart(df_vis, "total_pressure", "Total Pressure (max(queue, spill))", yrange=[0, 1]),
                use_container_width=True)

c1, c2 = st.columns(2)
with c1:
    st.plotly_chart(line_chart(df_vis, "queue_pressure", "Queue Pressure", yrange=[0, 1]),
                    use_container_width=True)
with c2:
    st.plotly_chart(line_chart(df_vis, "spill_pressure", "Spill Pressure", yrange=[0, 1]),
                    use_container_width=True)

st.markdown("## 🚀 Throughput (MB/s)")
st.plotly_chart(line_chart(df_vis, "throughput_mb_s", "Throughput MB/s"),
                use_container_width=True)

# -----------------------------
# Heatmap (optional) - pressure_level per time bucket
# -----------------------------
st.markdown("## 🌡️ Pressure Heatmap (time vs deployment)")
heat = df_vis.pivot_table(index="deployment_type", columns="bucket_start", values="total_pressure", aggfunc="max").fillna(0)

fig_h = px.imshow(
    heat,
    aspect="auto",
    origin="lower",
    labels=dict(x="Bucket Time", y="Deployment", color="Total Pressure"),
)
fig_h.update_layout(height=320)
st.plotly_chart(fig_h, use_container_width=True)

with st.expander("🔎 Latest visible rows"):
    st.dataframe(df_vis.sort_values("bucket_start", ascending=False).head(30), use_container_width=True)
