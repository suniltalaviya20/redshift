import time
import pandas as pd
import streamlit as st
import altair as alt

st.set_page_config(page_title="System Metrics Live Charts", layout="wide")
CSV_PATH = "exports_all_tables_csv/system_metrics_5min.csv"

# -----------------------------
# Helpers
# -----------------------------
def fill_missing_5min_buckets(df: pd.DataFrame) -> pd.DataFrame:
    """
    Ensure a continuous 5-minute timeline.
    Missing 5-min bucket_start rows are created and numeric metrics are filled with 0.
    """
    if df.empty or "bucket_start" not in df.columns:
        return df

    df = df.sort_values("bucket_start")

    # If bucket_start not parsed yet, try parse now
    if not pd.api.types.is_datetime64_any_dtype(df["bucket_start"]):
        df["bucket_start"] = pd.to_datetime(df["bucket_start"], errors="coerce")

    df = df.dropna(subset=["bucket_start"])
    if df.empty:
        return df

    start = df["bucket_start"].min()
    end = df["bucket_start"].max()

    # full 5-min index
    full_index = pd.date_range(start=start, end=end, freq="5min")

    df = (
        df.set_index("bucket_start")
          .reindex(full_index)
          .reset_index()
          .rename(columns={"index": "bucket_start"})
    )

    # numeric metrics -> 0 if missing
    numeric_cols = [
        "running_count", "queued_count",
        "scanned_mb", "spilled_mb", "exec_ms",
        "queue_pressure", "spill_pressure", "throughput_mb_s"
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    # deployment_type / pressure_level: forward-fill if present, else default
    if "deployment_type" in df.columns:
        df["deployment_type"] = df["deployment_type"].ffill().fillna("unknown")
    else:
        df["deployment_type"] = "unknown"

    if "pressure_level" in df.columns:
        df["pressure_level"] = df["pressure_level"].ffill()

    return df

@st.cache_data(show_spinner=False)
def load_data(path: str) -> pd.DataFrame:
    df = pd.read_csv(path)

    # Parse timestamps
    for col in ["bucket_start", "inserted_at"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    if "bucket_start" in df.columns:
        df = df.sort_values("bucket_start")

    # Ensure deployment_type exists
    if "deployment_type" not in df.columns:
        df["deployment_type"] = "unknown"

    # Ensure numeric columns exist
    for col in [
        "running_count", "queued_count", "scanned_mb", "spilled_mb", "exec_ms",
        "queue_pressure", "spill_pressure", "throughput_mb_s"
    ]:
        if col not in df.columns:
            df[col] = 0.0
        df[col] = pd.to_numeric(df[col], errors="coerce")

    return df.reset_index(drop=True)

def _x_enc(x: str):
    return alt.X(f"{x}:T", title=x) if x == "bucket_start" else alt.X(x, title=x)

def line_multi(df_in: pd.DataFrame, x: str, y_cols: list[str], title: str):
    cols = [c for c in y_cols if c in df_in.columns]
    if not cols:
        return None

    tmp = df_in.copy()
    for c in cols:
        tmp[c] = pd.to_numeric(tmp[c], errors="coerce")

    long_df = tmp[[x] + cols].melt(id_vars=[x], var_name="metric", value_name="value")

    return (
        alt.Chart(long_df)
        .mark_line(point=True)
        .encode(
            x=_x_enc(x),
            y=alt.Y("value:Q", title="value"),
            color=alt.Color("metric:N", title="metric"),
            tooltip=[
                alt.Tooltip(f"{x}:T" if x == "bucket_start" else x),
                "metric:N",
                "value:Q",
            ],
        )
        .properties(title=title, height=260)
        .interactive()
    )

def line_single(df_in: pd.DataFrame, x: str, y: str, title: str):
    if y not in df_in.columns:
        return None

    tmp = df_in.copy()
    tmp[y] = pd.to_numeric(tmp[y], errors="coerce")

    return (
        alt.Chart(tmp[[x, y]])
        .mark_line(point=True)
        .encode(
            x=_x_enc(x),
            y=alt.Y(f"{y}:Q", title=y),
            tooltip=[
                alt.Tooltip(f"{x}:T" if x == "bucket_start" else x),
                alt.Tooltip(f"{y}:Q"),
            ],
        )
        .properties(title=title, height=260)
        .interactive()
    )

# -----------------------------
# App
# -----------------------------
st.title("Live streaming charts (5-min buckets → 1 new row / 5 sec)")
st.caption("Shows a rolling 1-hour window. Missing 5-min buckets are filled with 0.")

# Controls
c1, c2, c3 = st.columns([1, 1, 3])
with c1:
    play = st.toggle("Play", value=True)
with c2:
    step_seconds = st.number_input("Step (seconds)", min_value=1, value=5)
with c3:
    st.caption("App refreshes every 1s; one new 5-min bucket is added every step interval (e.g. 5s).")

df = load_data(CSV_PATH)

# Filter by deployment_type (optional)
if "deployment_type" in df.columns:
    dep_values = ["(all)"] + sorted(df["deployment_type"].dropna().unique().tolist())
    dep = st.selectbox("deployment_type", dep_values, index=0)
    if dep != "(all)":
        df = df[df["deployment_type"] == dep].reset_index(drop=True)

# --- Streaming state ---
if "i" not in st.session_state:
    st.session_state.i = min(2, len(df))  # start with 2 points so lines show
if "last_step_time" not in st.session_state:
    st.session_state.last_step_time = time.time()

# Step forward every step_seconds
now = time.time()
if play and st.session_state.i < len(df):
    if now - st.session_state.last_step_time >= float(step_seconds):
        st.session_state.i += 1
        st.session_state.last_step_time = now

# Visible rows so far
live = df.iloc[: st.session_state.i].copy()

# Fill missing 5-minute timestamps with 0
live = fill_missing_5min_buckets(live)

# Rolling 1-hour window behind current playhead
WINDOW = pd.Timedelta(hours=1)
if "bucket_start" in live.columns and live["bucket_start"].notna().any():
    latest_ts = live["bucket_start"].max()
    cutoff = latest_ts - WINDOW
    live = live[live["bucket_start"] >= cutoff].copy()

# X axis
if "bucket_start" in live.columns and live["bucket_start"].notna().any():
    x_col = "bucket_start"
else:
    live["row_index"] = range(len(live))
    x_col = "row_index"

# KPIs
k1, k2, k3 = st.columns(3)
k1.metric("Rows shown (after fill + 1h window)", f"{len(live)}")

if len(live) > 0 and "throughput_mb_s" in live.columns:
    v = pd.to_numeric(live["throughput_mb_s"].iloc[-1], errors="coerce")
    if pd.notna(v):
        k2.metric("Latest throughput_mb_s", f"{v:.2f}")

if len(live) > 0 and "queue_pressure" in live.columns:
    v = pd.to_numeric(live["queue_pressure"].iloc[-1], errors="coerce")
    if pd.notna(v):
        k3.metric("Latest queue_pressure", f"{v:.3f}")

# Layout
r1c1, r1c2 = st.columns(2)
r2c1, r2c2 = st.columns(2)
r3c1, r3c2 = st.columns(2)

with r1c1:
    ch = line_multi(live, x_col, ["running_count", "queued_count"], "Counts")
    if ch is not None:
        st.altair_chart(ch, use_container_width=True)
    else:
        st.info("No running_count / queued_count.")

with r1c2:
    ch = line_multi(live, x_col, ["scanned_mb", "spilled_mb"], "MB scanned/spilled")
    if ch is not None:
        st.altair_chart(ch, use_container_width=True)
    else:
        st.info("No scanned_mb / spilled_mb.")

with r2c1:
    ch = line_single(live, x_col, "exec_ms", "Execution time (ms)")
    if ch is not None:
        st.altair_chart(ch, use_container_width=True)
    else:
        st.info("No exec_ms.")

with r2c2:
    ch = line_multi(live, x_col, ["queue_pressure", "spill_pressure"], "Pressures (missing buckets -> 0)")
    if ch is not None:
        st.altair_chart(ch, use_container_width=True)
    else:
        st.info("No queue_pressure / spill_pressure.")

with r3c1:
    ch = line_single(live, x_col, "throughput_mb_s", "Throughput (MB/s)")
    if ch is not None:
        st.altair_chart(ch, use_container_width=True)
    else:
        st.info("No throughput_mb_s.")

with r3c2:
    if "pressure_level" in live.columns and "bucket_start" in live.columns:
        tmp = live.copy()
        tmp["bucket_start"] = pd.to_datetime(tmp["bucket_start"], errors="coerce")
        tmp["bucket_end"] = tmp["bucket_start"] + pd.Timedelta(minutes=5)

        pl = tmp["pressure_level"]
        tmp["pressure_level"] = (
            pl.astype(str).str.strip().str.lower()
            .replace({"low": "Low", "medium": "Medium", "med": "Medium", "high": "High"})
        )

        tmp = tmp[tmp["pressure_level"].isin(["Low", "Medium", "High"])].dropna(subset=["bucket_start", "bucket_end"])
        tmp["band"] = "pressure_level"

        pressure_chart = (
            alt.Chart(tmp)
            .mark_rect()
            .encode(
                x=alt.X("bucket_start:T", title="bucket_start"),
                x2="bucket_end:T",
                y=alt.Y("band:N", title="", axis=alt.Axis(labels=False, ticks=False)),
                color=alt.Color("pressure_level:N", sort=["Low", "Medium", "High"]),
                tooltip=["bucket_start:T", "bucket_end:T", "pressure_level:N"],
            )
            .properties(title="Pressure level over time", height=120)
        )
        st.altair_chart(pressure_chart, use_container_width=True)
    else:
        st.info("Need pressure_level and bucket_start for pressure timeline.")

# Always refresh UI every 1 second while Play is ON
if play:
    time.sleep(1)
    st.rerun()
