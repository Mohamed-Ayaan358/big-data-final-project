"""Local dashboard of quote updates archived from Kafka into Parquet."""

import json

import pandas as pd
import streamlit as st
from helpers.market_links import saved_trade_links
from helpers.matching import compatible_outcomes
from helpers.sections import saved_pair_sections
from pipeline import PipelineJob
from settings import DATA_DIR

st.set_page_config(page_title="Cross-exchange monitor", page_icon="↔", layout="wide")
st.markdown(
    """<style>
.stApp {background:#0b1220;color:#e2e8f0}
[data-testid="stMetric"] {background:#152238;border:1px solid #283b55;border-radius:12px;padding:18px}
[data-testid="stMetricValue"] {font-size:1.6rem}
[data-testid="stMetricLabel"] p {white-space:normal; overflow:visible}
h1 {letter-spacing:-1px} .block-container {padding-top:2rem}
</style>""",
    unsafe_allow_html=True,
)
st.title("Cross-exchange monitor")
st.caption("Kalshi ↔ Polymarket · contract price comparisons")
history_path = DATA_DIR / "history"
st.sidebar.info(
    "Relational bets: a future feature to explore separately from equivalent-contract arbitrage."
)
st.sidebar.caption("Only real exchange data is shown. No orders are placed.")


@st.cache_resource
def pipeline_job():
    return PipelineJob()


job = pipeline_job()
section = st.selectbox("Section", ["sports", "politics", "all"])
st.caption("Filters saved pairs and selects the section for the next discovery run.")


@st.fragment(run_every="3s")
def pipeline_status():
    start_column, stop_column = st.columns(2)
    if start_column.button("Start live updates", disabled=job.running):
        job.stopped = False
        job.start(section)
        st.rerun()
    if stop_column.button("Stop live updates", disabled=not job.running):
        job.stopped = True
        job.stop()
        st.rerun()
    if job.running:
        st.info("Pipeline running: discovering pairs or refreshing prices.")
    elif getattr(job, "stopped", False):
        st.info("Live updates stopped.")
    elif job.process is not None and job.process.returncode:
        st.error("The pipeline stopped. Check the run details below.")
    with st.expander("Run details"):
        st.code(job.recent_log() or "No run started yet.", language="text")


pipeline_status()


def load_history(directory):
    """Read only new/changed files and keep the latest comparisons in memory."""
    cache_key = str(directory.resolve())
    cache = st.session_state.setdefault("history_cache", {})
    entry = cache.setdefault(cache_key, {"files": {}, "latest": pd.DataFrame()})
    incoming = []
    for file in directory.glob("*.parquet"):
        info = file.stat()
        signature = (info.st_mtime_ns, info.st_size)
        if entry["files"].get(str(file)) == signature:
            continue
        rows = pd.read_parquet(file)
        rows = rows[rows["record_type"] == "comparison"]
        if not rows.empty:
            data = pd.json_normalize(rows["data_json"].map(json.loads))
            data["received_at"] = pd.to_datetime(
                rows["recorded_at"].to_numpy(), utc=True
            )
            incoming.append(data)
        entry["files"][str(file)] = signature
    if incoming:
        frames = ([entry["latest"]] if not entry["latest"].empty else []) + incoming
        entry["latest"] = (
            pd.concat(frames, ignore_index=True)
            .sort_values("received_at", kind="stable")
            .drop_duplicates(["match_id", "buy_yes_exchange"], keep="last")
        )
    return entry["latest"].copy()


@st.fragment(run_every="3s")
def monitor():
    history = load_history(history_path)
    if not history.empty:
        history = history[
            history.apply(lambda row: compatible_outcomes(row.to_dict()), axis=1)
        ]
    if not history.empty:
        # Older comparisons lacked a section; recover it from saved event API tags.
        lookup = saved_pair_sections(DATA_DIR)
        if "section" not in history.columns:
            history["section"] = None
        history["section"] = history["section"].where(
            history["section"].isin(["sports", "politics"]),
            history["match_id"].map(lookup).fillna("unknown"),
        )
        if section != "all":
            history = history[history["section"] == section]
    if history.empty:
        label = section.title() if section != "all" else "any section"
        st.info(f"No saved comparisons for {label}. Start live updates to search it.")
        return
    latest = (
        history.sort_values("received_at")
        .drop_duplicates(["match_id", "buy_yes_exchange"], keep="last")
        .copy()
    )
    # Age checks continue to apply after the screen refreshes, even if producers stop.
    elapsed = (pd.Timestamp.now(tz="UTC") - latest["received_at"]).dt.total_seconds()
    latest["live_candidate"] = latest["is_candidate"].fillna(False) & (
        (elapsed + latest["max_fetch_age_seconds"]) <= 120
    )
    first, second, third = st.columns(3)
    first.metric("Matched pairs observed", latest["match_id"].nunique())
    second.metric("Fresh candidate directions", int(latest["live_candidate"].sum()))
    third.metric(
        "Last received (UTC)", latest["received_at"].max().strftime("%H:%M:%S")
    )
    st.caption(
        "A candidate means a positive calculated spread, not an instruction to bet. "
        "Settlement equivalence is unverified; NO asks are inferred from YES bids. "
        "The cost buffer is configurable and is not an exchange fee calculation."
    )
    choices = {
        key: f"{group.iloc[0]['kalshi_yes_label'] or 'Unlabelled'} — {group.iloc[0]['kalshi_title']}"
        for key, group in latest.groupby("match_id")
    }
    labels = {f"{label} [{key[:8]}]": key for key, label in choices.items()}
    selection = st.selectbox("Inspect a particular contract pair", list(labels))
    selected = labels[selection]
    pair = latest[latest["match_id"] == selected]
    links = saved_trade_links(DATA_DIR).get(selected, {})
    for _, row in pair.iterrows():
        with st.container(border=True):
            st.subheader(
                f"Buy {row['buy_yes_exchange']} YES + {row['buy_no_exchange']} NO"
            )
            if row["quote_error"]:
                st.markdown("**Unavailable — a current quote could not be fetched**")
            elif not row["live_candidate"] and (
                (pd.Timestamp.now(tz="UTC") - row["received_at"]).total_seconds()
                + row["max_fetch_age_seconds"]
                > 120
            ):
                st.markdown("**Stale — waiting for a fresh quote**")
            elif row["live_candidate"]:
                st.markdown("**YES — potential candidate**")
            else:
                st.markdown("**NO — screening checks not met**")
            buttons = st.columns(2)
            for column, exchange, side in (
                (buttons[0], row["buy_yes_exchange"], "YES"),
                (buttons[1], row["buy_no_exchange"], "NO"),
            ):
                url = row.get(f"{exchange}_trade_url")
                if not isinstance(url, str) or not url:
                    url = links.get(f"{exchange}_trade_url")
                label = f"Open {exchange.title()} — {side}"
                if url:
                    column.link_button(label, url)
                else:
                    column.button(
                        label, disabled=True, key=f"{selected}-{exchange}-{side}"
                    )
            st.caption(
                "Opens the market page. Select the displayed outcome and side there."
            )
            price_metrics = [
                ("YES ask", "buy_yes_ask"),
                ("Implied NO ask", "buy_no_ask"),
                ("Combined cost", "total_cost"),
                ("Spread after buffer", "spread_after_buffer"),
            ]
            for start in (0, 2):
                columns = st.columns(2)
                for column, (label, key) in zip(
                    columns, price_metrics[start : start + 2]
                ):
                    value = row[key]
                    column.metric(
                        label, "Unavailable" if pd.isna(value) else f"${value:.4f}"
                    )
            st.caption(
                f"Match status: {row['match_status']} · similarity: {row['cosine_similarity']:.3f} · "
                f"size: {'Unavailable' if pd.isna(row['top_size']) else row['top_size']} · quote error: {row['quote_error'] or 'none'}"
            )
    st.subheader("All directions")
    st.dataframe(
        latest[
            [
                "kalshi_yes_label",
                "polymarket_yes_label",
                "buy_yes_exchange",
                "buy_no_exchange",
                "total_cost",
                "gross_spread",
                "match_status",
            ]
        ],
        hide_index=True,
        width="stretch",
    )
    with st.expander("JSON records as a DataFrame"):
        st.dataframe(latest.drop(columns=["live_candidate"]), hide_index=True)
        st.json(json.loads(history.iloc[-1].drop(labels=["received_at"]).to_json()))


monitor()
