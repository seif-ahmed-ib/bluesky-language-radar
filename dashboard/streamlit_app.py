"""Local, read-only views of the existing Spark output."""
import argparse
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from reader import SOURCES, age, aggregates, export_csv, progress, provenance, timestamp

PALETTE = ["#64A9FC", "#70DBCE", "#F4C66A", "#BFADFF", "#FD91AA", "#A9D588"]
LANGUAGES = {"ar": "Arabic", "de": "German", "en": "English", "es": "Spanish",
             "fr": "French", "it": "Italian", "ja": "Japanese", "ko": "Korean",
             "pt": "Portuguese", "ru": "Russian", "tr": "Turkish", "zh": "Chinese"}


def name(code):
    return f"{LANGUAGES[code]} ({code})" if code in LANGUAGES else code


def utc(window):
    return f"{window[0]} – {window[1][11:]} UTC"


st.set_page_config(page_title="Bluesky Language Radar", layout="wide", initial_sidebar_state="collapsed")
parser = argparse.ArgumentParser()
source_group = parser.add_mutually_exclusive_group(required=True)
source_group.add_argument("--demo", action="store_true")
source_group.add_argument("--output", type=Path)
parser.add_argument("--source", choices=("auto", *SOURCES), default="auto")
parser.add_argument("--mode", choices=("complete", "append"), default="complete")
args = parser.parse_args()
directory = Path(__file__).parent / "fixtures" if args.demo else args.output.resolve()
if not args.demo and not directory.is_relative_to(Path.home() / "blr-runtime"):
    st.error("Choose an aggregate output directory under the private WSL runtime root.")
    st.stop()

st.title("Bluesky Language Radar")
st.caption("Language counts and per-post shares from Spark Structured Streaming")
with st.sidebar:
    st.subheader("View controls")
    refresh = st.toggle("Automatic refresh", value=not args.demo, key="auto")
    interval = st.selectbox("Refresh interval", [5, 10, 30, 60], format_func=lambda n: f"{n} seconds", key="interval")
    paused = st.toggle("Pause visualization", key="paused")
    st.caption("Refresh and filters affect this dashboard only.")


def read():
    try:
        data = aggregates(directory, args.mode)
        label = provenance(data["profile"], "synthetic" if args.demo else args.source)
    except FileNotFoundError:
        return None, None, None, "Waiting for the first Spark aggregate snapshot."
    except (OSError, ValueError, KeyError, TypeError, RecursionError, OverflowError):
        return None, None, None, "The aggregate snapshot is invalid or unreadable."
    try:
        telemetry = progress(directory)
    except (OSError, ValueError, KeyError, TypeError, RecursionError, OverflowError):
        telemetry = None
    return data, label, telemetry, None


def chart(fig, *, height):
    fig.update_layout(height=height, margin=dict(l=5, r=15, t=15, b=5),
                      paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                      font_color="#EEF4FF", legend_title_text="")
    fig.update_xaxes(gridcolor="#273D58", zeroline=False)
    fig.update_yaxes(gridcolor="#273D58", zeroline=False)
    return fig


@st.fragment(run_every=interval if refresh and not paused else None)
def dashboard():
    if not paused or "view" not in st.session_state:
        st.session_state.view = read()
    data, label, telemetry, message = st.session_state.view
    if paused:
        st.badge("Visualization paused", color="orange")
    if data is None:
        if message.startswith("Waiting"):
            st.info(message)
        else:
            st.error(message)
        return

    freshness = "Static fixture" if args.demo else age(timestamp(data["time_utc"]))
    color = "green" if freshness == "Fresh" else "gray" if args.demo else "orange"
    st.markdown(f":blue-badge[{label}] :gray-badge[{args.mode.title()} · {data['stage']}] "
                f":{color}-badge[{freshness} · aggregates]")
    st.caption(f"Last aggregate update {timestamp(data['time_utc']):%Y-%m-%d %H:%M:%S UTC} · Batch {data['batch']}")
    if not data["rows"]:
        st.info("Spark has written a snapshot with no language aggregates.")
        return

    frame = pd.DataFrame(data["rows"])
    windows = sorted({(row["start_utc"], row["end_utc"]) for row in data["rows"]})
    with st.container(horizontal=True, vertical_alignment="bottom"):
        selected = st.selectbox("Time window", [None, *reversed(windows)],
                                format_func=lambda w: utc(w) if w else "All retained windows",
                                key="window", width=300)
        search = st.text_input("Search languages", placeholder="English or en", key="search", width=240).strip()
        top = st.select_slider("Top languages", options=[5, 8, 10, 15, 20], value=8, key="top", width=190)

    scoped = frame if selected is None else frame[frame.start_utc.eq(selected[0])]
    active = selected or windows[-1]
    last = scoped[scoped.start_utc.eq(active[0])].sort_values(["count", "language"], ascending=[False, True])
    with st.container(horizontal=True):
        totals = scoped.drop_duplicates(["start_utc", "end_utc"]).posts
        st.metric("Processed posts · selected scope", f"{sum(map(int, totals)):,}", border=True)
        st.metric("Detected languages", scoped.language.nunique(), border=True)
        st.metric("Top language · active window", name(last.iloc[0].language), border=True)
        st.metric("Active window · UTC", f"{active[0][11:16]} – {active[1][11:16]}", border=True)
    st.caption("A multilingual post contributes to each of its languages. Shares can sum to more than 100%. "
               "Manual posts, when present, share the pipeline denominator. These snapshots do not split them out.")

    filtered = scoped.assign(language_label=scoped.language.map(name))
    if search:
        filtered = filtered[filtered.language_label.str.contains(search, case=False, regex=False)]
    if filtered.empty:
        st.info("No languages match the selected filters.")
    else:
        ranking = filtered[filtered.start_utc.eq(active[0])].sort_values(
            ["count", "language"], ascending=[False, True]).head(top)
        chart_languages = ranking.language.tolist()
        if not chart_languages:
            chart_languages = filtered.groupby("language").size().nlargest(top).index.tolist()
        timeline = filtered[filtered.language.isin(chart_languages)].sort_values("start_utc")
        left, right = st.columns([1, 1.18], gap="medium")
        with left:
            with st.container(border=True):
                st.subheader("Language ranking")
                st.caption(f"Active window · {utc(active)}")
                if ranking.empty:
                    st.caption("The matching languages are outside the active window.")
                else:
                    fig = px.bar(ranking.iloc[::-1], x="share_percent", y="language_label", orientation="h",
                                 text="share_percent", hover_data={"count": True, "posts": True},
                                 color_discrete_sequence=[PALETTE[0]],
                                 labels={"share_percent": "Share of posts (%)", "language_label": ""})
                    fig.update_traces(texttemplate="%{text:.2f}%", textposition="outside", cliponaxis=False)
                    fig.update_xaxes(range=[0, 110], ticksuffix="%")
                    fig.update_yaxes(automargin=True)
                    figure = chart(fig, height=325)
                    figure.update_layout(margin=dict(l=95, r=22, t=15, b=35))
                    st.plotly_chart(figure, theme=None, width="stretch",
                                    alt="Active-window languages ranked by the share of posts containing each language.")
        with right:
            with st.container(border=True):
                st.subheader("Share across windows")
                st.caption("Per-post percentages in the selected time range")
                fig = px.line(timeline, x="start_utc", y="share_percent", color="language_label", markers=True,
                              color_discrete_sequence=PALETTE,
                              labels={"share_percent": "Share of posts (%)", "start_utc": "Window start · UTC",
                                      "language_label": "Language"})
                fig.update_xaxes(type="date", tickformat="%H:%M")
                fig.update_yaxes(range=[0, 100], ticksuffix="%")
                fig.update_layout(legend=dict(orientation="h", y=-0.26))
                fig.update_yaxes(automargin=True)
                figure = chart(fig, height=325)
                figure.update_layout(margin=dict(l=55, r=14, t=15, b=55))
                st.plotly_chart(figure, theme=None, width="stretch",
                                alt="Spark language shares by event-time window, with a series for each displayed language.")

        st.subheader("Language breakdown")
        detail = filtered.sort_values(["start_utc", "count", "language"], ascending=[False, False, True])
        display = detail[["language_label", "start_utc", "end_utc", "count", "posts", "share_percent"]]
        st.dataframe(display, hide_index=True, width="stretch", height=246,
                     alt="Language counts, post denominators and shares for the selected filters.",
                     column_config={"language_label": "Language", "start_utc": "Start · UTC", "end_utc": "End · UTC",
                                    "count": "Tagged posts", "posts": "Window posts",
                                    "share_percent": st.column_config.NumberColumn("Share (%)", format="%.2f")})
        csv = export_csv(detail.to_dict("records"))
        st.download_button("Export aggregate CSV", csv, "language-aggregates.csv", "text/csv", on_click="ignore")

    st.subheader("Pipeline monitoring")
    with st.container(horizontal=True):
        with st.container(border=True, width=260):
            st.markdown("**Ingress · NiFi / Python**")
            st.caption("Adapter health and delivery counters unavailable in Spark snapshots.")
        with st.container(border=True, width=260):
            st.markdown("**Kafka · partition 0**")
            head = telemetry["head"] if telemetry else None
            lag = telemetry["lag"] if telemetry else None
            st.caption(f"Log end {head:,} · Offset lag {lag:,}" if head is not None else
                       "Broker health, log end and lag unavailable.")
        with st.container(border=True, width=260):
            st.markdown("**Spark Structured Streaming**")
            if telemetry:
                st.caption(f"{age(telemetry['time'])} progress · Processed end {telemetry['end']:,}")
            else:
                st.caption("Progress and processed offset unavailable.")
        with st.container(border=True, width=260):
            st.markdown("**Dashboard snapshot**")
            st.caption(f"{freshness} · {'Paused' if paused else 'Automatic refresh' if refresh else 'Manual refresh'}")


dashboard()
