"""Streamlit dashboard. Run it with: streamlit run src/streamsight/dashboard.py"""

import altair as alt
import pandas as pd
import psycopg
import streamlit as st

from streamsight.config import Settings
from streamsight.store import Store

LINE = "#257de0"
LIMIT = "#dc3c3d"
REFRESH_SECONDS = 5


def zone_chart(data: pd.DataFrame, highest: float) -> alt.LayerChart:
    """Average people per window for one zone, with its crowding limit."""
    x = alt.X("window_start:T", title="Window start (UTC)", axis=alt.Axis(format="%H:%M:%S"))
    y = alt.Y("avg_people:Q", title="Average people", scale=alt.Scale(domain=[0, highest]))
    tooltip = [
        alt.Tooltip("window_start:T", title="Window start", format="%Y-%m-%d %H:%M:%S"),
        alt.Tooltip("avg_people:Q", title="Average people", format=".2f"),
        alt.Tooltip("peak_people:Q", title="Peak people"),
        alt.Tooltip("frames:Q", title="Frames"),
    ]
    base = alt.Chart(data)
    line = base.mark_line(color=LINE, strokeWidth=2).encode(x=x, y=y)
    points = base.mark_circle(color=LINE, size=64, opacity=1).encode(x=x, y=y, tooltip=tooltip)
    limit = base.mark_rule(color=LIMIT, strokeDash=[5, 4]).encode(y="max(crowd_threshold):Q")
    chart: alt.LayerChart = (limit + line + points).properties(height=230)
    return chart


@st.fragment(run_every=REFRESH_SECONDS)
def live_view(store: Store, windows: int) -> None:
    try:
        rows = store.recent_metrics(windows)
        rejected = store.rejected_summary()
    except psycopg.errors.UndefinedTable:
        st.info("Waiting for the stream job to create its tables.")
        return
    except psycopg.OperationalError:
        st.error("Cannot reach PostgreSQL. Trying again in a few seconds.")
        return
    if not rows:
        st.info("No finished window yet. Allow about a minute after the video starts.")
        return

    data = pd.DataFrame(rows)
    # Altair would show aware times in the browser's zone. Naive values are shown as they are.
    for column in ("window_start", "window_end"):
        data[column] = pd.to_datetime(data[column], utc=True).dt.tz_localize(None)
    latest = data["window_start"].max()
    zones = list(data.groupby(["camera_id", "zone_id"], sort=True))
    highest = float(max(data["avg_people"].max(), data["crowd_threshold"].max())) + 1

    st.caption(f"Latest finished window: {latest:%Y-%m-%d %H:%M:%S} UTC")
    for start in range(0, len(zones), 3):
        columns = st.columns(3)
        for card, ((camera, zone), history) in zip(columns, zones[start : start + 3]):  # noqa: B905
            newest = history.iloc[-1]
            with card, st.container(border=True):
                st.metric(f"{zone} ({camera})", f"{newest.avg_people:.1f} people")
                state = "🔴 Crowded" if newest.crowded else "🟢 Normal"
                st.markdown(
                    f"{state} · peak {newest.peak_people} · limit {newest.crowd_threshold:g}"
                )
                st.altair_chart(zone_chart(history, highest), width="stretch")
    st.caption("Blue: average people per window. Dashed red: crowding limit of the zone.")

    left, right = st.columns([2, 1])
    with left:
        st.subheader("Crowding alerts")
        alerts = data[data["crowded"]].sort_values("window_start", ascending=False)
        if alerts.empty:
            st.write("None in the windows shown.")
        else:
            st.dataframe(
                alerts[["window_start", "zone_id", "avg_people", "peak_people", "crowd_threshold"]],
                hide_index=True,
                width="stretch",
                column_config={
                    "window_start": st.column_config.DatetimeColumn(
                        "Window start (UTC)", format="YYYY-MM-DD HH:mm:ss"
                    ),
                    "zone_id": "Zone",
                    "avg_people": st.column_config.NumberColumn("Average", format="%.2f"),
                    "peak_people": "Peak",
                    "crowd_threshold": st.column_config.NumberColumn("Limit", format="%g"),
                },
            )
    with right:
        st.subheader("Rejected messages")
        if rejected:
            st.dataframe(
                pd.DataFrame(rejected),
                hide_index=True,
                width="stretch",
                column_config={"error": "Reason", "events": "Events"},
            )
        else:
            st.write("None.")


def main() -> None:
    st.set_page_config(page_title="streamsight", page_icon="📹", layout="wide")
    st.title("streamsight")
    st.write("People per zone, counted with YOLO, Kafka and Spark.")
    windows = st.select_slider("Windows to show", options=[10, 30, 60, 180], value=30)
    live_view(Store(Settings.from_env().database_url), windows)


main()
