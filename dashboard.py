from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

GOLD_ROOT = Path(__file__).resolve().parent / "data" / "gold"

st.set_page_config(page_title="Last.fm Top Music Trends", layout="wide")
st.title("Last.fm Top Music Trends")


@st.cache_data
def load_gold():
    con = duckdb.connect()
    return {
        "top_artists": con.execute(
            f"SELECT * FROM '{GOLD_ROOT}/top_artists_by_playcount.parquet'"
        ).df(),
        "tags_by_playcount": con.execute(
            f"SELECT * FROM '{GOLD_ROOT}/top_tags_by_playcount.parquet'"
        ).df(),
        "tags_by_artists": con.execute(
            f"SELECT * FROM '{GOLD_ROOT}/top_tags_by_artist_count.parquet'"
        ).df(),
        "track_diversity": con.execute(
            f"SELECT * FROM '{GOLD_ROOT}/artist_track_diversity.parquet'"
        ).df(),
        "efficient_artists": con.execute(
            f"SELECT * FROM '{GOLD_ROOT}/most_efficient_artists.parquet'"
        ).df(),
    }


data = load_gold()

artists_tab, genres_tab, insights_tab = st.tabs(["Artists", "Genres", "Track Insights"])

with artists_tab:
    st.subheader("Top Artists by Playcount")
    top_n = st.slider("Number of artists", 5, 50, 25, key="artists_slider")
    df = data["top_artists"].head(top_n).sort_values("playcount")
    fig = px.bar(
        df,
        x="playcount",
        y="artist_name",
        orientation="h",
        color="playcount",
        color_continuous_scale="Blues",
        labels={"playcount": "Total Plays", "artist_name": "Artist"},
    )
    fig.update_layout(coloraxis_showscale=False, yaxis_title=None)
    st.plotly_chart(fig, use_container_width=True)

    st.divider()
    st.subheader("Most Dedicated Fanbases (Plays per Listener)")
    df2 = data["efficient_artists"].dropna(subset=["plays_per_listener"])
    fig2 = px.bar(
        df2.sort_values("plays_per_listener"),
        x="plays_per_listener",
        y="artist_name",
        orientation="h",
        color="plays_per_listener",
        color_continuous_scale="Oranges",
        labels={"plays_per_listener": "Plays / Listener", "artist_name": "Artist"},
    )
    fig2.update_layout(coloraxis_showscale=False, yaxis_title=None)
    st.plotly_chart(fig2, use_container_width=True)

with genres_tab:
    st.subheader("Top Genres by Total Playcount")
    fig3 = px.bar(
        data["tags_by_playcount"].sort_values("total_playcount"),
        x="total_playcount",
        y="tag_name",
        orientation="h",
        color="total_playcount",
        color_continuous_scale="Purples",
        labels={"total_playcount": "Total Plays", "tag_name": "Genre"},
    )
    fig3.update_layout(coloraxis_showscale=False, yaxis_title=None)
    st.plotly_chart(fig3, use_container_width=True)

    st.divider()
    st.subheader("Top Genres by Artist Count")
    fig4 = px.bar(
        data["tags_by_artists"].sort_values("artist_count"),
        x="artist_count",
        y="tag_name",
        orientation="h",
        color="artist_count",
        color_continuous_scale="Greens",
        labels={"artist_count": "Number of Artists", "tag_name": "Genre"},
    )
    fig4.update_layout(coloraxis_showscale=False, yaxis_title=None)
    st.plotly_chart(fig4, use_container_width=True)

with insights_tab:
    st.subheader("Artist Track Diversity")
    st.caption("Bubble size = total playcount across top tracks. Hover for details.")
    df3 = data["track_diversity"].dropna()
    fig5 = px.scatter(
        df3,
        x="track_count",
        y="avg_track_playcount",
        size="top_tracks_playcount",
        hover_name="artist_name",
        color="top_tracks_playcount",
        color_continuous_scale="Reds",
        labels={
            "track_count": "Number of Top Tracks",
            "avg_track_playcount": "Avg Plays per Track",
            "top_tracks_playcount": "Total Playcount",
        },
    )
    fig5.update_layout(coloraxis_showscale=False)
    st.plotly_chart(fig5, use_container_width=True)

    st.divider()
    st.subheader("Raw Data")
    table_choice = st.selectbox(
        "Dataset",
        ["Top Artists", "Tags by Playcount", "Tags by Artist Count", "Track Diversity", "Efficient Artists"],
    )
    table_map = {
        "Top Artists": data["top_artists"],
        "Tags by Playcount": data["tags_by_playcount"],
        "Tags by Artist Count": data["tags_by_artists"],
        "Track Diversity": data["track_diversity"],
        "Efficient Artists": data["efficient_artists"],
    }
    st.dataframe(table_map[table_choice], use_container_width=True)
