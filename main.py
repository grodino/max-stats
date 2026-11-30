from pprint import pprint
import json
import re
from urllib.request import urlopen
from pathlib import Path
from datetime import datetime, timedelta

import typer
import polars as pl
import altair as alt

MAXJEUNE_DATA_URL = "https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/tgvmax/exports/csv"
STATIONS_DATA_URL = "https://raw.githubusercontent.com/trainline-eu/stations/refs/heads/master/stations.csv"
# Simplified outline of metropolitan France (IGN Admin Express, Licence Ouverte)
FRANCE_GEOJSON_URL = "https://raw.githubusercontent.com/gregoiredavid/france-geojson/master/metropole-version-simplifiee.geojson"
# Shape and maximum speed of each section of the French rail network (SNCF Réseau)
RAIL_LINES_URL = "https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/vitesse-maximale-nominale-sur-ligne/exports/geojson"
DATA_FOLDER = Path("data")
SCHEMA = {"date": pl.Date, "request_date": pl.Datetime}
TRAIN = [
    "date",
    "train_no",
    "origine_iata",
    "destination_iata",
    "heure_depart",
    "heure_arrivee",
]
IATA_MATCH = {"FRPAZ": "FRESB", "FRPNO": "FRCCP"}
HAS_SEAT = pl.col("od_happy_card") == "OUI"
REQUEST_DAY = pl.col("request_date").dt.date()
# Departure and arrival times are "HH:MM" strings in the raw CSV files
PARSE_TIMES = pl.col("heure_depart", "heure_arrivee").str.to_time("%H:%M")


app = typer.Typer()

MAXJEUNE_FOLDER = DATA_FOLDER / "maxjeune"
# Tables computed by the analysis commands (not versioned)
GENERATED_FOLDER = DATA_FOLDER / "generated"

pl.Config.set_tbl_cols(-1)

# Color scheme shared by all the figures: a sequential ramp of a single hue
# (light to dark, for heatmaps and maps), a step of that ramp as the main
# series color, a gray for context series and an accent hue for highlighted
# marks.
THEME = {
    "ramp": ["#eef4fb", "#c6dbf2", "#8fb8e6", "#4f8fd2", "#2266b0", "#0b3a75"],
    "main": "#2266b0",
    "context": "#9aa1ab",
    "accent": "#e8662a",
}
# Neutral colors, shared by all schemes
INK = "#1f2328"  # titles
MUTED = "#57606a"  # labels, notes
GRID = "#e6e8eb"
NO_DATA = "#eceae6"  # land without data on the map
BORDER = "#8c8a85"
FONT = "Helvetica Neue, Helvetica, Arial, Liberation Sans, sans-serif"


@alt.theme.register("max_stats", enable=True)
def altair_theme() -> alt.theme.ThemeConfig:
    """Altair style of all the figures (reads `THEME` when a chart is saved)."""
    return {
        "config": {
            "background": "white",
            "font": FONT,
            "view": {"stroke": None},
            "title": {
                "color": INK,
                "fontSize": 14,
                "fontWeight": 600,
                "anchor": "start",
                "offset": 12,
            },
            "axis": {
                "labelColor": MUTED,
                "labelFontSize": 11,
                "titleColor": MUTED,
                "titleFontSize": 11,
                "titleFontWeight": "normal",
                "gridColor": GRID,
                "domainColor": BORDER,
                "tickColor": BORDER,
            },
            "legend": {
                "orient": "top",
                "labelColor": INK,
                "labelFontSize": 11,
                "titleColor": MUTED,
                "titleFontSize": 11,
                "titleFontWeight": "normal",
            },
            "range": {"category": [THEME["main"], THEME["context"], THEME["accent"]]},
        }
    }


def matplotlib_style() -> dict:
    """Matplotlib rcParams matching `altair_theme`."""
    return {
        "font.family": "sans-serif",
        "font.sans-serif": ["Helvetica Neue", "Helvetica", "Arial", "Liberation Sans", "DejaVu Sans"],
        "text.color": INK,
        "axes.titlecolor": INK,
        "axes.titlesize": 12,
        "axes.titleweight": 600,
        "axes.labelcolor": MUTED,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "xtick.labelcolor": MUTED,
        "ytick.labelcolor": MUTED,
    }


def scan_files(apply_trip_filters: bool = False) -> pl.LazyFrame:
    """Read and parse all Max Jeune CSV files. Optionally apply filters."""

    data = pl.scan_parquet(
        MAXJEUNE_FOLDER / "*.parquet", include_file_paths="file_path"
    ).with_columns(
        has_seat=HAS_SEAT,
        days_to_trip=(pl.col("date") - pl.col("request_date")).dt.total_days(),
    )

    if apply_trip_filters:
        data = data.filter(
            *trip_filters(name="origine"), *trip_filters(name="destination")
        )

    return data


def read_remote_csv(url: str, **kwargs) -> pl.DataFrame:
    """Download a CSV file and read it with ``pl.read_csv(**kwargs)``.

    Since polars 2, ``pl.read_csv(url)`` reads through object-store, which
    requires a Content-Length header that the SNCF export API does not send.
    """
    with urlopen(url) as response:
        return pl.read_csv(response.read(), **kwargs)


def generated_file(name: str) -> Path:
    """Path of a generated table in `GENERATED_FOLDER`, creating the folder."""
    GENERATED_FOLDER.mkdir(parents=True, exist_ok=True)
    return GENERATED_FOLDER / name


def dated_file(folder: Path, request_date: datetime) -> Path:
    """Path of the parquet file holding the data requested at `request_date`.

    Files are named after the request date (`YYYY-MM-DD.parquet`). If a file
    already exists for that day (e.g. a delayed scrape that ran after
    midnight), a suffix is added (`YYYY-MM-DD_2.parquet`, ...) so that no data
    is overwritten.
    """
    stem = request_date.strftime("%Y-%m-%d")
    path = folder / f"{stem}.parquet"
    suffix = 2
    while path.exists():
        path = folder / f"{stem}_{suffix}.parquet"
        suffix += 1

    return path


def trip_filters(name="name", axe="axe"):
    """Filters to remove trips that have an inconsistent name or are oustide of
    MAXJEUNE scope

    - Some origins/destinations are described as TBD, then with a name in the
      files. I remove pairs with TBD as name.
    - Some origin/destinations are empty strings.I remove them.
    - Some origins/destinations correspond to buses. I remove them.
    - Some origins/destinations correspond to international train stations. I
      remove them.
    """
    return (
        ~pl.col(name).is_in(["TBD", ""]),
        ~pl.col(axe).is_in(["AUTOCAR SNCF", "INTERNATIONAL"]),
    )


def requested_days() -> pl.LazyFrame:
    """Days (``request_date`` column) with at least one downloaded file."""
    return scan_files().select(request_date=REQUEST_DAY).unique()


def has_missing_requests():
    """Find requests that are missing in the downloaded data.

    ``n_missing_days`` counts the gaps between consecutive requested days.
    """
    day = pl.col("request_date")
    return (
        requested_days()
        .select(
            n_requested_days=pl.len(),
            n_missing_days=(day.sort().diff().dt.total_days() > 1).sum(),
            requests_start=day.min(),
            requests_end=day.max(),
        )
        .collect(engine="streaming")
        .row(0, named=True)
    )


def missing_request_days() -> pl.DataFrame:
    """Days between the first and last request without any downloaded data."""
    requested = requested_days()
    day = pl.col("request_date")

    return (
        requested.select(
            request_date=pl.date_range(day.min(), day.max(), interval="1d")
        )
        .join(requested, on="request_date", how="anti")
        .sort("request_date")
        .collect(engine="streaming")
    )


# Size of the side by side panels of the README figure
README_PLOT = {"width": 300, "height": 220}
README_MAP = {"width": 320, "height": 320}


def plot_n_trains_availability() -> alt.Chart:
    """Plot the number of available trips in the next 30 days at each request date"""

    # Create the chart
    n_available_trips = (
        scan_files(apply_trip_filters=True)
        .group_by("request_date")
        .agg(disponible=pl.col("has_seat").sum(), total=pl.len())
        .unpivot(on=["disponible", "total"], index="request_date")
        .sort("variable", "request_date")
        .collect(engine="streaming")
    )

    alt.renderers.enable("browser")
    color = alt.Color(
        "variable",
        scale=alt.Scale(
            domain=["disponible", "total", "jour manquant"],
            range=[THEME["main"], THEME["context"], THEME["accent"]],
        ),
    ).legend(title=None)
    lines = (
        alt.Chart(n_available_trips)
        .mark_line()
        .encode(
            x=alt.X(
                "request_date",
                title="Date de la recherche",
                axis=alt.Axis(format="%b %Y"),
            ),
            y=alt.Y("value", title="Nombre de trajets"),
            color=color,
        )
    )

    # Mark the days without any request as red dots on the x axis
    missing_ticks = (
        alt.Chart(
            missing_request_days().with_columns(
                variable=pl.lit("jour manquant")
            )
        )
        .mark_point(filled=True, size=30, opacity=0.9)
        .encode(
            x=alt.X("request_date"),
            y=alt.datum(0),
            color=color,
        )
    )

    plot = alt.layer(
        lines,
        missing_ticks,
        **README_PLOT,
    )

    return plot


def minutes_of_day(column: str) -> pl.Expr:
    """Minutes since midnight of a time column."""
    return pl.col(column).dt.hour().cast(pl.Int32) * 60 + pl.col(column).dt.minute()


def rail_network_segments() -> pl.DataFrame:
    """Number of trains running between each pair of consecutive stops.

    The dataset lists origin/destination pairs sold on a train, not its route,
    and not every pair is sold (e.g. night trains only sell trips to Paris
    from their southern stops). The route of a train is rebuilt from the
    times of all its stops: departure time at an origin, arrival time at a
    destination, counted from the departure of its longest trip (the first
    stop) so that trains running past midnight are ordered correctly.
    Segments are undirected (``station_a`` < ``station_b``) and ``trains``
    counts distinct (``date``, ``train_no``) over all the snapshots. Filtered
    trips (``trip_filters``) are dropped.

    Files are processed one at a time: the unique legs of the whole history do
    not fit in the memory of the CI runner.
    """
    train = ["date", "train_no"]
    day = 24 * 60

    def file_segments(file: Path) -> pl.DataFrame:
        legs = (
            pl.scan_parquet(file)
            .filter(*trip_filters(name="origine"), *trip_filters(name="destination"))
            .select(
                *train,
                "origine_iata",
                "destination_iata",
                departure=minutes_of_day("heure_depart"),
                arrival=minutes_of_day("heure_arrivee"),
            )
            .with_columns(
                start=pl.col("departure")
                .sort_by((pl.col("arrival") - pl.col("departure")) % day)
                .last()
                .over(train)
            )
        )
        stops = pl.concat(
            [
                legs.select(*train, "start", station="origine_iata", time="departure"),
                legs.select(*train, "start", station="destination_iata", time="arrival"),
            ]
        )
        return (
            stops.group_by(*train, "station")
            .agg(offset=((pl.col("time") - pl.col("start")) % day).min())
            .sort(*train, "offset", "station")
            .with_columns(next_stop=pl.col("station").shift(-1).over(train))
            .drop_nulls("next_stop")
            .select(
                *train,
                station_a=pl.min_horizontal("station", "next_stop"),
                station_b=pl.max_horizontal("station", "next_stop"),
            )
            .unique()
            .collect()
        )

    # The same train is listed in ~30 snapshots: deduplicate along the way
    segments = pl.DataFrame()
    batch = []
    files = sorted(MAXJEUNE_FOLDER.glob("*.parquet"))
    for i, file in enumerate(files):
        batch.append(file_segments(file))
        if len(batch) == 50 or i == len(files) - 1:
            segments = pl.concat([segments, *batch], how="diagonal").unique()
            batch = []

    return segments.group_by("station_a", "station_b").agg(trains=pl.len())


def to_km(lonlat):
    """Equirectangular projection of (longitude, latitude) rows to km, fine
    for distances within France."""
    import numpy as np

    lonlat = np.asarray(lonlat, dtype=float)
    return lonlat * [111.2 * np.cos(np.radians(46.5)), 111.2]


def rail_graph(max_junction_gap_km: float = 0.5):
    """Graph of the rail network (from ``download-aux``).

    Nodes are the vertices of the track shapes, edges join consecutive
    vertices and weigh the travel time at the maximum speed of the section.
    Sections that meet at a junction do not always share a vertex: the end of
    a section is joined to the nearest vertex of another section closer than
    ``max_junction_gap_km``.

    Returns the (longitude, latitude) of each node and the edges as a dict
    ``(node, node) -> hours`` (smallest node first).
    """
    import numpy as np
    from scipy.spatial import KDTree

    features = json.loads((DATA_FOLDER / "rail_lines.geojson").read_text())["features"]
    nodes: dict[tuple[float, float], int] = {}
    node_sections: list[set[int]] = []
    speeds: dict[tuple[int, int], float] = {}
    ends = []
    for section, feature in enumerate(features):
        ids = []
        for lon, lat in feature["geometry"]["coordinates"]:
            node = nodes.setdefault((round(lon, 5), round(lat, 5)), len(nodes))
            if node == len(node_sections):
                node_sections.append(set())
            node_sections[node].add(section)
            ids.append(node)
        ends += [ids[0], ids[-1]]
        speed = float(feature["properties"]["v_max"])
        for u, v in zip(ids, ids[1:]):
            if u != v:
                edge = (min(u, v), max(u, v))
                speeds[edge] = max(speed, speeds.get(edge, 0))

    lonlat = np.array(list(nodes))
    xy = to_km(lonlat)
    tree = KDTree(xy)
    for end in ends:
        distances, neighbors = tree.query(xy[end], k=20, distance_upper_bound=max_junction_gap_km)
        for distance, neighbor in zip(distances, neighbors):
            if neighbor < len(xy) and not node_sections[neighbor] & node_sections[end]:
                speeds.setdefault((min(end, neighbor), max(end, neighbor)), 30.0)
                break

    pairs = np.array(list(speeds))
    hours = np.linalg.norm(xy[pairs[:, 0]] - xy[pairs[:, 1]], axis=1) / np.array(list(speeds.values()))
    return lonlat, dict(zip(map(tuple, pairs.tolist()), hours.tolist()))


def route_segments(segments: pl.DataFrame, max_snap_km: float = 3.0) -> list[dict]:
    """Route each segment between consecutive stops along the rail tracks.

    ``segments`` has ``station_a``, ``station_b``, ``trains`` and the
    coordinates of both stations. Each segment follows the fastest path
    between the tracks nearest to its stations, and its trains are added to
    each piece of track on that path: trains sharing tracks add up instead of
    being drawn as parallel lines.

    Some stations are farther than ``max_snap_km`` from the tracks: abroad,
    or on the few lines missing from the rail lines dataset (e.g. Arcachon).
    A straight line joins them to their nearest track. Segments with both
    stations off the tracks, or that cannot be routed, are straight lines.

    Returns GeoJSON ``LineString`` features with a ``trains`` property, one
    for each stretch of track (or straight line) with the same number of
    trains.
    """
    import numpy as np
    from scipy.sparse import coo_array
    from scipy.sparse.csgraph import dijkstra
    from scipy.spatial import KDTree

    lonlat, hours = rail_graph()
    pairs = np.array(list(hours))
    graph = coo_array(
        (list(hours.values()), (pairs[:, 0], pairs[:, 1])), shape=(len(lonlat),) * 2
    ).tocsr()
    stations = segments.select(
        "longitude_a", "latitude_a", "longitude_b", "latitude_b"
    ).to_numpy().reshape(-1, 2, 2)
    snap_distance, snap = KDTree(to_km(lonlat)).query(to_km(stations.reshape(-1, 2)))
    snap = snap.reshape(-1, 2)
    on_tracks = snap_distance.reshape(-1, 2) <= max_snap_km
    routed = on_tracks.any(axis=1)

    track_trains: dict[tuple[int, int], int] = {}
    # Straight lines, as ((lon, lat), (lon, lat)) -> trains
    straight_trains: dict[tuple, int] = {}

    def add_straight(start, end, trains):
        line = tuple(sorted([tuple(np.round(start, 4)), tuple(np.round(end, 4))]))
        straight_trains[line] = straight_trains.get(line, 0) + trains

    trains = segments["trains"].to_list()
    sources = np.unique(snap[routed, 0])
    for chunk in np.array_split(sources, max(1, len(sources) // 50)):
        _, predecessors = dijkstra(
            graph, directed=False, indices=chunk, return_predecessors=True
        )
        row_of_source = {source: i for i, source in enumerate(chunk)}
        for i in np.flatnonzero(routed & np.isin(snap[:, 0], chunk)):
            source, node = snap[i]
            previous = predecessors[row_of_source[source]]
            if node != source and previous[node] < 0:
                routed[i] = False  # unreachable, drawn as a straight line below
                continue
            while node != source:
                edge = (min(node, previous[node]), max(node, previous[node]))
                track_trains[edge] = track_trains.get(edge, 0) + trains[i]
                node = previous[node]
            for end in np.flatnonzero(~on_tracks[i]):
                add_straight(stations[i, end], lonlat[snap[i, end]], trains[i])
    for i in np.flatnonzero(~routed):
        print("Straight line for", *segments.row(int(i))[:2])
        add_straight(stations[i, 0], stations[i, 1], trains[i])

    straight = [
        {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [list(start), list(end)]},
            "properties": {"trains": n},
        }
        for (start, end), n in straight_trains.items()
    ]
    return straight + track_stretches(track_trains, lonlat)


def track_stretches(track_trains: dict, lonlat, min_vertex_km: float = 1.0) -> list[dict]:
    """Merge consecutive track edges with the same number of trains into
    GeoJSON lines, keeping one vertex every ``min_vertex_km`` (enough for a
    map of France and keeps the SVG small)."""
    neighbors: dict[int, list[int]] = {}
    for u, v in track_trains:
        neighbors.setdefault(u, []).append(v)
        neighbors.setdefault(v, []).append(u)

    def trains(u, v):
        return track_trains[(min(u, v), max(u, v))]

    def continues(node, previous):
        """Next node of a stretch through ``node``, if the stretch goes on."""
        if len(neighbors[node]) != 2:
            return None
        following = next(n for n in neighbors[node] if n != previous)
        return following if trains(previous, node) == trains(node, following) else None

    xy = to_km(lonlat)
    visited = set()
    features = []
    # Stretches start at nodes where they cannot go on, then loops remain
    starts = [n for n in neighbors if len(neighbors[n]) != 2]
    starts += [n for n in neighbors if len(neighbors[n]) == 2]
    for start in starts:
        for node in neighbors[start]:
            if (min(start, node), max(start, node)) in visited:
                continue
            path = [start, node]
            visited.add((min(start, node), max(start, node)))
            while (following := continues(path[-1], path[-2])) is not None:
                edge = (min(path[-1], following), max(path[-1], following))
                if edge in visited:
                    break
                visited.add(edge)
                path.append(following)
            kept = [path[0]]
            for n in path[1:-1]:
                if ((xy[n] - xy[kept[-1]]) ** 2).sum() >= min_vertex_km**2:
                    kept.append(n)
            kept.append(path[-1])
            features.append(
                {
                    "type": "Feature",
                    "geometry": {
                        "type": "LineString",
                        "coordinates": [[round(c, 4) for c in lonlat[n]] for n in kept],
                    },
                    "properties": {"trains": trains(path[0], path[1])},
                }
            )
    return features


def plot_rail_network(min_share: float = 0.01) -> alt.LayerChart:
    """Map of the rail network of all the trips in the dataset, the width of
    each track growing with the logarithm of the number of trains running on
    it.

    Segments between consecutive stops are routed along the tracks (see
    ``route_segments``). Tracks with less than ``min_share`` of the trains of
    the busiest one are dropped (rarely used tracks). Requires
    ``download-aux`` for station coordinates, rail lines and the France
    outline.
    """
    coordinates = station_coordinates()
    segments = rail_network_segments()
    for end in ("a", "b"):
        segments = segments.with_columns(
            iata=pl.col(f"station_{end}").replace(IATA_MATCH)
        ).join(
            coordinates.rename({"latitude": f"latitude_{end}", "longitude": f"longitude_{end}"}),
            on="iata",
            how="left",
        )
    missing = segments.filter(pl.any_horizontal(pl.all().is_null()))
    if len(missing) > 0:
        print("No coordinates for segments", missing.select("station_a", "station_b"))
    tracks = route_segments(segments.drop("iata").drop_nulls())
    max_trains = max(track["properties"]["trains"] for track in tracks)
    # Thick tracks are drawn last, on top of the thin ones
    tracks = sorted(
        (t for t in tracks if t["properties"]["trains"] >= min_share * max_trains),
        key=lambda t: t["properties"]["trains"],
    )

    france = json.loads((DATA_FOLDER / "france.geojson").read_text())
    outline = alt.Chart(alt.Data(values=[france])).mark_geoshape(
        fill=NO_DATA, stroke=BORDER, strokeWidth=0.6, aria=False
    )
    network = (
        alt.Chart(alt.Data(values=tracks))
        # No aria labels: they would triple the size of the SVG
        .mark_geoshape(
            filled=False,
            stroke=THEME["main"],
            strokeCap="round",
            strokeJoin="round",
            aria=False,
        )
        .encode(
            strokeWidth=alt.StrokeWidth(
                "properties.trains:Q",
                # Width linear in log(trains), from the least to the most
                # used track
                scale=alt.Scale(
                    type="log", domain=[min_share * max_trains, max_trains], range=[0.05, 7]
                ),
                legend=alt.Legend(
                    title="Trains",
                    format="~s",
                    orient="top",
                    titleOrient="left",
                    symbolType="stroke",
                    # Two values per order of magnitude (1, 3, 10, 30...)
                    values=[
                        m * 10**k
                        for k in range(1, 9)
                        for m in (1, 3)
                        if min_share * max_trains <= m * 10**k <= max_trains
                    ],
                ),
            ),
        )
    )

    return alt.layer(
        outline,
        network,
        **README_MAP,
        projection=alt.Projection(type="conicConformal", parallels=[44, 49], rotate=[-3, 0]),
    )


@app.command()
def describe():
    pprint(scan_files().collect_schema())
    print(
        scan_files()
        .select(pl.col("axe").unique().sort())
        .collect(engine="streaming")
        .to_series()
        .to_list()
    )


@app.command()
def plot_n_days_availability() -> alt.Chart:
    """Plot the number of days a trip was available in the 30 days before its departure.

    NOTE: some trips have multiple carriages, thus might be counted twice in the
    total and available counts.
    """

    n_available_days = (
        scan_files()
        # In case of trains with multiple carriages, we aggregate the disponibility of seats.
        # .group_by(*TRAIN)
        # .agg(
        #     disponible=pl.col("request_date").filter("has_seat").sum(),
        #     total=pl.len(),
        # )
        .filter(
            pl.col("date") > pl.col("date").min() + pl.duration(days=31),
            pl.col("date") < pl.col("date").max() - pl.duration(days=31),
        )
        .group_by("date")
        .agg(disponible=pl.col("has_seat").sum(), total=pl.len())
        # .agg(pl.col("disponible").mean(), pl.col("total").mean())
        .unpivot(on=["disponible", "total"], index="date")
        .sort("variable", "date")
        .collect(engine="streaming")
    )

    alt.renderers.enable("browser")
    alt.data_transformers.enable("vegafusion")
    plot = (
        alt.Chart(
            n_available_days,
            width=400,
            height=200,
            title="Historique du nombre de jours les trajets MAXJEUNE sont disponibles en moyenne",
        )
        .mark_line()
        .encode(
            x=alt.X(
                "date",
                title="Date du train",
                axis=alt.Axis(format="%B %Y"),
            ),
            y=alt.Y("value", title="Nombre de jours"),
            color=alt.Color("variable").legend(title=None),
            tooltip=["date", "value"],
        )
        .configure_legend(orient="top")
        .configure_axisX(labelAngle=45)
    )
    plot.show()

    return plot


@app.command()
def convert(from_dir: Path, to_dir: Path):
    """Convert and clean data scraped with scrapy to parquet."""

    for csv_file in sorted(from_dir.glob("*.csv"), key=lambda f: int(f.stem)):
        file_id = int(csv_file.stem)

        if file_id >= 461:
            data = (
                pl.scan_csv(csv_file, schema_overrides=SCHEMA)
                .with_columns(PARSE_TIMES)
                .drop("_key", "_type")
                .collect()
            )
            pq_file = dated_file(to_dir, data["request_date"].min())
            data.write_parquet(pq_file)
            print(pl.read_parquet(pq_file))


@app.command()
def download_maxjeune():
    """Download the maxjeune data.

    No checks if already downloaded.
    WARNING: used by CI to scrape every day
    """
    MAXJEUNE_FOLDER.mkdir(exist_ok=True, parents=True)

    request_date = datetime.now()
    data = read_remote_csv(
        MAXJEUNE_DATA_URL, separator=";", schema_overrides=SCHEMA
    ).with_columns(PARSE_TIMES, request_date=pl.lit(request_date))
    next_file = dated_file(MAXJEUNE_FOLDER, request_date)
    data.write_parquet(next_file)

    print(f"File downloaded to {next_file}")


@app.command()
def download_aux():
    """Download auxiliary data that will be used in the analysis."""

    stations = read_remote_csv(
        STATIONS_DATA_URL,
        separator=";",
        schema_overrides={
            "name": pl.String,
            "latitude": pl.Float64,
            "longitude": pl.Float64,
            "sncf_id": pl.String,
        },
        infer_schema=False,
    ).rename({"sncf_id": "iata"})

    stations.write_parquet(DATA_FOLDER / "stations.parquet")
    stations.write_csv(DATA_FOLDER / "stations.csv")
    print(f"Downloaded station data to {DATA_FOLDER / "stations.parquet"}")

    with urlopen(FRANCE_GEOJSON_URL) as response:
        (DATA_FOLDER / "france.geojson").write_bytes(response.read())
    print(f"Downloaded France outline to {DATA_FOLDER / "france.geojson"}")

    with urlopen(RAIL_LINES_URL) as response:
        (DATA_FOLDER / "rail_lines.geojson").write_bytes(response.read())
    print(f"Downloaded rail lines to {DATA_FOLDER / "rail_lines.geojson"}")


@app.command()
def update_readme():
    """Add stats and a chart to README.md.

    Plot the number of available trips at each request date and update the
    readme with the total number of request days and missing days
    """

    plot = alt.hconcat(
        plot_n_trains_availability(),
        plot_rail_network(),
        spacing=10,
        # Center the panels vertically, axes and labels of the plot included
        center=True,
        bounds="full",
        title=alt.Title(
            "Trajets disponibles chaque jour (MAXJEUNE et au total) "
            "et réseau parcouru par ces trajets",
            subtitle="Carte : épaisseur selon le nombre de trains passés sur chaque voie (échelle logarithmique)",
            subtitleColor=MUTED,
        ),
    )
    # Shared legends are drawn once for the whole figure, under the title
    plot = plot.resolve_legend(color="shared", strokeWidth="shared")
    plot.configure_axisX(labelAngle=45).save("assets/n_available_trips.svg")

    # Update the readme
    readme_str = Path("README.md").read_text()

    for variable, value in has_missing_requests().items():
        if isinstance(value, datetime):
            value = value.strftime("%Y/%m/%d")

        readme_str, n_replaced = re.subn(
            rf'<span id="{variable}">[^<]*</span>',
            f'<span id="{variable}">{value}</span>',
            readme_str,
        )
        if n_replaced == 0:
            raise ValueError(f'No <span id="{variable}"> in README.md')

    Path("README.md").write_text(readme_str)


def booking_lead_time_table(
    condition: pl.Expr | None = None, split_periods: bool = True
) -> pl.DataFrame:
    """Probability that a MAXJEUNE seat is available, by days before departure.

    One observation is one train leg (``TRAIN``) seen in one daily snapshot.
    Duplicated rows of the same leg (several carriages) are merged: the leg has
    a seat if any of its rows has one. Buses and international trains are
    dropped, and so are OUIGO trains: the dataset always lists them without a
    MAXJEUNE seat (Nov. 2024 - Oct. 2026) and stopped listing them in mid-October
    2026, so it says nothing about their real availability.

    The lead time is counted in calendar days (Europe/Paris) between the
    snapshot and the departure date. Snapshots are taken at night (around
    23h-3h Paris time), so ``days_before = d`` describes availability at the
    start of the day, d days before departure. Snapshots are shifted by 2h so
    that a 23h snapshot counts for the next day.

    By default, departures are split in two periods because SNCF changed its
    quota releases at the start of 2026 (new release 3 days before departure).
    With ``split_periods=False``, all departures whose whole 30-day booking
    window was observed are pooled in a single "Historique complet" period.

    ``condition`` is an optional polars expression evaluated on the raw rows.
    Its value becomes an extra ``condition`` column of the result, so the
    probabilities are conditional on it: ``pl.col("destination_iata")`` gives
    one curve per destination, ``pl.col("axe") == "SUD EST"`` gives one curve
    for True and one for False. The expression should be constant for a given
    train leg (``TRAIN``), otherwise the leg is split between several values.
    """
    if split_periods:
        period = (
            pl.when(pl.col("date") >= pl.date(2026, 3, 1))
            .then(pl.lit("Départs depuis mars 2026"))
            .when(
                pl.col("date").is_between(pl.date(2025, 1, 1), pl.date(2025, 12, 14))
            )
            .then(pl.lit("Départs en 2025"))
        )
    else:
        first_request, last_request = (
            scan_files()
            .select(first=REQUEST_DAY.min(), last=REQUEST_DAY.max())
            .collect(engine="streaming")
            .row(0)
        )
        period = pl.when(
            pl.col("date").is_between(first_request + timedelta(days=31), last_request)
        ).then(pl.lit("Historique complet"))

    booking_day = (
        pl.col("request_date")
        .dt.replace_time_zone("UTC")
        .dt.convert_time_zone("Europe/Paris")
        + pl.duration(hours=2)
    ).dt.date()
    keys = ["period", "days_before"]
    if condition is not None:
        keys.append("condition")

    def snapshot_counts(file: Path) -> pl.DataFrame:
        """Available and total train legs of one daily snapshot, by ``keys``.

        Each file is one snapshot with a single ``request_date``, so
        ``period`` and ``days_before`` are constant for a train leg and can be
        computed before merging its rows. Files are processed one at a time:
        merging the legs of all snapshots in a single query needs one group
        per leg and snapshot, which does not fit in memory.
        """
        return (
            pl.scan_parquet(file)
            .filter(
                *trip_filters(name="origine"),
                *trip_filters(name="destination"),
                ~pl.col("axe").str.starts_with("OUIGO"),
            )
            .with_columns(
                period=period,
                days_before=(pl.col("date") - booking_day).dt.total_days(),
                **({} if condition is None else {"condition": condition}),
            )
            .filter(pl.col("period").is_not_null(), pl.col("days_before") >= 0)
            .group_by(*TRAIN, *keys)
            .agg(has_seat=HAS_SEAT.any())
            .group_by(keys)
            .agg(available=pl.col("has_seat").sum(), total=pl.len())
            .collect(engine="streaming")
        )

    return (
        pl.concat(map(snapshot_counts, sorted(MAXJEUNE_FOLDER.glob("*.parquet"))))
        .group_by(keys)
        .agg(pl.col("available", "total").sum())
        .with_columns(probability=pl.col("available") / pl.col("total"))
        .sort(keys)
    )


@app.command()
def booking_lead_time():
    """Estimate the best time to book: probability that a MAXJEUNE seat is
    available as a function of the number of days before departure."""

    table = booking_lead_time_table()
    table.write_csv(generated_file("booking_lead_time.csv"))

    with pl.Config(tbl_rows=100):
        print(table.pivot(on="period", index="days_before", values="probability"))

    for best in best_booking_time(table).iter_rows(named=True):
        print(
            f"{best['period']}: best time = {best['best_days_before']} days before "
            f"departure ({best['best_probability']:.1%} of trains have a MAXJEUNE seat)"
        )

    plot = (
        alt.Chart(
            table,
            width=400,
            height=200,
            title="Probabilité qu'une place MAXJEUNE soit disponible",
        )
        .mark_line(point=alt.OverlayMarkDef(size=20), strokeWidth=2)
        .encode(
            x=alt.X(
                "days_before",
                title="Jours avant le départ",
                scale=alt.Scale(reverse=True, domain=[30, 0]),
            ),
            y=alt.Y(
                "probability",
                title="Trains avec une place disponible",
                axis=alt.Axis(format="%"),
            ),
            color=alt.Color(
                "period",
                scale=alt.Scale(
                    domain=["Départs depuis mars 2026", "Départs en 2025"],
                    range=[THEME["main"], THEME["context"]],
                ),
            ).legend(title=None),
        )
    )
    plot.save("assets/booking_lead_time.svg")


def best_booking_time(table: pl.DataFrame, min_observations: int = 0) -> pl.DataFrame:
    """Best time to book for each group of a ``booking_lead_time_table``.

    The best time is the number of days before departure with the highest
    probability of finding a seat (ties go to the earliest booking).
    ``second_best_days_before`` is the day with the second highest
    probability: when the curve is flat, the best day alone is noisy and the
    second best one tells how far apart the good days are. Groups with fewer
    than ``min_observations`` observations, or that never have a seat, are
    dropped.
    """
    keys = [c for c in ("period", "condition") if c in table.columns]
    return (
        table.group_by(keys)
        .agg(
            best_days_before=pl.col("days_before")
            .sort_by("probability", "days_before", descending=True)
            .first(),
            best_probability=pl.col("probability").max(),
            second_best_days_before=pl.col("days_before")
            .sort_by("probability", "days_before", descending=True)
            .get(1, null_on_oob=True),
            observations=pl.col("total").sum(),
        )
        .filter(
            pl.col("observations") >= min_observations,
            pl.col("best_probability") > 0,
        )
        .sort(keys)
    )


def station_coordinates() -> pl.DataFrame:
    """Latitude and longitude of each MAXJEUNE iata code (from download-aux)."""
    return (
        pl.scan_parquet(DATA_FOLDER / "stations.parquet")
        .drop_nulls(["iata", "latitude", "longitude"])
        .group_by("iata")
        .agg(
            # Prefer the main station when several stations share a code
            pl.col("latitude", "longitude")
            .sort_by("is_main_station", descending=True, nulls_last=True)
            .first()
        )
        .collect()
    )


@app.command()
def availability_map(
    min_observations: int = 20_000,
    max_distance_km: float = 60.0,
    since_march_2026: bool = False,
):
    """Map of France colored by the average availability of MAXJEUNE seats
    on trains to each destination, over the full history (default) or only
    for departures since March 2026 (``--since-march-2026``).

    The average availability of a destination is the share of all its
    observations (train leg x daily snapshot, every booking day from 30 days
    before departure to the departure day) that had a MAXJEUNE seat.

    Each point of France takes the value of the nearest destination station,
    if one is closer than ``max_distance_km``; farther areas are left blank.
    Requires ``download-aux`` for station coordinates and the France outline.
    """
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np
    from matplotlib.colors import LinearSegmentedColormap, Normalize
    from matplotlib.path import Path as MplPath

    table = booking_lead_time_table(
        condition=pl.col("destination_iata"), split_periods=since_march_2026
    )
    period = "Départs depuis mars 2026" if since_march_2026 else "Historique complet"
    if since_march_2026:
        subtitle = "départs depuis mars 2026"
    else:
        requests = has_missing_requests()
        first = requests["requests_start"] + timedelta(days=31)
        subtitle = (
            f"historique complet, départs du {first:%d/%m/%Y} "
            f"au {requests['requests_end']:%d/%m/%Y}"
        )
    best = (
        table.filter(pl.col("period") == period)
        .group_by(destination_iata="condition")
        .agg(available=pl.col("available").sum(), observations=pl.col("total").sum())
        .with_columns(availability=pl.col("available") / pl.col("observations"))
        .filter(pl.col("observations") >= min_observations)
        .with_columns(iata=pl.col("destination_iata").replace(IATA_MATCH))
        .join(station_coordinates(), on="iata", how="left")
    )
    missing = best.filter(pl.col("latitude").is_null())
    if len(missing) > 0:
        print("No coordinates for", ", ".join(missing["destination_iata"].to_list()))
    best = best.drop_nulls("latitude").sort(
        "availability", "destination_iata", descending=[True, False]
    )
    best.write_csv(generated_file("availability_by_destination.csv"))

    # France outline, keeping only polygons inside metropolitan France
    geometry = json.loads((DATA_FOLDER / "france.geojson").read_text())["geometry"]
    polygons = geometry["coordinates"]
    if geometry["type"] == "Polygon":
        polygons = [polygons]
    paths = [MplPath(np.array(polygon[0])) for polygon in polygons]
    best = best.filter(
        pl.col("longitude").is_between(-5.5, 10),
        pl.col("latitude").is_between(41, 51.5),
    )

    # Nearest-station raster (equirectangular distances are fine at this scale)
    lon = np.linspace(-5.3, 9.7, 600)
    lat = np.linspace(41.2, 51.2, 400)
    grid_lon, grid_lat = np.meshgrid(lon, lat)
    points = np.column_stack([grid_lon.ravel(), grid_lat.ravel()])
    inside = np.zeros(len(points), dtype=bool)
    for path in paths:
        inside |= path.contains_points(points)

    km_per_degree = 111.2
    cos_lat = np.cos(np.radians(46.5))
    station_xy = best.select("longitude", "latitude").to_numpy()
    dx = (points[:, None, 0] - station_xy[None, :, 0]) * cos_lat * km_per_degree
    dy = (points[:, None, 1] - station_xy[None, :, 1]) * km_per_degree
    distance = np.hypot(dx, dy)
    nearest = distance.argmin(axis=1)
    values = best["availability"].to_numpy()[nearest].astype(float)
    values[(distance.min(axis=1) > max_distance_km) | ~inside] = np.nan

    # Continuous sequential ramp: darker = more seats available
    cmap = LinearSegmentedColormap.from_list("ramp", THEME["ramp"])
    norm = Normalize(vmin=0, vmax=np.ceil(best["availability"].max() * 10) / 10)

    plt.rcParams.update(matplotlib_style())
    fig, ax = plt.subplots(figsize=(7, 7))
    for path in paths:
        ax.fill(*path.vertices.T, color=NO_DATA, zorder=0)
        ax.plot(*path.vertices.T, color=BORDER, linewidth=0.6, zorder=2)
    image = ax.pcolormesh(
        grid_lon,
        grid_lat,
        values.reshape(grid_lon.shape),
        cmap=cmap,
        norm=norm,
        shading="auto",
        zorder=1,
        rasterized=True,  # keeps the SVG small (one image instead of 240k cells)
    )
    ax.scatter(
        best["longitude"],
        best["latitude"],
        c=best["availability"],
        cmap=cmap,
        norm=norm,
        s=14,
        edgecolors=INK,
        linewidths=0.5,
        zorder=3,
    )
    ax.set_aspect(1 / cos_lat)
    ax.set_axis_off()
    colorbar = fig.colorbar(image, ax=ax, shrink=0.6, format="{x:.0%}")
    colorbar.set_label("Trains avec une place MAXJEUNE disponible (moyenne)")
    colorbar.outline.set_visible(False)
    colorbar.ax.tick_params(length=0)
    ax.set_title(
        "Disponibilité moyenne des places MAXJEUNE, par destination\n"
        f"({subtitle})",
        loc="left",
    )
    ax.text(
        0,
        -0.02,
        f"En gris : aucune gare de destination à moins de {max_distance_km:.0f} km\n"
        f"Destinations avec au moins {min_observations:,} observations".replace(",", " "),
        transform=ax.transAxes,
        fontsize=8,
        color=MUTED,
        verticalalignment="top",
    )
    fig.savefig("assets/availability_map.svg", bbox_inches="tight", dpi=150)

    names = (
        pl.scan_parquet(DATA_FOLDER / "stations.parquet")
        .group_by("iata")
        .agg(pl.col("name").first())
        .collect()
    )
    ranked = best.join(names, on="iata", how="left", maintain_order="left")
    print(best["availability"].describe())
    print(ranked.select("name", "availability", "observations").head(8))
    print(ranked.select("name", "availability", "observations").tail(8))


@app.command()
def best_time_evolution():
    """Plot the evolution of the best day to book, per month of departure.

    Uses the full history (departures whose 30-day booking window was fully
    observed). The heatmap shows, for each month, the probability of finding a
    seat at each booking day relative to the month's best day, which removes
    seasonal variations of the overall level.
    """
    table = booking_lead_time_table(
        condition=pl.col("date").dt.truncate("1mo"), split_periods=False
    )
    best = best_booking_time(table).rename({"condition": "month"})
    table = table.rename({"condition": "month"})
    best.drop("period").write_csv(generated_file("best_time_by_month.csv"))

    relative = table.join(
        best.select("month", "best_probability"), on="month", maintain_order="left"
    ).with_columns(relative=pl.col("probability") / pl.col("best_probability"))
    markers = best.select(
        "month",
        pl.col("best_days_before").alias("Meilleur jour"),
        pl.col("second_best_days_before").alias("Deuxième meilleur jour"),
    ).unpivot(index="month", variable_name="marker", value_name="days_before")

    x = alt.X("yearmonth(month):O", title="Mois de départ", axis=alt.Axis(format="%b %y", labelAngle=-45))
    y = alt.Y(
        "days_before:O",
        title="Jours avant le départ",
        sort="descending",
        axis=alt.Axis(values=list(range(0, 31, 5))),
    )
    heatmap = (
        alt.Chart(relative)
        .mark_rect()
        .encode(
            x=x,
            y=y,
            color=alt.Color(
                "relative:Q",
                title="Probabilité / meilleur jour du mois",
                # Half of the cells are below 50% of the best day: spend the
                # color steps on the region near the optimum instead
                scale=alt.Scale(
                    type="threshold",
                    domain=[0.5, 0.7, 0.8, 0.9, 0.95],
                    range=THEME["ramp"],
                ),
                legend=alt.Legend(format=".0%", orient="right"),
            ),
            tooltip=[
                alt.Tooltip("yearmonth(month):T", title="Mois"),
                alt.Tooltip("days_before:O", title="Jours avant"),
                alt.Tooltip("probability:Q", title="Probabilité", format=".1%"),
                alt.Tooltip("relative:Q", title="/ meilleur jour", format=".0%"),
            ],
        )
    )
    shape = alt.Shape(
        "marker:N",
        title=None,
        scale=alt.Scale(
            domain=["Meilleur jour", "Deuxième meilleur jour"], range=["circle", "square"]
        ),
        legend=alt.Legend(orient="top", symbolStrokeColor=THEME["accent"]),
    )
    best_points = (
        alt.Chart(markers)
        .transform_filter(alt.datum.marker == "Meilleur jour")
        .mark_point(filled=True, size=40, color=THEME["accent"], stroke="white", strokeWidth=1)
        .encode(x=x, y=y, shape=shape)
    )
    second_best_points = (
        alt.Chart(markers)
        .transform_filter(alt.datum.marker != "Meilleur jour")
        .mark_point(filled=False, size=110, color=THEME["accent"], strokeWidth=2)
        .encode(x=x, y=y, shape=shape)
    )
    plot = (
        alt.layer(heatmap, second_best_points, best_points)
        .resolve_scale(color="independent")
        .properties(
            width=520,
            height=300,
            title="Évolution du meilleur moment pour réserver une place MAXJEUNE",
        )
    )
    plot.save("assets/best_time_evolution.svg")

    with pl.Config(tbl_rows=40):
        print(best.select("month", "best_days_before", "second_best_days_before", "best_probability"))


@app.command()
def name_changes():
    """Print iata codes that have multiple names.

    Some origin/destinations changed named for the same IATA identifier
    during the data collection. This detects those.
    """

    def changes(name: str) -> pl.LazyFrame:
        return (
            scan_files()
            .group_by(iata=f"{name}_iata")
            .agg(names=pl.col(name).unique())
            .filter(pl.col("names").list.len() > 1)
        )

    name_changes = (
        changes("destination")
        .join(changes("origine"), on="iata", how="full")
        .select(
            "iata",
            names=pl.concat_list(
                pl.col("names", "names_right").fill_null([])
            ).list.unique().list.sort(),
        )
        .sort("iata", "names", nulls_last=True)
        .collect(engine="streaming")
    )

    for change in name_changes.to_dicts():
        print(change["iata"], ", ".join(change["names"]))

    print("Found", len(name_changes), "name changes")

    return name_changes


@app.command()
def match_iata():
    """Validate that the iata ids from the MAXJEUNE data match the iata ids in
    the trainline train station data"""

    ############################################################################
    # 1. Collect all (name, iata) from origins and destinations.               #
    ############################################################################
    trips = scan_files(apply_trip_filters=True)
    pairs = pl.concat(
        [
            trips.select("axe", name=pl.col(name), iata=pl.col(f"{name}_iata"))
            for name in ("origine", "destination")
        ]
    ).unique(["name", "iata"])

    ############################################################################
    # 2. Filter out (name, iata) pairs that are not relevant for MAXJEUNE.     #
    ############################################################################
    pairs = pairs.filter(*trip_filters()).collect(engine="streaming")

    ############################################################################
    # 3. Match iata to the resarail iata.                                      #
    ############################################################################
    stations = pl.read_parquet(DATA_FOLDER / "stations.parquet").select(
        "name", "iata", "latitude", "longitude"
    )

    unmatched = pairs.join(stations, on="iata", how="anti")
    if len(unmatched) > 0:
        print(unmatched)
        print("Found (origin, iata) pairs with no equivalents in stations.parquet.")
    else:
        with pl.Config(tbl_rows=500):
            print(pairs.join(stations, on="iata", how="left").sort("iata"))
        print(
            "All origins and destinations (after filters) have a corresponding station."
        )


@app.command()
def dev():
    """Some tests wit QGIS"""
    stations = pl.read_parquet(DATA_FOLDER / "stations.parquet").select(
        "iata", "lattitude", "longitude", "nom"
    )
    # available_seats = (
    #     scan_files()
    #     .group_by("request_date", "origine_iata", "destination_iata")
    #     .agg(available=pl.col("has_seat").sum(), total=pl.len())
    #     .collect(engine="streaming")
    #     .join(stations, left_on="origine_iata", right_on="iata")
    #     .rename({"lattitude": "origine_lattitude", "longitude": "origine_longitude"})
    #     .join(stations, left_on="destination_iata", right_on="iata")
    #     .rename(
    #         {"lattitude": "destination_lattitude", "longitude": "destination_longitude"}
    #     )
    # )

    # FIXME: there are stations in the MAXJEUNE data that are not available in
    # the stations data...
    def tgv_stations_of(name: str) -> pl.DataFrame:
        return stations.join(
            scan_files()
            .select(name=pl.col(name), iata=pl.col(f"{name}_iata"))
            .unique()
            .collect(engine="streaming"),
            on="iata",
            how="right",
        )

    tgv_origins = tgv_stations_of("origine")
    tgv_destinations = tgv_stations_of("destination")

    print(
        len(tgv_origins) - len(tgv_origins.drop_nulls()),
        "/",
        len(tgv_origins),
        "origin stations missing from stations.csv",
    )
    print(
        len(tgv_destinations) - len(tgv_destinations.drop_nulls()),
        "/",
        len(tgv_destinations),
        "destination stations missing from stations.csv",
    )

    tgv_origins.filter(pl.col("nom").is_null()).write_csv("missing_origins.csv")
    return
    tgv_stations = pl.concat((tgv_origins, tgv_destinations)).unique("iata")

    print(
        len(tgv_stations) - len(tgv_stations.drop_nulls()),
        "/",
        len(tgv_stations),
        "stations missing from stations.csv",
    )

    tgv_stations = tgv_stations.drop_nulls()
    tgv_stations.write_csv("tgv_stations.csv")

    trips = (
        (
            pl.scan_parquet(MAXJEUNE_FOLDER / "2025-11-16.parquet")
            .group_by("origine_iata", "destination_iata")
            .agg(available=HAS_SEAT.sum(), total=pl.len())
            .collect(engine="streaming")
        )
        .join(
            tgv_stations.select("iata"),
            left_on="origine_iata",
            right_on="iata",
            how="right",
            coalesce=False,
        )
        .join(
            tgv_stations.select("iata"),
            left_on="destination_iata",
            right_on="iata",
            how="right",
            coalesce=False,
        )
        .drop("iata", "iata_right")
    )
    print(trips)
    trips.write_csv("tgv_trips.csv")


if __name__ == "__main__":
    app()
