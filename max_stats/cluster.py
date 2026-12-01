"""Groups of legs ("Groupes de liaisons") and of services ("Groupes de
services"), see ``max_stats.utils`` for the keys. The commands that run them
are in main.py: ``cluster-legs``, ``cluster-services`` and
``best-time-page`` (which shows the service groups)."""

import json
from datetime import date, timedelta

import polars as pl

from max_stats.utils import (
    BOOKING_DAY,
    DATA_FOLDER,
    HAS_SEAT,
    IATA_MATCH,
    LEG,
    MAXJEUNE_FOLDER,
    PEAK_FROM,
    RUN,
    SERVICE,
    WEEKDAY,
    holiday_peak_days,
    scope_filters,
    station_coordinates,
    station_names,
)


def wasserstein_embedding(probability: list[list[float | None]], levels: int):
    """Embed a leg's (month x days before) matrix so that Euclidean distances
    are Wasserstein-2 distances.

    Each month's row is turned into a distribution over the booking days
    (0-30): the share of the month's seats seen at each number of days before
    departure. On a line, the Wasserstein-2 distance between two distributions
    is the L2 distance between their quantile functions, so each month is
    represented by its quantile function sampled at ``levels`` evenly spaced
    levels. The squared Euclidean distance between two embeddings is then the
    mean, over months, of the squared Wasserstein-2 distance (in days), and
    the mean of several embeddings is their Wasserstein barycenter: plain
    k-means clusters the legs with this distance.

    Months without any seat have no distribution: they take the leg's
    average distribution over its other months. Returns the embedding and
    the number of filled months.
    """
    import numpy as np

    seats = np.array(probability, dtype=float)  # None -> nan
    seats = np.nan_to_num(seats, nan=0.0)
    mass = seats.sum(axis=1)
    observed = mass > 0
    distribution = np.empty_like(seats)
    distribution[observed] = seats[observed] / mass[observed, None]
    distribution[~observed] = distribution[observed].mean(axis=0)

    cdf = np.cumsum(distribution, axis=1)
    cdf[:, -1] = 1.0  # rounding errors would push the last quantiles past 30
    u = (np.arange(levels) + 0.5) / levels
    quantiles = np.stack([np.searchsorted(row, u) for row in cdf]).astype(float)
    return quantiles.ravel() / np.sqrt(quantiles.size), int((~observed).sum())


def quantiles_to_distribution(quantiles, n_days: int = 31):
    """Distribution over the booking days of evenly spaced quantiles.

    Barycenter quantiles fall between days: each one is split between the two
    nearest days (linear interpolation), which avoids the stripes of a plain
    histogram.
    """
    import numpy as np

    q = np.clip(quantiles, 0, n_days - 1)
    low = np.floor(q).astype(int)
    frac = q - low
    high = np.minimum(low + 1, n_days - 1)
    share = np.zeros(n_days)
    np.add.at(share, low, 1 - frac)
    np.add.at(share, high, frac)
    return share / len(q)


def choose_k(
    X, n_months: int, max_k: int = 12, n_boot: int = 30, n_ref: int = 20, seed: int = 0
) -> pl.DataFrame:
    """Scores to choose the number of k-means clusters of the embeddings ``X``
    (one row per leg, ``n_months`` blocks of quantiles, see
    ``wasserstein_embedding``), for k = 1..``max_k``.

    - ``rms_days``: RMS distance of the legs to their centroid, in days.
    - ``silhouette``: mean silhouette (k >= 2), higher is better separated.
    - ``gap`` and ``gap_sd``: gap statistic (Tibshirani, Walther and Hastie,
      2001), log within-cluster dispersion of ``n_ref`` reference datasets
      without clusters (uniform in the box of the principal components of
      ``X``) minus that of ``X``. The usual rule takes the smallest k with
      gap(k) >= gap(k+1) - gap_sd(k+1); k = 1 means no cluster structure.
    - ``stability`` and ``stability_p10``: adjusted Rand index between the
      clusters of all the data and those of ``n_boot`` bootstrap samples of
      the months (k-means refitted with another seed), mean and 10th
      percentile. 1 means the same groups whatever the months used.
    """
    import numpy as np
    from sklearn.cluster import KMeans
    from sklearn.metrics import adjusted_rand_score, silhouette_score

    rng = np.random.default_rng(seed)
    n = len(X)

    def fit(Y, k: int, random_state: int, n_init: int = 10) -> KMeans:
        return KMeans(n_clusters=k, n_init=n_init, random_state=random_state).fit(Y)

    def log_dispersion(Y, k: int) -> float:
        if k == 1:
            return float(np.log(((Y - Y.mean(axis=0)) ** 2).sum()))
        return float(np.log(fit(Y, k, seed).inertia_))

    mean = X.mean(axis=0)
    _, _, vt = np.linalg.svd(X - mean, full_matrices=False)
    scores = (X - mean) @ vt.T
    references = [
        rng.uniform(scores.min(axis=0), scores.max(axis=0), size=scores.shape) @ vt + mean
        for _ in range(n_ref)
    ]
    blocks = X.reshape(n, n_months, -1)

    rows = []
    for k in range(1, max_k + 1):
        reference = np.array([log_dispersion(R, k) for R in references])
        row = {
            "k": k,
            "gap": reference.mean() - log_dispersion(X, k),
            "gap_sd": reference.std() * np.sqrt(1 + 1 / n_ref),
            "rms_days": None,
            "silhouette": None,
            "stability": None,
            "stability_p10": None,
        }
        if k == 1:
            row["rms_days"] = float(np.sqrt(((X - mean) ** 2).sum() / n))
        else:
            model = fit(X, k, seed, n_init=20)
            ari = []
            for b in range(n_boot):
                months = rng.integers(0, n_months, n_months)
                Xb = blocks[:, months].reshape(n, -1)
                ari.append(adjusted_rand_score(model.labels_, fit(Xb, k, seed + 1 + b).labels_))
            row |= {
                "rms_days": float(np.sqrt(model.inertia_ / n)),
                "silhouette": float(silhouette_score(X, model.labels_)),
                "stability": float(np.mean(ari)),
                "stability_p10": float(np.quantile(ari, 0.1)),
            }
        rows.append(row)
    return pl.DataFrame(rows)


def leg_embeddings(data: dict, levels: int = 100):
    """Wasserstein embeddings of all the legs of ``top_legs_data`` and
    the number of leg-months without seats that were filled."""
    import numpy as np

    embedded = [wasserstein_embedding(t["probability"], levels) for t in data["legs"]]
    return np.stack([e for e, _ in embedded]), sum(n for _, n in embedded)


def cluster_leg_data(data: dict, k: int, levels: int = 100, seed: int = 0) -> dict:
    """k-means of the legs of ``top_legs_data`` with the Wasserstein-2
    distance between their (month x days before) matrices.

    Groups are numbered by size, largest first. Returns, by leg, the group
    (``labels``) and the distance to its barycenter in days (``distance``);
    by group, the barycenter as a (month x days before) matrix of the share
    of the month's seats (``barycenters``); the silhouette of the clustering,
    and the k-means model and embeddings for further analysis.
    """
    import numpy as np
    from sklearn.cluster import KMeans
    from sklearn.metrics import silhouette_score

    n_months = len(data["months"])
    X, filled_months = leg_embeddings(data, levels)
    model = KMeans(n_clusters=k, n_init=20, random_state=seed).fit(X)

    order = np.argsort(-np.bincount(model.labels_, minlength=k), kind="stable")
    relabel = np.empty(k, dtype=int)
    relabel[order] = np.arange(k)
    labels = relabel[model.labels_]
    centers = model.cluster_centers_[order]
    distance = np.linalg.norm(X - centers[labels], axis=1)
    quantiles = centers.reshape(k, n_months, levels) * np.sqrt(n_months * levels)

    return {
        "labels": labels.tolist(),
        "distance": distance.round(2).tolist(),
        "barycenters": [
            [quantiles_to_distribution(q).round(4).tolist() for q in quantiles[c]]
            for c in range(k)
        ],
        "median_day": np.median(quantiles, axis=2),  # (group, month)
        "silhouette": float(silhouette_score(X, model.labels_)),
        "filled_months": filled_months,
        "model": model,
        "X": X,
    }


# Services (``SERVICE``): one (origin, destination, weekday, departure time)
# seen over many weeks
SERVICES_FROM = date(2026, 3, 1)  # departures under the current quota releases
# Days before departure used in the distance: the J-30 row is missing for most
# columns (the snapshot taken 30 days before rarely lists the date yet)
DISTANCE_DAYS = 30
# Hyperparameters chosen with cluster-services --choose on the November 2026
# data (most stable pair with at least 3 groups; all pairs with 3 or 4
# groups are within 0.015 of each other, 5 groups and more are much less
# stable)
SERVICE_CURVE_TYPES = 8
SERVICE_GROUPS = 3


def service_weeks(first: date, last: date) -> list[date]:
    """Monday of each week from ``first`` to ``last``: the columns of the
    service matrices. The trip of a service in week ``j`` leaves on
    ``weeks[j] + (weekday - 1)`` days."""
    start = first - timedelta(days=first.weekday())
    return [start + timedelta(weeks=j) for j in range((last - start).days // 7 + 1)]


def service_matrices(first: date = SERVICES_FROM):
    """Seat matrix of every service departing from ``first``.

    A service (``SERVICE``) is an (origin, destination, weekday, departure
    time) key. Its matrix M has one row per number of days before departure
    (0-30) and one column per week, the trip of that week; a cell is 1 if
    the trip had a MAXJEUNE seat in that day's snapshot, 0 if not, and -1 if
    it was not listed (not running that date, before ``first``, or no
    snapshot). Rows of the same trip (``TRIP``: coupled units with
    different numbers, several carriages) are merged: there is a seat if any
    of them has one. Buses, international trains and OUIGO are left out, as
    in ``booking_lead_time_table``, and so are legs between two stations of
    the same city.

    Returns the services (with their ``id``, the index in the array), the
    array of all matrices, shaped (service, week, days before), the weeks
    (``service_weeks``) and the last departure date. Files are read one at a time and written into
    the array, which is about 250 MB for 180 000 services and 44 weeks.
    """
    import numpy as np

    files = [
        (file, pl.scan_parquet(file).select(BOOKING_DAY).head(1).collect().item())
        for file in sorted(MAXJEUNE_FOLDER.glob("*.parquet"))
    ]
    last = max(day for _, day in files)
    weeks = service_weeks(first, last)
    services = pl.DataFrame(
        schema={
            "origine_iata": pl.String,
            "destination_iata": pl.String,
            "weekday": pl.Int8,
            "heure_depart": pl.Time,
            "id": pl.Int32,
        }
    )
    matrices = np.full((100_000, len(weeks), 31), -1, dtype=np.int8)
    for file, booking_day in files:
        if booking_day < first - timedelta(days=30):
            continue
        cells = (
            pl.scan_parquet(file)
            .filter(
                *scope_filters(name="origine"),
                *scope_filters(name="destination"),
                ~pl.col("axe").str.starts_with("OUIGO"),
                pl.col("date").is_between(first, last),
                # Legs within one city (Lyon Part-Dieu -> Perrache, both
                # "LYON (intramuros)" in the data) are not journeys
                pl.col("origine") != pl.col("destination"),
            )
            .with_columns(
                weekday=WEEKDAY,
                days_before=(pl.col("date") - BOOKING_DAY).dt.total_days(),
            )
            .filter(pl.col("days_before").is_between(0, 30))
            .group_by(*SERVICE, "date", "days_before")
            .agg(seat=HAS_SEAT.any())
            .collect()
        )
        # Sorted, so that service ids (and the clustering) do not depend on
        # the order in which polars returns unique rows
        new = cells.select(SERVICE).unique().join(services, on=SERVICE, how="anti").sort(SERVICE)
        if new.height:
            start = services.height
            services = pl.concat(
                [services, new.with_columns(id=pl.int_range(start, start + new.height, dtype=pl.Int32))]
            )
            if services.height > len(matrices):
                grow = np.full((max(50_000, services.height - len(matrices)), len(weeks), 31), -1, dtype=np.int8)
                matrices = np.concatenate([matrices, grow])
        cells = cells.join(services, on=SERVICE)
        i = cells["id"].to_numpy()
        j = (cells["date"].to_numpy() - np.datetime64(weeks[0])).astype("timedelta64[D]").astype(int) // 7
        k = cells["days_before"].to_numpy()
        # A day with two snapshots keeps the seat if either had one
        matrices[i, j, k] = np.maximum(matrices[i, j, k], cells["seat"].cast(pl.Int8).to_numpy())
    return services, matrices[: services.height], weeks, last


def service_cluster_input(min_dates: int = 30) -> dict:
    """Services proposed on at least ``min_dates`` departure dates (weeks),
    with their matrices and their columns (one booking curve per trip,
    J-0..J-29) for the distance.

    The few missing cells of a listed column (about 1%: days without
    snapshot) take the value of the nearest observed day of that column.
    """
    import numpy as np

    services, matrices, weeks, last = service_matrices()
    observed = (matrices >= 0).any(axis=2)  # (service, week): trip listed that week
    keep = observed.sum(axis=1) >= min_dates
    services = services.filter(pl.Series(keep)).with_row_index("row")
    matrices, observed = matrices[keep], observed[keep]

    curves = matrices[:, :, :DISTANCE_DAYS].astype(np.float32)
    curves[curves < 0] = np.nan
    for d in range(1, DISTANCE_DAYS):
        curves[:, :, d] = np.where(np.isnan(curves[:, :, d]), curves[:, :, d - 1], curves[:, :, d])
    for d in range(DISTANCE_DAYS - 2, -1, -1):
        curves[:, :, d] = np.where(np.isnan(curves[:, :, d]), curves[:, :, d + 1], curves[:, :, d])
    owner, column = np.nonzero(observed)
    return {
        "services": services,
        "matrices": matrices,
        "observed": observed,
        "weeks": weeks,
        "last": last,
        "curves": np.nan_to_num(curves[owner, column]),  # (column, day)
        "owner": owner,  # service row of each column
        "min_dates": min_dates,
    }


def curve_histograms(owner, curve_type, n_services: int, n_types: int):
    """Square root of each service's share of columns of each curve type:
    Euclidean distances between these embeddings are sqrt(2) times the
    Hellinger distance between the shares."""
    import numpy as np

    counts = np.zeros((n_services, n_types))
    np.add.at(counts, (owner, curve_type), 1)
    return np.sqrt(counts / counts.sum(axis=1, keepdims=True))


def fit_curve_types(curves, n_types: int, seed: int = 0):
    """Typical booking curves: k-means of all the columns (binary curves over
    J-0..J-29); a centroid is the probability of a seat at each day."""
    from sklearn.cluster import MiniBatchKMeans

    return MiniBatchKMeans(n_clusters=n_types, n_init=3, random_state=seed, batch_size=8192).fit(curves)


def choose_service_clusters(
    data: dict,
    curve_types: tuple = (8, 16, 24, 32),
    groups: range = range(2, 13),
    n_boot: int = 10,
    seed: int = 0,
) -> pl.DataFrame:
    """Scores of each (number of curve types, number of groups) pair.

    ``stability``: adjusted Rand index between the groups of all the data and
    the groups refitted (another seed) on bootstrap samples where each
    service's columns are drawn with replacement, i.e. other trips of the
    same service; mean and 10th percentile over ``n_boot`` samples.
    ``silhouette``: on 3000 services, comparable only for the same number of
    curve types. The chosen pair is the most stable one with at least 3
    groups: 2 groups are always the most stable split (services with many
    seats or with few) and say little.
    """
    import numpy as np
    from sklearn.cluster import KMeans
    from sklearn.metrics import adjusted_rand_score, silhouette_score

    rng = np.random.default_rng(seed)
    owner, n = data["owner"], len(data["matrices"])
    counts = np.bincount(owner, minlength=n)
    starts = np.r_[0, np.cumsum(counts)[:-1]]  # columns are grouped by service
    sample = rng.choice(n, min(3000, n), replace=False)
    rows = []
    for n_types in curve_types:
        curve_type = fit_curve_types(data["curves"], n_types, seed).labels_
        X = curve_histograms(owner, curve_type, n, n_types)
        boots = []
        for _ in range(n_boot):
            pick = starts[owner] + (rng.random(len(owner)) * counts[owner]).astype(int)
            boots.append(curve_histograms(owner, curve_type[pick], n, n_types))
        for k in groups:
            labels = KMeans(k, n_init=10, random_state=seed).fit(X).labels_
            ari = [
                adjusted_rand_score(labels, KMeans(k, n_init=3, random_state=seed + 1 + b).fit(Xb).labels_)
                for b, Xb in enumerate(boots)
            ]
            rows.append(
                {
                    "curve_types": n_types,
                    "groups": k,
                    "stability": float(np.mean(ari)),
                    "stability_p10": float(np.quantile(ari, 0.1)),
                    "silhouette": float(silhouette_score(X[sample], labels[sample])),
                }
            )
            print(rows[-1], flush=True)
    return pl.DataFrame(rows)


def fit_service_clusters(data: dict, curve_types: int, groups: int, seed: int = 0) -> dict:
    """Groups of services: k-means of their curve-type shares with the
    Hellinger distance (see ``curve_histograms``). Groups are numbered by
    size, largest first; ``distance`` is the Hellinger distance of each
    service to its group's centre."""
    import numpy as np
    from sklearn.cluster import KMeans

    codebook = fit_curve_types(data["curves"], curve_types, seed)
    n = len(data["matrices"])
    X = curve_histograms(data["owner"], codebook.labels_, n, curve_types)
    model = KMeans(groups, n_init=20, random_state=seed).fit(X)
    order = np.argsort(-np.bincount(model.labels_, minlength=groups), kind="stable")
    relabel = np.empty(groups, dtype=int)
    relabel[order] = np.arange(groups)
    labels = relabel[model.labels_]
    centers = model.cluster_centers_[order]
    # Curve types ordered by their overall share of seats, for display
    type_order = np.argsort(codebook.cluster_centers_.mean(axis=1))
    return {
        "labels": labels,
        "distance": np.linalg.norm(X - centers[labels], axis=1) / np.sqrt(2),
        "shares": (X**2)[:, type_order],  # (service, curve type)
        "center_shares": np.clip(centers, 0, None)[:, type_order] ** 2,
        "curve_types": codebook.cluster_centers_[type_order],  # (type, day)
    }


def service_cluster_page_data(data: dict, fit: dict, n_members: int = 30) -> dict:
    """Groups of services for the best-time page: for each group, its
    curve-type shares, a few facts, and the matrices of its ``n_members``
    most typical services, each packed as 2 bits per cell (0: not listed,
    1: no seat, 2: seat; cells in week-major order). The map of each
    group's lines is added by ``service_route_map``."""
    import base64

    import numpy as np

    services, matrices = data["services"], data["matrices"]
    names = dict(station_names().iter_rows())
    hours = np.array([t.hour + t.minute / 60 for t in services["heure_depart"].to_list()])
    weekday = services["weekday"].to_numpy()
    holiday_eves = set(holiday_peak_days())
    # (weekday - 1, week): the trip of that weekday and week leaves on a peak day
    peak_day = np.array(
        [
            [(d := week + timedelta(days=k)).isoweekday() in (5, 7) or d in holiday_eves for week in data["weeks"]]
            for k in range(7)
        ]
    )
    afternoon = hours >= PEAK_FROM.hour
    listed = data["observed"]  # (service, week)
    peak = afternoon[:, None] & peak_day[weekday - 1]  # (service, week)

    def pack(matrix) -> str:
        values = (matrix.astype(np.int16) + 1).ravel()  # -1/0/1 -> 0/1/2
        values = np.pad(values, (0, -len(values) % 4)).reshape(-1, 4)
        packed = values[:, 0] | values[:, 1] << 2 | values[:, 2] << 4 | values[:, 3] << 6
        return base64.b64encode(packed.astype(np.uint8).tobytes()).decode()

    groups = []
    for g in range(fit["labels"].max() + 1):
        rows = np.flatnonzero(fit["labels"] == g)
        member = matrices[rows]
        typical = rows[np.argsort(fit["distance"][rows], kind="stable")[:n_members]]
        legs = (
            services[rows.tolist()]
            .group_by(LEG)
            .len()
            .sort("len", *LEG, descending=[True, False, False])
            .head(5)
        )
        groups.append(
            {
                "size": len(rows),
                "seat_share": round(float((member == 1).sum() / (member >= 0).sum()), 4),
                "median_hour": float(np.median(hours[rows])),
                "peak_share": round(float((peak[rows] & listed[rows]).sum() / listed[rows].sum()), 4),
                "weekday_shares": np.round(np.bincount(weekday[rows] - 1, minlength=7) / len(rows), 4).tolist(),
                "curve_shares": np.round(fit["center_shares"][g], 4).tolist(),
                "top_legs": [[names.get(o, o), names.get(d, d), n] for o, d, n in legs.iter_rows()],
                "members": [
                    {
                        "origin": names.get(services["origine_iata"][r], services["origine_iata"][r]),
                        "destination": names.get(services["destination_iata"][r], services["destination_iata"][r]),
                        "weekday": int(services["weekday"][r]),
                        "time": f"{services['heure_depart'][r]:%H:%M}",
                        "dates": int(listed[r].sum()),
                        "seat_share": round(float((matrices[r] == 1).sum() / (matrices[r] >= 0).sum()), 4),
                        "distance": round(float(fit["distance"][r]), 3),
                        "matrix": pack(matrices[r]),
                    }
                    for r in typical.tolist()
                ],
            }
        )
    return {
        "weeks": [f"{w:%Y-%m-%d}" for w in data["weeks"]],
        "first": f"{SERVICES_FROM:%Y-%m-%d}",
        "last": f"{data['last']:%Y-%m-%d}",
        "min_dates": data["min_dates"],
        "n_services": len(matrices),
        "curve_types": np.round(fit["curve_types"], 3).tolist(),
        "groups": groups,
    }


def run_rows(first: date = SERVICES_FROM) -> pl.DataFrame:
    """Every row (run, origin and destination station) listed for departures
    from ``first``, with its service key, and the same filters as
    ``service_matrices`` except legs within one city, which are kept: they
    help to order a run's stops."""
    files = [
        file
        for file in sorted(MAXJEUNE_FOLDER.glob("*.parquet"))
        if file.stem[:10] >= f"{first - timedelta(days=31):%Y-%m-%d}"
    ]
    return (
        pl.scan_parquet(files)
        .filter(
            *scope_filters(name="origine"),
            *scope_filters(name="destination"),
            ~pl.col("axe").str.starts_with("OUIGO"),
            pl.col("date") >= first,
        )
        .with_columns(weekday=WEEKDAY)
        .select(*RUN, *SERVICE, "heure_arrivee", "origine", "destination")
        .unique()
        .collect(engine="streaming")
    )


def service_paths(rows: pl.DataFrame) -> pl.DataFrame:
    """Stations (iata codes) each service stops at, from its origin to its
    destination.

    A run (``RUN``: train number and date) lists one row per pair of its
    stops, so its stops are ordered by their time after the departure of
    its longest row (modulo 24 h, for runs past midnight). A row then goes
    through the stops between its origin and destination. A service can be
    run by several train numbers that do not all stop at the same stations:
    it keeps its most frequent sequence of stops. Only stops listed in
    MAXJEUNE are known.
    """

    def minutes(name: str) -> pl.Expr:
        return pl.col(name).dt.hour().cast(pl.Int32) * 60 + pl.col(name).dt.minute().cast(pl.Int32)

    rows = rows.with_columns(depart=minutes("heure_depart"), arrive=minutes("heure_arrivee")).with_row_index("row")
    start = rows.group_by(RUN).agg(
        start=pl.col("depart").sort_by((pl.col("arrive") - pl.col("depart")) % 1440).last()
    )
    stops = (
        pl.concat(
            [
                rows.select(*RUN, iata="origine_iata", minute="depart"),
                rows.select(*RUN, iata="destination_iata", minute="arrive"),
            ]
        )
        .join(start, on=RUN)
        .group_by(*RUN, "iata")
        .agg(offset=((pl.col("minute") - pl.col("start")) % 1440).min())
        .sort(*RUN, "offset", "iata")
        .group_by(RUN, maintain_order=True)
        .agg(stops=pl.col("iata"))
    )
    rows = rows.join(stops, on=RUN)
    position = rows.select("row", "origine_iata", "destination_iata", "stops").explode("stops").with_columns(
        k=pl.int_range(pl.len()).over("row")
    )
    origin = position.filter(pl.col("stops") == pl.col("origine_iata")).group_by("row").agg(first=pl.col("k").min())
    destination = position.filter(pl.col("stops") == pl.col("destination_iata")).group_by("row").agg(last=pl.col("k").max())
    return (
        rows.join(origin, on="row")
        .join(destination, on="row")
        .filter(pl.col("last") > pl.col("first"))
        .with_columns(path=pl.col("stops").list.slice(pl.col("first"), pl.col("last") - pl.col("first") + 1))
        .group_by(*SERVICE, "path")
        .len()
        .sort("len", pl.col("path").list.join(" "), descending=[True, False])
        .group_by(SERVICE, maintain_order=True)
        .agg(pl.col("path").first())
    )


def france_outline(decimals: int = 2) -> list:
    """Rings of the outline of metropolitan France (from download-aux), as
    [longitude, latitude] points rounded to ``decimals`` (about 1 km)."""
    geometry = json.loads((DATA_FOLDER / "france.geojson").read_text())["geometry"]
    polygons = geometry["coordinates"] if geometry["type"] == "MultiPolygon" else [geometry["coordinates"]]
    rings = []
    for polygon in polygons:
        ring = []
        for lon, lat in polygon[0]:
            point = [round(lon, decimals), round(lat, decimals)]
            if not ring or point != ring[-1]:
                ring.append(point)
        if len(ring) > 3:
            rings.append(ring)
    return rings


def service_route_map(services: pl.DataFrame, labels) -> dict:
    """Lines of each group of services, for the best-time page.

    A section joins two successive stops of a service (``service_paths``),
    in either direction; its count in a group is the number of the group's
    services that go through it. Returns the stations (name as written in
    the data, longitude, latitude), each group's sections as [station,
    station, count] and the outline of France. Requires ``download-aux``.
    """
    rows = run_rows()
    paths = service_paths(rows)
    sections = (
        services.select(SERVICE)
        .with_columns(group=pl.Series(labels))
        .join(paths, on=SERVICE, how="left", maintain_order="left")
        .drop_nulls("path")
        .with_columns(a=pl.col("path").list.slice(0, pl.col("path").list.len() - 1), b=pl.col("path").list.slice(1))
        .explode("a", "b")
        .with_columns(
            a=pl.min_horizontal("a", "b").replace(IATA_MATCH), b=pl.max_horizontal("a", "b").replace(IATA_MATCH)
        )
        .group_by("group", "a", "b")
        .len("count")
        .sort("group", "count", "a", "b", descending=[False, True, False, False])
    )
    names = (
        pl.concat(
            [
                rows.select(iata="origine_iata", name="origine"),
                rows.select(iata="destination_iata", name="destination"),
            ]
        )
        .with_columns(pl.col("iata").replace(IATA_MATCH))
        .group_by("iata", "name")
        .len()
        .sort("len", "name", descending=[True, False])
        .group_by("iata", maintain_order=True)
        .agg(pl.col("name").first())
    )
    stations = (
        pl.concat([sections.select(iata="a"), sections.select(iata="b")])
        .unique()
        .join(names, on="iata", how="left")
        .join(station_coordinates(), on="iata", how="left")
        .sort("iata")
    )
    missing = stations.filter(pl.col("latitude").is_null())
    if missing.height:
        print("No coordinates for", ", ".join(missing["iata"].to_list()), "(left out of the map)")
    stations = stations.drop_nulls("latitude").with_row_index("index")
    index = dict(zip(stations["iata"], stations["index"]))
    groups = [[] for _ in range(int(max(labels)) + 1)]
    for group, a, b, count in sections.iter_rows():
        if a in index and b in index:
            groups[group].append([index[a], index[b], count])
    return {
        "stations": [
            [name, round(lon, 3), round(lat, 3)]
            for name, lon, lat in stations.select("name", "longitude", "latitude").iter_rows()
        ],
        "groups": groups,
        "outline": france_outline(),
    }
