"""Groups of trips ("Groupes de trajets") and of train services ("Groupes
de trains"). The commands that run them are in main.py: ``cluster-trips``
and ``cluster-trains``."""

from datetime import date, timedelta

import polars as pl

from max_stats.utils import (
    BOOKING_DAY,
    HAS_SEAT,
    MAXJEUNE_FOLDER,
    PEAK_FROM,
    holiday_peak_days,
    trip_filters,
)


def wasserstein_embedding(probability: list[list[float | None]], levels: int):
    """Embed a trip's (month x days before) matrix so that Euclidean distances
    are Wasserstein-2 distances.

    Each month's row is turned into a distribution over the booking days
    (0-30): the share of the month's seats seen at each number of days before
    departure. On a line, the Wasserstein-2 distance between two distributions
    is the L2 distance between their quantile functions, so each month is
    represented by its quantile function sampled at ``levels`` evenly spaced
    levels. The squared Euclidean distance between two embeddings is then the
    mean, over months, of the squared Wasserstein-2 distance (in days), and
    the mean of several embeddings is their Wasserstein barycenter: plain
    k-means clusters the trips with this distance.

    Months without any seat have no distribution: they take the trip's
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
    (one row per trip, ``n_months`` blocks of quantiles, see
    ``wasserstein_embedding``), for k = 1..``max_k``.

    - ``rms_days``: RMS distance of the trips to their centroid, in days.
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


def trip_embeddings(data: dict, levels: int = 100):
    """Wasserstein embeddings of all the trips of ``top_trips_data`` and
    the number of trip-months without seats that were filled."""
    import numpy as np

    embedded = [wasserstein_embedding(t["probability"], levels) for t in data["trips"]]
    return np.stack([e for e, _ in embedded]), sum(n for _, n in embedded)


def cluster_trip_data(data: dict, k: int, levels: int = 100, seed: int = 0) -> dict:
    """k-means of the trips of ``top_trips_data`` with the Wasserstein-2
    distance between their (month x days before) matrices.

    Groups are numbered by size, largest first. Returns, by trip, the group
    (``labels``) and the distance to its barycenter in days (``distance``);
    by group, the barycenter as a (month x days before) matrix of the share
    of the month's seats (``barycenters``); the silhouette of the clustering,
    and the k-means model and embeddings for further analysis.
    """
    import numpy as np
    from sklearn.cluster import KMeans
    from sklearn.metrics import silhouette_score

    n_months = len(data["months"])
    X, filled_months = trip_embeddings(data, levels)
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


# Train services: one (origin, destination, departure time) seen over many dates
SERVICE = ["origine", "destination", "heure_depart"]
SERVICES_FROM = date(2026, 3, 1)  # departures under the current quota releases
# Days before departure used in the distance: the J-30 row is missing for most
# columns (the snapshot taken 30 days before rarely lists the date yet)
DISTANCE_DAYS = 30
# Hyperparameters chosen with cluster-trains --choose on the November 2026 data
# (most stable pair with at least 3 groups; 16, 24 and 32 curve types are
# within 0.003 of each other, 4 groups is the clear peak)
TRAIN_CURVE_TYPES = 32
TRAIN_GROUPS = 4


def service_matrices(first: date = SERVICES_FROM):
    """Seat matrix of every train service departing from ``first``.

    A service is an (origin, destination, departure time) triple. Its matrix
    M has one row per number of days before departure (0-30) and one column
    per departure date; a cell is 1 if the service had a MAXJEUNE seat in
    that day's snapshot, 0 if not, and -1 if it was not listed (not running
    that date, or no snapshot). Rows of the same service and date (coupled
    trains with different numbers, several carriages) are merged: there is a
    seat if any of them has one. Buses, international trains and OUIGO are
    left out, as in ``booking_lead_time_table``, and so are legs between two
    stations of the same city.

    Returns the services (with their ``id``, the index in the array), the
    array of all matrices, shaped (service, date, days before), and the
    dates. Files are read one at a time and written into the array, which
    is about 200 MB for 45 000 services and 255 dates.
    """
    import numpy as np

    files = [
        (file, pl.scan_parquet(file).select(BOOKING_DAY).head(1).collect().item())
        for file in sorted(MAXJEUNE_FOLDER.glob("*.parquet"))
    ]
    last = max(day for _, day in files)
    dates = pl.date_range(first, last, eager=True).to_list()
    services = pl.DataFrame(
        schema={"origine": pl.String, "destination": pl.String, "heure_depart": pl.Time, "id": pl.Int32}
    )
    matrices = np.full((30_000, len(dates), 31), -1, dtype=np.int8)
    for file, booking_day in files:
        if booking_day < first - timedelta(days=30):
            continue
        cells = (
            pl.scan_parquet(file)
            .filter(
                *trip_filters(name="origine"),
                *trip_filters(name="destination"),
                ~pl.col("axe").str.starts_with("OUIGO"),
                pl.col("date").is_between(first, last),
                # legs within one city (Lyon Part-Dieu -> Perrache) are not trips
                pl.col("origine") != pl.col("destination"),
            )
            .with_columns(days_before=(pl.col("date") - BOOKING_DAY).dt.total_days())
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
                grow = np.full((10_000, len(dates), 31), -1, dtype=np.int8)
                matrices = np.concatenate([matrices, grow])
        cells = cells.join(services, on=SERVICE)
        i = cells["id"].to_numpy()
        j = (cells["date"].to_numpy() - np.datetime64(first)).astype("timedelta64[D]").astype(int)
        k = cells["days_before"].to_numpy()
        # A day with two snapshots keeps the seat if either had one
        matrices[i, j, k] = np.maximum(matrices[i, j, k], cells["seat"].cast(pl.Int8).to_numpy())
    return services, matrices[: services.height], dates


def train_cluster_input(min_dates: int = 100) -> dict:
    """Services proposed on at least ``min_dates`` departure dates, with
    their matrices and their columns (one booking curve per departure date,
    J-0..J-29) for the distance.

    The few missing cells of a listed column (about 1%: days without
    snapshot) take the value of the nearest observed day of that column.
    """
    import numpy as np

    services, matrices, dates = service_matrices()
    observed = (matrices >= 0).any(axis=2)  # (service, date): proposed that date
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
        "dates": dates,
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


def choose_train_clusters(
    data: dict,
    curve_types: tuple = (8, 16, 24, 32),
    groups: range = range(2, 13),
    n_boot: int = 10,
    seed: int = 0,
) -> pl.DataFrame:
    """Scores of each (number of curve types, number of groups) pair.

    ``stability``: adjusted Rand index between the groups of all the data and
    the groups refitted (another seed) on bootstrap samples where each
    service's columns are drawn with replacement, i.e. other departure dates
    of the same trains; mean and 10th percentile over ``n_boot`` samples.
    ``silhouette``: on 3000 services, comparable only for the same number of
    curve types. The chosen pair is the most stable one with at least 3
    groups: 2 groups are always the most stable split (trains with many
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


def fit_train_clusters(data: dict, curve_types: int, groups: int, seed: int = 0) -> dict:
    """Groups of train services: k-means of their curve-type shares with the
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


def train_cluster_page_data(data: dict, fit: dict, n_members: int = 30) -> dict:
    """Groups of train services for a page: for each group,
    its curve-type shares, a few facts, and the matrices of its
    ``n_members`` most typical services, each packed as 2 bits per cell
    (0: not listed, 1: no seat, 2: seat; cells in date-major order)."""
    import base64
    import numpy as np

    services, matrices = data["services"], data["matrices"]
    hours = np.array([t.hour + t.minute / 60 for t in services["heure_depart"].to_list()])
    holiday_eves = set(holiday_peak_days())
    peak_day = np.array([d.isoweekday() in (5, 7) or d in holiday_eves for d in data["dates"]])
    afternoon = hours >= PEAK_FROM.hour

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
        trips = (
            services[rows.tolist()]
            .group_by("origine", "destination")
            .len()
            .sort("len", "origine", "destination", descending=[True, False, False])
            .head(5)
        )
        groups.append(
            {
                "size": len(rows),
                "seat_share": round(float((member == 1).sum() / (member >= 0).sum()), 4),
                "median_hour": float(np.median(hours[rows])),
                "peak_share": round(float((afternoon[rows][:, None] & peak_day[None, :] & (member >= 0).any(axis=2)).sum()
                                          / (member >= 0).any(axis=2).sum()), 4),
                "curve_shares": np.round(fit["center_shares"][g], 4).tolist(),
                "top_trips": [[o, d, n] for o, d, n in trips.iter_rows()],
                "members": [
                    {
                        "origin": services["origine"][r],
                        "destination": services["destination"][r],
                        "time": f"{services['heure_depart'][r]:%H:%M}",
                        "dates": int(data["observed"][r].sum()),
                        "seat_share": round(float((matrices[r] == 1).sum() / (matrices[r] >= 0).sum()), 4),
                        "distance": round(float(fit["distance"][r]), 3),
                        "matrix": pack(matrices[r]),
                    }
                    for r in typical.tolist()
                ],
            }
        )
    return {
        "dates": [f"{d:%Y-%m-%d}" for d in data["dates"]],
        "min_dates": data["min_dates"],
        "services": len(matrices),
        "curve_types": np.round(fit["curve_types"], 3).tolist(),
        "groups": groups,
    }
