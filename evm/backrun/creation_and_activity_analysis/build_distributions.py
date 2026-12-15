"""Generate the four pool-count distributions used in the sandwich analysis.

For every victim expanded from a population sandwich row and represented in
the completed event summary, this script reports:

1. the number of canonical two-token pools for the sandwiched A-B pair;
2. the number of those A-B pools active at ``victim_block - 1``;
3. ``min(pools involving A, pools involving B)``; and
4. the analogous minimum over active pools at ``victim_block - 1``.

Every event must have an exact canonical count for all four metrics; the
script stops otherwise.  Direct A-B activity is recomputed from the
``state_is_active`` field: the pool's historical state, except that a V3
source pool with zero current-range liquidity whose same-block front-run swapped
through it counts as active (``activity_inferred_from_observed_swap``).
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

import polars as pl


DEFAULT_EVENTS = Path("completed_pool_counts_by_event.parquet")
DEFAULT_AB_ACTIVITY = Path(
    "ab_pool_activity_at_victim_previous_block.parquet"
)
DEFAULT_VICTIMS = (
    Path(__file__).resolve().parent
    / "output"
    / "sandwich_victim_events.parquet"
)
DEFAULT_OUTPUT_DIR = Path("pool_count_distributions")

METRICS = (
    {
        "name": "ab_pool_count",
        "column": "created_pool_count_exact",
        "filename": "ab_pool_count_distribution.csv",
        "definition": (
            "Canonical physical two-token pools containing both A and B, "
            "created no later than victim_block - 1"
        ),
    },
    {
        "name": "active_ab_pool_count",
        "column": "strict_active_ab_pool_count_exact",
        "filename": "active_ab_pool_count_distribution.csv",
        "definition": (
            "Canonical A-B pools with positive historical liquidity at "
            "victim_block - 1, plus the sandwiched source pool when the "
            "front-run swapped through it in the victim's block"
        ),
    },
    {
        "name": "min_incident_pool_count",
        "column": "min_created_pool_count_exact",
        "filename": "min_incident_pool_count_distribution.csv",
        "definition": (
            "min(canonical pools involving A, canonical pools involving B), "
            "using pools created no later than victim_block - 1"
        ),
    },
    {
        "name": "active_min_incident_pool_count",
        "column": "min_active_pool_count_exact",
        "filename": "active_min_incident_pool_count_distribution.csv",
        "definition": (
            "min(active pools involving A, active pools involving B) at "
            "victim_block - 1"
        ),
    },
)

BIN_LABELS = (
    "0",
    "1",
    "2",
    "3",
    "4-5",
    "6-10",
    "11-20",
    "21-50",
    "51-100",
    ">100",
)


def input_record(path: Path) -> dict[str, str]:
    """File name and SHA-256 of an input, for the run summary."""

    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return {"file": path.name, "sha256": digest.hexdigest()}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--victims", type=Path, default=DEFAULT_VICTIMS)
    parser.add_argument("--events", type=Path, default=DEFAULT_EVENTS)
    parser.add_argument("--ab-activity", type=Path, default=DEFAULT_AB_ACTIVITY)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    return parser.parse_args()


def require_columns(frame: pl.DataFrame, columns: set[str], label: str) -> None:
    missing = sorted(columns - set(frame.columns))
    if missing:
        raise ValueError(f"{label} is missing required columns: {missing}")


def validate_normalized_pairs(events: pl.DataFrame) -> None:
    columns = {"normalized_token0", "normalized_token1"}
    require_columns(events, columns, "event summary")
    address_pattern = r"^0x[0-9a-f]{40}$"
    for column in sorted(columns):
        value = pl.col(column).cast(pl.String, strict=False)
        invalid = events.filter(
            value.is_null() | ~value.str.contains(address_pattern)
        )
        if invalid.height:
            raise ValueError(
                f"event summary has {invalid.height:,} invalid {column} values"
            )
    if events.filter(
        pl.col("normalized_token0") == pl.col("normalized_token1")
    ).height:
        raise ValueError("event summary contains a non-two-token normalized pair")


def victim_cohort(victims: pl.DataFrame) -> dict[str, int]:
    """Summarize the already-expanded sandwich victim universe."""

    require_columns(
        victims,
        {"front_tx", "victim_tx", "back_tx"},
        "victim-event table",
    )
    return {
        "sandwich_round_trips": victims.select(
            "front_tx", "back_tx"
        ).unique().height,
        "victim_events": victims.height,
    }


def validate_victim_universe(
    events: pl.DataFrame, victims: pl.DataFrame
) -> None:
    """Reconcile one event per expanded sandwich victim."""

    keys = ["front_tx", "victim_tx", "back_tx"]
    positions = ["front_block", "victim_block", "victim_tx_index", "back_block"]
    require_columns(events, {*keys, *positions}, "event summary")
    require_columns(victims, {*keys, *positions}, "victim-event table")
    if sum(victims.select(*keys, *positions).null_count().row(0)):
        raise ValueError("victim-event table contains null keys or blocks")
    if events.select(keys).unique().height != events.height:
        raise ValueError("event summary contains duplicate victim keys")
    if sum(events.select(*keys, *positions).null_count().row(0)):
        raise ValueError("event summary contains null event keys or blocks")
    if events.filter(
        (pl.col("front_block") > pl.col("victim_block"))
        | (pl.col("victim_block") > pl.col("back_block"))
    ).height:
        raise ValueError("event summary has an invalid transaction interval")

    source = victims.select(
        *keys,
        pl.col("front_block").alias("source_front_block"),
        pl.col("victim_block").alias("source_victim_block"),
        pl.col("victim_tx_index").alias("source_victim_tx_index"),
        pl.col("back_block").alias("source_back_block"),
    )
    if source.select(keys).unique().height != source.height:
        raise ValueError("victim-event table contains duplicate victim keys")
    if source.filter(
        (pl.col("source_front_block") > pl.col("source_victim_block"))
        | (pl.col("source_victim_block") > pl.col("source_back_block"))
    ).height:
        raise ValueError("victim-event table has an invalid interval")
    if source.height != events.height:
        raise ValueError(
            "event summary does not have one row per sandwich victim"
        )
    if events.join(source, on=keys, how="anti").height:
        raise ValueError(
            "event summary contains a victim absent from the victim-event table"
        )
    reconciled = events.join(source, on=keys, how="inner", validate="1:1")
    if reconciled.filter(
        (pl.col("front_block") != pl.col("source_front_block"))
        | (pl.col("victim_block") != pl.col("source_victim_block"))
        | (pl.col("victim_tx_index") != pl.col("source_victim_tx_index"))
        | (pl.col("back_block") != pl.col("source_back_block"))
    ).height:
        raise ValueError("event summary blocks do not match the victim-event table")


def strict_ab_activity_by_event(activity: pl.DataFrame) -> pl.DataFrame:
    """Collapse creation rows to canonical pools and aggregate strict state."""

    require_columns(
        activity,
        {
            "event_id",
            "canonical_pool_key",
            "pool_identity_resolved",
            "is_sandwiched_pool",
            "state_is_active",
            "pool_is_valid",
        },
        "A-B activity",
    )

    # Keep one output row for every event, including events whose only rows
    # are verified signature collisions.  Exact counts require both explicit
    # pool validation and a resolved canonical identity.  A null in either
    # field is an unknown observation, not a row to discard.
    event_ids = activity.select("event_id").unique()
    known = activity.filter(
        (pl.col("pool_is_valid") == True)  # noqa: E712
        & (pl.col("pool_identity_resolved") == True)  # noqa: E712
        & pl.col("canonical_pool_key").is_not_null()
    )
    unknown = (
        activity.filter(
            (pl.col("pool_is_valid").is_null())
            | (
                (pl.col("pool_is_valid") == True)  # noqa: E712
                & (
                    (pl.col("pool_identity_resolved") != True)  # noqa: E712
                    | pl.col("pool_identity_resolved").is_null()
                    | pl.col("canonical_pool_key").is_null()
                )
            )
        )
        .group_by("event_id")
        .agg(pl.len().alias("unknown_creation_row_count"))
    )
    canonical = (
        known.group_by(["event_id", "canonical_pool_key"])
        .agg(
            pl.col("state_is_active")
            .drop_nulls()
            .n_unique()
            .alias("non_null_state_count"),
            pl.col("state_is_active")
            .drop_nulls()
            .first()
            .alias("first_non_null_state"),
            pl.col("is_sandwiched_pool")
            .fill_null(False)
            .any()
            .alias("is_verified_sandwiched_pool"),
        )
        .with_columns(
            pl.when(pl.col("non_null_state_count") == 1)
            .then(pl.col("first_non_null_state"))
            .otherwise(pl.lit(None, dtype=pl.Boolean))
            .alias("canonical_strict_state")
        )
        .group_by("event_id")
        .agg(
            pl.len().alias("known_created_ab_pool_count"),
            (pl.col("canonical_strict_state") == True)  # noqa: E712
            .sum()
            .alias("strict_known_active_ab_pool_count"),
            pl.col("canonical_strict_state")
            .null_count()
            .alias("known_identity_unknown_state_count"),
            pl.col("is_verified_sandwiched_pool")
            .sum()
            .alias("strict_verified_sandwiched_pool_match_count"),
        )
    )
    return (
        event_ids.join(canonical, on="event_id", how="left")
        .join(unknown, on="event_id", how="left")
        .with_columns(
            pl.col("known_created_ab_pool_count").fill_null(0),
            pl.col("strict_known_active_ab_pool_count").fill_null(0),
            pl.col("known_identity_unknown_state_count").fill_null(0),
            pl.col("unknown_creation_row_count").fill_null(0),
            pl.col("strict_verified_sandwiched_pool_match_count").fill_null(0),
        )
        .with_columns(
            (
                pl.col("known_identity_unknown_state_count")
                + pl.col("unknown_creation_row_count")
            ).alias("strict_unknown_ab_pool_count"),
            (
                pl.col("strict_verified_sandwiched_pool_match_count") == 1
            ).alias("strict_exactly_one_verified_sandwiched_pool_match"),
            pl.when(
                (pl.col("unknown_creation_row_count") == 0)
                & (
                    pl.col("strict_verified_sandwiched_pool_match_count")
                    == 1
                )
            )
            .then(pl.col("known_created_ab_pool_count"))
            .otherwise(None)
            .cast(pl.Int64)
            .alias("activity_created_ab_pool_count_exact"),
        )
        .with_columns(
            pl.when(
                (pl.col("strict_unknown_ab_pool_count") == 0)
                & pl.col(
                    "strict_exactly_one_verified_sandwiched_pool_match"
                )
            )
            .then(pl.col("strict_known_active_ab_pool_count"))
            .otherwise(None)
            .cast(pl.Int64)
            .alias("strict_active_ab_pool_count_exact")
        )
        .drop("known_identity_unknown_state_count")
    )


def exact_distribution(events: pl.DataFrame, column: str) -> pl.DataFrame:
    return (
        events.filter(pl.col(column).is_not_null())
        .group_by(column)
        .agg(pl.len().alias("case_count"))
        .rename({column: "pool_count"})
        .with_columns(pl.col("pool_count").cast(pl.Int64))
        .sort("pool_count")
    )


def bin_label(value: int) -> str:
    if value <= 3:
        return str(value)
    if value <= 5:
        return "4-5"
    if value <= 10:
        return "6-10"
    if value <= 20:
        return "11-20"
    if value <= 50:
        return "21-50"
    if value <= 100:
        return "51-100"
    return ">100"


def binned_distribution(
    distributions: dict[str, pl.DataFrame],
) -> pl.DataFrame:
    rows: list[dict[str, Any]] = []
    for label in BIN_LABELS:
        row: dict[str, Any] = {"pool_count_bin": label}
        for metric in METRICS:
            name = str(metric["name"])
            frame = distributions[name]
            row[name] = sum(
                int(case_count)
                for pool_count, case_count in frame.iter_rows()
                if bin_label(int(pool_count)) == label
            )
        rows.append(row)
    return pl.DataFrame(rows)


def metric_summary(
    events: pl.DataFrame,
    distribution: pl.DataFrame,
    metric: dict[str, str],
) -> dict[str, Any]:
    column = metric["column"]
    values = events[column].drop_nulls()
    exact_cases = len(values)
    if int(distribution["case_count"].sum()) != exact_cases:
        raise ValueError(f"frequency total does not reconcile for {metric['name']}")
    summary: dict[str, Any] = {
        "definition": metric["definition"],
        "exact_cases": exact_cases,
    }
    if exact_cases == 0:
        return summary | {
            "min": None,
            "median": None,
            "mean": None,
            "p90": None,
            "p95": None,
            "p99": None,
            "max": None,
        }
    return summary | {
        "min": int(values.min()),
        "median": float(values.median()),
        "mean": float(values.mean()),
        "p90": int(values.quantile(0.90, interpolation="nearest")),
        "p95": int(values.quantile(0.95, interpolation="nearest")),
        "p99": int(values.quantile(0.99, interpolation="nearest")),
        "max": int(values.max()),
    }


def matched_comparison(
    events: pl.DataFrame, direct_column: str, incident_column: str
) -> dict[str, int | float | None]:
    common = events.filter(
        pl.col(direct_column).is_not_null()
        & pl.col(incident_column).is_not_null()
    ).with_columns(
        (pl.col(incident_column) - pl.col(direct_column)).alias("difference")
    )
    violations = common.filter(pl.col("difference") < 0).height
    if violations:
        raise ValueError(
            f"incident minimum is below direct A-B count in {violations} cases"
        )
    counts: dict[str, int | float | None] = {
        "common_exact_cases": common.height,
        "equal_cases": common.filter(pl.col("difference") == 0).height,
        "incident_greater_cases": common.filter(pl.col("difference") > 0).height,
    }
    if common.is_empty():
        return counts | {
            "mean_difference": None,
            "median_difference": None,
            "p90_difference": None,
            "max_difference": None,
        }
    return counts | {
        "mean_difference": float(common["difference"].mean()),
        "median_difference": float(common["difference"].median()),
        "p90_difference": int(
            common["difference"].quantile(0.90, interpolation="nearest")
        ),
        "max_difference": int(common["difference"].max()),
    }


def write_outputs(
    args: argparse.Namespace,
    events: pl.DataFrame,
    distributions: dict[str, pl.DataFrame],
    cohort: dict[str, int],
) -> None:
    args.output_dir.mkdir(parents=True, exist_ok=True)
    event_output = args.output_dir / "event_pool_counts.parquet"
    events.select(
        "event_id",
        "front_tx",
        "victim_tx",
        "back_tx",
        "front_block",
        "victim_block",
        "victim_tx_index",
        "back_block",
        "snapshot_block",
        "normalized_token0",
        "normalized_token1",
        "verified_sandwiched_pool_match_count",
        "exactly_one_verified_sandwiched_pool_match",
        pl.col("created_pool_count_exact").alias("ab_pool_count"),
        pl.col("strict_active_ab_pool_count_exact").alias(
            "active_ab_pool_count"
        ),
        pl.col("min_created_pool_count_exact").alias(
            "min_incident_pool_count"
        ),
        pl.col("min_active_pool_count_exact").alias(
            "active_min_incident_pool_count"
        ),
    ).write_parquet(event_output, compression="zstd", statistics=True)
    for metric in METRICS:
        distributions[metric["name"]].write_csv(
            args.output_dir / metric["filename"]
        )

    binned = binned_distribution(distributions)
    binned.write_csv(args.output_dir / "all_four_distributions_binned.csv")

    summary = {
        "total_events": events.height,
        "cohort": cohort
        | {
            "definition": (
                "victim_txs expanded from the population sandwich rows, "
                "restricted to the victims in the private-victim list"
            ),
        },
        "inputs": {
            "victims": input_record(args.victims),
            "events": input_record(args.events),
            "ab_activity": input_record(args.ab_activity),
        },
        "snapshot": "strict end of victim_block - 1",
        "pool_universe": "pool_creation_two_token.parquet",
        "metrics": {
            metric["name"]: metric_summary(
                events, distributions[metric["name"]], metric
            )
            for metric in METRICS
        },
        "matched_comparisons": {
            "created": matched_comparison(
                events,
                "created_pool_count_exact",
                "min_created_pool_count_exact",
            ),
            "active": matched_comparison(
                events,
                "strict_active_ab_pool_count_exact",
                "min_active_pool_count_exact",
            ),
        },
        "outputs": {
            metric["name"]: metric["filename"]
            for metric in METRICS
        }
        | {
            "binned": "all_four_distributions_binned.csv",
            "events": event_output.name,
        },
    }
    (args.output_dir / "pool_count_distributions_summary.json").write_text(
        json.dumps(summary, indent=2) + "\n"
    )


def main() -> None:
    args = parse_args()
    events = pl.read_parquet(args.events)
    require_columns(
        events,
        {
            "event_id",
            "victim_block",
            "snapshot_block",
            "created_pool_count_exact",
            "verified_sandwiched_pool_match_count",
            "min_created_pool_count_exact",
            "min_active_pool_count_exact",
        },
        "event summary",
    )
    if events["event_id"].n_unique() != events.height:
        raise ValueError("event summary contains duplicate event IDs")
    validate_normalized_pairs(events)
    victims = pl.read_parquet(args.victims)
    cohort = victim_cohort(victims)
    validate_victim_universe(events, victims)
    if events.filter(
        pl.col("snapshot_block").is_null()
        | (pl.col("snapshot_block") != pl.col("victim_block") - 1)
    ).height:
        raise ValueError("one or more events use a nonstandard snapshot block")

    activity = pl.read_parquet(args.ab_activity)
    require_columns(
        activity,
        {
            "event_id",
            "front_tx",
            "victim_tx",
            "back_tx",
            "front_block",
            "victim_block",
            "back_block",
            "block_number",
            "snapshot_block",
        },
        "A-B activity",
    )
    if activity.filter(
        pl.col("victim_block").is_null()
        | pl.col("back_block").is_null()
        | pl.col("snapshot_block").is_null()
        | pl.col("block_number").is_null()
        | (pl.col("snapshot_block") != pl.col("victim_block") - 1)
    ).height:
        raise ValueError("one or more A-B state rows use a nonstandard snapshot")
    if activity.filter(pl.col("block_number") > pl.col("snapshot_block")).height:
        raise ValueError("one or more A-B pools were created after the snapshot")
    activity_events = activity.select(
        "event_id",
        "front_tx",
        "victim_tx",
        "back_tx",
        "front_block",
        "victim_block",
        "back_block",
        "snapshot_block",
    ).unique()
    if activity_events.height != events.height:
        raise ValueError("A-B activity does not map uniquely to every event")
    event_mapping = activity_events.join(
        events.select(
            "event_id",
            "front_tx",
            "victim_tx",
            "back_tx",
            "front_block",
            "victim_block",
            "back_block",
            "snapshot_block",
        ),
        on="event_id",
        how="inner",
        suffix="_event",
        validate="1:1",
    )
    if event_mapping.height != events.height or event_mapping.filter(
        (pl.col("front_tx") != pl.col("front_tx_event"))
        | (pl.col("victim_tx") != pl.col("victim_tx_event"))
        | (pl.col("back_tx") != pl.col("back_tx_event"))
        | (pl.col("front_block") != pl.col("front_block_event"))
        | (pl.col("victim_block") != pl.col("victim_block_event"))
        | (pl.col("back_block") != pl.col("back_block_event"))
        | (pl.col("snapshot_block") != pl.col("snapshot_block_event"))
    ).height:
        raise ValueError("A-B activity event keys do not match the event summary")
    strict = strict_ab_activity_by_event(activity)
    if strict.height != events.height:
        raise ValueError("strict A-B state summary does not cover every event")
    events = events.join(strict, on="event_id", how="left", validate="1:1")
    if events.filter(
        ~pl.col("verified_sandwiched_pool_match_count").eq_missing(
            pl.col("strict_verified_sandwiched_pool_match_count")
        )
    ).height:
        raise ValueError(
            "event-summary source-pool match counts disagree with A-B activity"
        )
    events = events.with_columns(
        pl.col("strict_verified_sandwiched_pool_match_count").alias(
            "verified_sandwiched_pool_match_count"
        ),
        pl.col("strict_exactly_one_verified_sandwiched_pool_match").alias(
            "exactly_one_verified_sandwiched_pool_match"
        ),
        pl.when(
            pl.col("strict_exactly_one_verified_sandwiched_pool_match")
        )
        .then(pl.col("min_created_pool_count_exact"))
        .otherwise(None)
        .alias("min_created_pool_count_exact"),
        pl.when(
            pl.col("strict_exactly_one_verified_sandwiched_pool_match")
        )
        .then(pl.col("min_active_pool_count_exact"))
        .otherwise(None)
        .alias("min_active_pool_count_exact"),
    ).drop(
        "strict_verified_sandwiched_pool_match_count",
        "strict_exactly_one_verified_sandwiched_pool_match",
    )
    # The created A-B count is recomputed from the canonical A-B activity
    # rows and must equal the event summary's count.
    created_count_mismatches = events.filter(
        ~pl.col("created_pool_count_exact").eq_missing(
            pl.col("activity_created_ab_pool_count_exact")
        )
    ).height
    if created_count_mismatches:
        raise ValueError(
            "canonical A-B activity disagrees with the event summary's created "
            f"A-B pool count in {created_count_mismatches} events"
        )
    events = events.drop("activity_created_ab_pool_count_exact")

    exact_columns = [str(metric["column"]) for metric in METRICS]
    inexact = events.filter(
        pl.any_horizontal(
            [pl.col(column).is_null() for column in exact_columns]
        )
    )
    if inexact.height:
        raise ValueError(
            f"{inexact.height:,} victim events lack at least one exact count; "
            "inspect the activity outputs instead of publishing guessed values"
        )

    distributions = {
        metric["name"]: exact_distribution(events, metric["column"])
        for metric in METRICS
    }
    write_outputs(args, events, distributions, cohort)

    print(f"Processed {events.height:,} sandwich events")
    print(f"Wrote distributions to {args.output_dir}")


if __name__ == "__main__":
    main()
