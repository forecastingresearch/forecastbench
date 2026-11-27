"""Log how the sampled questions compare with the available ones."""

import logging
from datetime import datetime

import pandas as pd

from core.benchmark import QuestionSamplingConfig
from core.types import Audience

from ._binning import add_bin_columns, get_bin_label

logger = logging.getLogger(__name__)


def _log_bin_dimension(
    dim_name: str,
    bin_configs: list[dict],
    bin_type: str,
    sampled_series: pd.Series,
    available_series: pd.Series,
    n_target: int,
    prefix: str,
) -> list[tuple[str, int, int]]:
    """Log sampling results for a single bin dimension and return shortfall descriptions.

    Args:
        dim_name (str): Display name for the dimension (e.g., "Market Value")
        bin_configs (list[dict]): Bin config dicts with min, max, weight keys
        bin_type (str): Bin type for get_bin_label ("market_value" or "time_horizon")
        sampled_series (pd.Series): Bin labels for sampled questions
        available_series (pd.Series): Bin labels for all available questions
        n_target (int): Total number of questions targeted for this source
        prefix (str): Short prefix for shortfall labels (e.g., "MV", "TH")

    Returns
        shortfalls (list[tuple[str, int, int]]): (label, got, want) for bins below target
    """
    shortfalls = []
    sampled_counts = sampled_series.value_counts()
    available_counts = available_series.value_counts()
    max_label_len = max(len(get_bin_label(c, bin_type)) for c in bin_configs)
    max_label_len = max(max_label_len, len(dim_name))

    logger.info("")
    logger.info(f"  {dim_name:<{max_label_len}}  Got/Want [Avail]")
    for config in bin_configs:
        bin_label = get_bin_label(config, bin_type)
        want = int(round(n_target * config["weight"]))
        got = int(sampled_counts.get(bin_label, 0))
        avail = int(available_counts.get(bin_label, 0))
        marker = " *" if got < want and avail <= want else ""
        logger.info(f"  {bin_label:<{max_label_len}}  {got:>3}/{want:<3} [{avail:>5}]{marker}")
        if got < want:
            shortfalls.append((f"{prefix} {bin_label}", got, want))

    got_unknown = int(sampled_counts.get("unknown", 0))
    avail_unknown = int(available_counts.get("unknown", 0))
    if avail_unknown > 0 or got_unknown > 0:
        logger.info(
            f"  {'unknown':<{max_label_len}}  {got_unknown:>3}/{'0':<3} [{avail_unknown:>5}]"
        )

    return shortfalls


def log_source_sampling(
    source: str,
    df_sampled: pd.DataFrame,
    df_available: pd.DataFrame,
    n_target: int,
    forecast_datetime: datetime,
    *,
    cfg: QuestionSamplingConfig,
    market: bool,
) -> list[tuple[str, int, int]]:
    """Log compact sampling results for a single source.

    For market sources, shows market value and time horizon bin distributions.
    For data sources, shows category distribution.

    Args:
        source (str): Source name (e.g., "polymarket", "acled")
        df_sampled (pd.DataFrame): Sampled questions
        df_available (pd.DataFrame): All available questions for this source
        n_target (int): Number of questions targeted for this source
        forecast_datetime (datetime): The forecast due date the time horizon is measured from
        cfg (QuestionSamplingConfig): The benchmark's sampling config, with the bins
        market (bool): Whether the source is a market source

    Returns
        shortfalls (list[tuple[str, int, int]]): (label, got, want) for bins below target
    """
    got = len(df_sampled)
    shortfalls = []

    logger.info("")
    logger.info(f"{source}  {got}/{n_target} sampled from {len(df_available):,} available")

    if market:
        df_sampled_bins = add_bin_columns(df_sampled.copy(), forecast_datetime, cfg)
        df_available_bins = add_bin_columns(df_available.copy(), forecast_datetime, cfg)

        shortfalls.extend(
            _log_bin_dimension(
                "Market Value",
                cfg.market_value_bins,
                "market_value",
                df_sampled_bins["market_value_bin"],
                df_available_bins["market_value_bin"],
                n_target,
                prefix="MV",
            )
        )
        shortfalls.extend(
            _log_bin_dimension(
                "Time Horizon",
                cfg.time_horizon_bins,
                "time_horizon",
                df_sampled_bins["time_horizon_bin"],
                df_available_bins["time_horizon_bin"],
                n_target,
                prefix="TH",
            )
        )
    else:
        # Data source - show category distribution
        categories = sorted(df_available["category"].unique())
        n_categories = len(categories)
        ideal_per_cat = n_target / n_categories if n_categories > 0 else 0

        sampled_counts = df_sampled["category"].value_counts()
        available_counts = df_available["category"].value_counts()

        max_cat_len = max((len(c) for c in categories), default=8)
        max_cat_len = max(max_cat_len, len("Category"))

        logger.info("")
        logger.info(f"  {'Category':<{max_cat_len}}  Got/Want [Avail]")
        for cat in categories:
            got_cat = int(sampled_counts.get(cat, 0))
            avail_cat = int(available_counts.get(cat, 0))
            want_cat = int(round(ideal_per_cat))
            marker = " *" if got_cat < want_cat and avail_cat <= want_cat else ""
            logger.info(
                f"  {cat:<{max_cat_len}}  {got_cat:>3}/{want_cat:<3} [{avail_cat:>5}]{marker}"
            )
            if got_cat < want_cat:
                shortfalls.append((cat, got_cat, want_cat))

    return shortfalls


def log_all_market_source_sampling(
    df_sampled: pd.DataFrame,
    df_available: pd.DataFrame,
    n_target: int,
    question_set_target: Audience,
    forecast_datetime: datetime,
    cfg: QuestionSamplingConfig,
) -> None:
    """Log market-value/time-horizon sampling results across all market sources combined.

    Args:
        df_sampled (pd.DataFrame): Sampled market questions
        df_available (pd.DataFrame): All available market questions
        n_target (int): Number of market questions targeted
        question_set_target (Audience): Question set target
        forecast_datetime (datetime): The forecast due date the time horizon is measured from
        cfg (QuestionSamplingConfig): The benchmark's sampling config, with the bins
    """
    separator_len = 65
    logger.info("")
    logger.info(f"{'=' * separator_len}")
    logger.info(
        f"ALL MARKET SOURCES ({question_set_target.name}) "
        f"{len(df_sampled)}/{n_target} sampled from {len(df_available):,} available"
    )
    logger.info(f"{'=' * separator_len}")

    df_sampled_bins = add_bin_columns(df_sampled.copy(), forecast_datetime, cfg)
    df_available_bins = add_bin_columns(df_available.copy(), forecast_datetime, cfg)

    _log_bin_dimension(
        "Market Value",
        cfg.market_value_bins,
        "market_value",
        df_sampled_bins["market_value_bin"],
        df_available_bins["market_value_bin"],
        n_target,
        prefix="MV",
    )
    _log_bin_dimension(
        "Time Horizon",
        cfg.time_horizon_bins,
        "time_horizon",
        df_sampled_bins["time_horizon_bin"],
        df_available_bins["time_horizon_bin"],
        n_target,
        prefix="TH",
    )


def log_sampling_summary(
    source_summaries: list[tuple[str, int, int, list]],
    question_set_target: Audience,
) -> None:
    """Log a compact summary table of all sources.

    Args:
        source_summaries (list[tuple]): (source, got, want, shortfalls) per source
        question_set_target (Audience): Question set target
    """
    header = f"SAMPLING SUMMARY ({question_set_target.name})"

    max_name = max((len(s[0]) for s in source_summaries), default=10)
    max_name = max(max_name, len("Source"))
    separator_len = max_name + 55

    logger.info("")
    logger.info(f"{'=' * separator_len}")
    logger.info(header)
    logger.info(f"{'=' * separator_len}")
    logger.info(f"  {'Source':<{max_name}}   Got/Want  Biggest shortfall")
    logger.info(f"  {'-' * (separator_len - 2)}")

    total_got = 0
    total_want = 0
    for source, got, want, shortfalls in source_summaries:
        total_got += got
        total_want += want
        if shortfalls:
            # Find the biggest shortfall by absolute gap (want - got)
            biggest = max(shortfalls, key=lambda s: s[2] - s[1])
            shortfall_str = f"* {biggest[0]}: {biggest[1]}/{biggest[2]}"
        else:
            shortfall_str = ""
        logger.info(f"  {source:<{max_name}}  {got:>4}/{want:<4} {shortfall_str}")

    logger.info(f"  {'-' * (separator_len - 2)}")
    logger.info(f"  {'Total':<{max_name}}  {total_got:>4}/{total_want:<4}")
