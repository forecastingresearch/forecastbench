"""The helpers any benchmark's steps call."""

from datetime import date, timedelta

from core.protocols import Source

# A cadence is true at least once a year.
MAX_DAYS_BETWEEN_SCHEDULED_NIGHTS = 366


def is_stale(source: Source, through: date, night: date) -> bool:
    """Whether a source is current through a night older than its last scheduled night.

    The last scheduled night is the last night on or before `night` that the source's cadence
    says: `night` itself for a source without a cadence, the last Wednesday for ACLED. A dataset's
    publication lag is not staleness: the series has no value for those dates yet.

    Args:
      source (Source): The source
      through (date): The night the source is current through
      night (date): The night the step runs for

    Raises:
      ValueError: The source's cadence says none of the year's nights up to `night`.
    """
    scheduled = night
    while source.cadence is not None and not source.cadence(scheduled):
        scheduled -= timedelta(days=1)
        if (night - scheduled).days > MAX_DAYS_BETWEEN_SCHEDULED_NIGHTS:
            raise ValueError(
                f"The cadence of `{source.name}` says none of the year's nights up to {night}."
            )
    return through < scheduled
