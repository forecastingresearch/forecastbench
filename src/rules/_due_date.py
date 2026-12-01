"""The instant a forecast due date starts, from which the market rules count days."""

from datetime import date, datetime, time, timezone

# The time zone of the datetimes stored in the question bank. A market's days to close are counted
# from the due date's midnight in it.
DUE_DATE_TIMEZONE = timezone.utc


def due_date_midnight(forecast_due_date: date) -> datetime:
    """Return the midnight that starts the forecast due date, in `DUE_DATE_TIMEZONE`.

    Args:
      forecast_due_date (date): The forecast due date
    """
    return datetime.combine(forecast_due_date, time(), tzinfo=DUE_DATE_TIMEZONE)
