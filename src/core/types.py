"""The types every component shares: the enums, the pandera frame schemas, the records.

What crosses a stage boundary follows one rule. Bulk rows are frames with a named pandera schema.
The small records with few instances and many fields are dataclasses, and a dataclass that carries
rows carries them as a frame and validates it on construction.

Frames with coerce=True are used as the type-casting step when reading data
from disk: read loosely with pd.read_json, then call Schema.validate(df) to
coerce columns to the declared types and catch structural problems early.
"""

import json
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date
from enum import Enum, auto
from typing import Any, Self, cast

import pandas as pd
import pandera.pandas as pa
from pandera.typing import DataFrame, Series

from core.constants import RETIRED_FORECASTERS
from core.run_mode import RunMode


class QuestionType(Enum):
    """The shape of a question and of a forecast on it."""

    BINARY = "binary"
    NUMERIC = "numeric"
    COMBINATION = "combination"


class SourceType(Enum):
    """Whether a source is market-based or dataset-based."""

    MARKET = auto()
    DATASET = auto()


class Audience(str, Enum):
    """Who a question set is for. Used throughout sampling and writing."""

    LLM = "llm"
    HUMAN = "human"


class Output(Enum):
    """What a benchmark can release to the datasets repository."""

    QUESTION_SETS = auto()
    FORECAST_SETS = auto()
    RESOLUTION_SETS = auto()
    # Everything `compute_leaderboards` makes: each leaderboard's document and CSV, the question
    # fixed effects and the parity dates.
    LEADERBOARDS = auto()


class OnFailure(Enum):
    """What a failed step means for the steps of its benchmark that need it."""

    BLOCK = auto()  # they skip tonight
    CONTINUE = auto()  # they run anyway


class QuestionSubset(Enum):
    """The questions a leaderboard scores."""

    ALL = auto()
    DATASET_ONLY = auto()


@dataclass(frozen=True)
class NullifiedQuestion:
    """A question that has been permanently nullified.

    A nullified question will:
    1. No longer have its resolution value fetched/updated.
    2. No longer be sampled into question sets.
    3. Be resolved to null in all resolution sets.
    """

    id: str
    nullification_start_date: date  # nullification applies from this date onward


@dataclass
class SourceQuestionBank:
    """One source's slice of the question bank.

    Loaded by `adapters.gcs_storage.load_question_bank`, consumed by the resolve step
    (`pipeline._resolution`).
    dfr is ResolutionFrame for most sources, but ACLED uses a different
    shape (validated at runtime by the source class).
    """

    dfq: DataFrame[QuestionFrame]
    dfr: pd.DataFrame  # ResolutionFrame or source-specific
    hash_mapping: dict[str, dict] | None = None


type QuestionBank = dict[str, SourceQuestionBank]


# Wikipedia's fetch() returns one DataFrame per page, keyed by id_root (columns vary per page).
# Shared between WikipediaSource.fetch()/update() and the orchestration fetch IO.
type WikipediaFetchResult = dict[str, pd.DataFrame]


@dataclass
class UpdateResult:
    """Return value of a source's update() method.

    Validates contents on construction: dfq must be a valid QuestionFrame,
    each resolution file must be a valid ResolutionFrame.
    """

    dfq: pd.DataFrame
    resolution_files: dict[str, pd.DataFrame] | None = None
    hash_mapping: dict[str, dict] | None = None

    def __post_init__(self):
        """Validate schema constraints."""
        self.dfq = QuestionFrame.validate(self.dfq)
        if self.resolution_files:
            self.resolution_files = {
                qid: ResolutionFrame.validate(df) for qid, df in self.resolution_files.items()
            }


class QuestionFrame(pa.DataFrameModel):
    """Output of every source's update()."""

    id: Series[str]
    question: Series[str]
    background: Series[str]
    url: Series[str]
    resolved: Series[bool]
    forecast_horizons: Series[object]
    freeze_datetime_value: Series[str] = pa.Field(nullable=True)
    freeze_datetime_value_explanation: Series[str]
    market_info_resolution_criteria: Series[str]
    market_info_open_datetime: Series[str]
    market_info_close_datetime: Series[str]
    market_info_resolution_datetime: Series[str]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class ResolutionFrame(pa.DataFrameModel):
    """Per-question resolution time series.

    `value` is typed as object because it can be float, str, or int
    depending on the source.
    """

    id: Series[str]
    date: Series[str]
    value: Series[object] = pa.Field(nullable=True)

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class ExplodedQuestionSetFrame(pa.DataFrameModel):
    """Output of explode_question_set(), input to resolve_all().

    One row per (question x resolution_date x direction).
    `id` is str for standard questions, tuple for combos.
    `direction` is tuple for combos, empty tuple for standard.
    """

    id: Series[object]
    source: Series[str]
    direction: Series[object]
    forecast_due_date: Series[pd.Timestamp]
    resolution_date: Series[pd.Timestamp]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class UnreadableForecastFileError(Exception):
    """A forecast file that cannot be resolved: not JSON, a required field missing, or no forecasts.

    The message says which file and why.
    """


class QuestionsWithoutEffectError(ValueError):
    """A difficulty adjustment that estimates no effect for some of the questions it is given.

    Attributes:
      question_pks (list[str]): Those questions, by `question_pk`
    """

    def __init__(self, message: str, question_pks: Collection[str] = ()) -> None:
        """Hold the message and the questions.

        `question_pks` has a default so the error crosses from a bootstrap worker process:
        unpickling calls the class with the message alone, then restores the attribute.

        Args:
          message (str): What is wrong
          question_pks (Collection[str]): The questions without an effect
        """
        super().__init__(message)
        self.question_pks = list(question_pks)


def make_columns_hashable(df: pd.DataFrame) -> pd.DataFrame:
    """Turn the lists in the `id` and `direction` columns into tuples, and a missing value into ().

    A combination question's `id` and a forecast's `direction` are lists in the files and tuples
    in the frames, so they can be compared, merged and grouped on. The frame is changed in place.

    Args:
      df (pd.DataFrame): Rows of a question set, a forecast file or a resolution

    Returns:
      df (pd.DataFrame): The same frame
    """
    for col in ["id", "direction"]:
        if col in df.columns:
            df[col] = df[col].apply(lambda x: tuple(x) if isinstance(x, list) else x)
            df[col] = df[col].apply(lambda x: tuple() if pd.isna(x) else x)
    return df


def is_retired_forecaster(organization: object, model_organization: object, model: object) -> bool:
    """Tell whether a file's organization, model organization and model name a retired forecaster.

    The fields are compared, not hashed, so a field a file holds as a JSON list or object names no
    retired forecaster and the file goes on as any other.

    Args:
      organization (object): The file's `organization`
      model_organization (object): Its `model_organization`
      model (object): Its `model`
    """
    return any(
        (organization, model_organization, model) == retired for retired in RETIRED_FORECASTERS
    )


def is_combo(row: object) -> bool:
    """Tell whether a row, or its `id`, is a combination question's: its `id` is a tuple of two ids.

    Args:
      row (object): A row with an `id`, or an `id`, a string or a tuple

    Raises:
      ValueError: The row is neither.
    """
    if isinstance(row, pd.Series) and "id" in row.index:
        return isinstance(row["id"], tuple)
    elif isinstance(row, (str, tuple)):
        return isinstance(row, tuple)
    raise ValueError(f"Problem in `_is_combo` with {row}. Type not handled: {type(row)}")


class ResolveReadyFrame(ExplodedQuestionSetFrame):
    """ExplodedQuestionSetFrame after resolve_all() adds resolution columns.

    This is the shape passed to source.resolve() and source._resolve().
    """

    resolved: Series[bool]
    resolved_to: Series[float] = pa.Field(nullable=True)
    market_value_on_due_date: Series[float] = pa.Field(nullable=True)


class MetadataFrame(pa.DataFrameModel):
    """Question metadata (`question_metadata.jsonl`), written by the tag and validate jobs.

    Each job fills its own columns and writes the file after every source, so between the two
    jobs the file holds the empty-string placeholder where a value is not known yet:
    `valid_question` is "" on rows the tag job added that validate has not seen, and
    `category` / `english` are "" on rows the validate job added that tag has not seen.
    `valid_question` and `english` are therefore bool or "", never coerced. Readers that need a
    verdict (question sampling, the nightly question-bank summary) test for True, so a question
    not classified yet counts as not sampleable until the next metadata run fills it in.
    """

    source: Series[str]
    id: Series[str]
    category: Series[str]
    valid_question: Series[object] = pa.Field(isin=[True, False, ""])
    english: Series[object] = pa.Field(isin=[True, False, ""])

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class ForecastFrame(pa.DataFrameModel):
    """What forecasters submit."""

    id: Series[object]
    source: Series[str]
    forecast: Series[float]
    resolution_date: Series[str] = pa.Field(nullable=True)
    reasoning: Series[str]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = False


class PolymarketFetchFrame(QuestionFrame):
    """Output of PolymarketSource.fetch(). QuestionFrame plus transient fields for update()."""

    fetch_datetime: Series[str]
    probability: Series[object] = pa.Field(nullable=True)
    historical_prices: Series[object]  # list[dict] with {date, value} per question


class YfinanceFetchFrame(QuestionFrame):
    """Output of YfinanceSource.fetch(). QuestionFrame plus transient fields for update()."""

    fetch_datetime: Series[str]
    latest_close_date: Series[str]  # ISO date of the session freeze_datetime_value quotes; "N/A"
    company_name: Series[str]  # Yahoo's name for the ticker, used in pair question text; "N/A"


class SerpapiFetchFrame(pa.DataFrameModel):
    """One SerpAPI measurement with its request date and collection timestamp."""

    id: Series[str]
    date: Series[str]
    value: Series[object] = pa.Field(nullable=True)
    fetch_datetime: Series[str]
    requested_date: Series[str]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class MetaculusFetchFrame(pa.DataFrameModel):
    """Output of MetaculusSource.fetch(). Just question IDs from the search endpoint."""

    id: Series[str]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class DbnomicsFetchFrame(pa.DataFrameModel):
    """Output of DbnomicsSource.fetch(). Per-observation rows from the DBnomics API."""

    id: Series[str]
    period: Series[str]
    value: Series[object]  # float observation or the string "NA" for missing values
    provider_name: Series[str]
    dataset_name: Series[str]
    series_name: Series[str]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class AcledFetchFrame(pa.DataFrameModel):
    """Output of AcledSource.fetch(). Raw per-event rows from the ACLED API."""

    event_id_cnty: Series[str]
    event_date: Series[str]
    iso: Series[int]
    region: Series[str]
    country: Series[str]
    admin1: Series[str]
    event_type: Series[str]
    fatalities: Series[int]
    timestamp: Series[str]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class KalshiFetchFrame(pa.DataFrameModel):
    """Output of KalshiSource.fetch(). Market display and parent routing metadata."""

    id: Series[str]
    event_ticker: Series[str]
    needs_yes_label: Series[bool]
    series_ticker: Series[str]
    settlement_sources: Series[object]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class FredFetchFrame(QuestionFrame):
    """Output of FredSource.fetch(). QuestionFrame plus transient fields for update()."""

    fetch_datetime: Series[str]
    probability: Series[object] = pa.Field(nullable=True)
    resolutions: Series[object]  # list[dict] per row: [{id, date, value}, ...]


class AcledResolutionFrame(pa.DataFrameModel):
    """ACLED-specific: aggregated events by country and date.

    One column per event type plus fatalities. Columns are dynamic so
    strict=False.
    """

    country: Series[str]
    event_date: Series[object]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = True


class QuestionSetFrame(pa.DataFrameModel):
    """The questions of a question set, one row per question, as the published file holds them.

    `id` is a string, or for a combination question of an older set the tuple of its two ids,
    a list in the file.
    `resolution_dates` is a list of ISO dates for a dataset question and "N/A" for a market one.
    """

    id: Series[object]
    source: Series[str]
    question: Series[str]
    resolution_criteria: Series[str]
    background: Series[str]
    market_info_open_datetime: Series[str]
    market_info_close_datetime: Series[str]
    market_info_resolution_criteria: Series[str]
    url: Series[str]
    freeze_datetime: Series[str]
    freeze_datetime_value: Series[str]
    freeze_datetime_value_explanation: Series[str]
    source_intro: Series[str]
    resolution_dates: Series[object]

    class Config:
        """Schema configuration."""

        strict = False
        coerce = False


# Rows that have no named schema: a metadata table, a leaderboard's rows, a released output.
type Table = pd.DataFrame

# The questions of each source a benchmark names, joined with the shared metadata, by source type
# and then by source; the question filters narrow them to the eligible ones the sampler draws from.
# A source whose bank holds no question is left out; a source whose questions are all ineligible
# keeps an empty frame.
type Candidates = dict[SourceType, dict[str, pd.DataFrame]]

# One forecast on one question: a probability, for a binary question or one direction of a
# combination.
type Forecast = float


def question_set_filename(forecast_due_date: date, audience: Audience) -> str:
    """Return the name of the file that holds one audience's set, `<due date>-<audience>.json`.

    Args:
      forecast_due_date (date): The forecast due date of the question set
      audience (Audience): The audience the set is for
    """
    return f"{forecast_due_date.isoformat()}-{audience.value}.json"


def question_set_due_dates(filenames: Iterable[str]) -> list[date]:
    """Return the due dates of the question sets whose two files are among the names, in order.

    A set's files are named as `question_set_filename` names them; any other name is ignored.

    Args:
      filenames (Iterable[str]): File names, such as a folder's or a bucket's
    """
    found: dict[date, set[Audience]] = {}
    for filename in filenames:
        for audience in Audience:
            try:
                due_date = date.fromisoformat(filename.removesuffix(f"-{audience.value}.json"))
            except ValueError:
                continue
            if filename == question_set_filename(due_date, audience):
                found.setdefault(due_date, set()).add(audience)
    return sorted(due_date for due_date, audiences in found.items() if audiences == set(Audience))


@dataclass(frozen=True)
class QuestionSet:
    """The questions one benchmark publishes for one forecast due date.

    Validates both frames on construction. `serialize` writes the file the question sets bucket
    stores and the datasets repository publishes, and `parse` reads a stored set back.
    """

    benchmark: str
    forecast_due_date: date
    llm: DataFrame[QuestionSetFrame]
    human: DataFrame[QuestionSetFrame]

    def __post_init__(self) -> None:
        """Validate schema constraints."""
        object.__setattr__(self, "llm", QuestionSetFrame.validate(self.llm))
        object.__setattr__(self, "human", QuestionSetFrame.validate(self.human))

    def serialize(self, audience: Audience) -> bytes:
        """Return one audience's set as the file that is stored and published.

        A header naming the due date and the file, then the questions as their frame holds them,
        in UTF-8 with a four-space indent and no final newline. A combination's tuple `id` is
        written as a list.

        Args:
          audience (Audience): The audience whose set to write

        Raises:
          ValueError: A value is NaN or infinite, which JSON cannot hold.
        """
        questions = self.llm if audience is Audience.LLM else self.human
        return json.dumps(
            {
                "forecast_due_date": self.forecast_due_date.isoformat(),
                "question_set": question_set_filename(self.forecast_due_date, audience),
                "questions": questions.to_dict(orient="records"),
            },
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")

    @classmethod
    def parse(cls, benchmark: str, forecast_due_date: date, llm: bytes, human: bytes) -> Self:
        """Return the question set its two files hold.

        Every value is kept as the file gives it, with no type inferred, except a combination's
        list `id`, which becomes a tuple. Every key of the questions is kept.

        Args:
          benchmark (str): The benchmark's name
          forecast_due_date (date): The forecast due date the files are named for
          llm (bytes): The LLM set's file
          human (bytes): The human set's file

        Raises:
          ValueError: A file is not UTF-8 JSON, holds no list of question objects, or names
            another due date or file than its own.
          pandera.errors.SchemaError: A file's questions do not fit `QuestionSetFrame`: there are
            none, or a question lacks a key or a value the schema requires, or has a value of
            another type.
        """
        frames: dict[Audience, DataFrame[QuestionSetFrame]] = {}
        for audience, content in ((Audience.LLM, llm), (Audience.HUMAN, human)):
            filename = question_set_filename(forecast_due_date, audience)
            try:
                data = json.loads(content)
            except (json.JSONDecodeError, UnicodeDecodeError) as error:
                raise ValueError(f"Question set {filename} is not UTF-8 JSON: {error}") from error
            if not isinstance(data, dict) or data.get("questions") is None:
                raise ValueError(f"Question set {filename} holds no questions.")
            questions = data["questions"]
            if not isinstance(questions, list) or not all(isinstance(q, dict) for q in questions):
                raise ValueError(f"Question set {filename} holds no list of question objects.")
            declared = (data.get("question_set"), data.get("forecast_due_date"))
            if declared != (filename, forecast_due_date.isoformat()):
                raise ValueError(
                    f"Question set {filename} names itself {declared[0]}, due {declared[1]}."
                )
            # Not `pd.read_json`, which turns date-like strings into timestamps, and no inferred
            # dtype, which would turn an integer column with a null into floats.
            frame = pd.DataFrame(questions, dtype=object)
            # Before `make_columns_hashable`, which turns a missing `id` into a combination's ().
            QuestionSetFrame.validate(frame)
            # `QuestionSet` validates both frames as `QuestionSetFrame` on construction.
            frames[audience] = cast(DataFrame[QuestionSetFrame], make_columns_hashable(frame))
        return cls(benchmark, forecast_due_date, frames[Audience.LLM], frames[Audience.HUMAN])


@dataclass(frozen=True)
class ProcessedForecastSet:
    """One forecaster's resolved forecasts on one round, as a leaderboard's filters see it.

    A leaderboard asks its filters about a forecast set each time it has read more of it, so that
    it reads nothing it will drop. What is not read yet is None, and a filter that judges it passes
    the set for now.
    """

    round_name: str  # the round's folder, as the processed forecast sets name it
    forecast_due_date: date
    night: date  # the night the leaderboard is computed for
    source_types: Mapping[str, SourceType]  # each source's type by name
    # The resolved questions in the round's reference forecast set, by source type.
    resolved_in_round: Mapping[SourceType, int] | None = None
    # The set's organization, model organization and model, as the forecaster identities give
    # them, and its `leaderboard_eligible` as stored.
    fields: Mapping[str, Any] | None = None
    # Its forecasts on single questions, one row per question and resolution date.
    forecasts: Table | None = None


@dataclass(frozen=True)
class Column:
    """How the website shows one column of a leaderboard. Copied into the leaderboard document.

    `format` names how the website draws the column's fields: `integer`, `text`, `logo` (a name
    and its logo file), `score_and_count`, `interval` (a lower and an upper bound) or
    `significance` (a one-sided p-value). The document marks the column its spec ranks by.
    """

    key: str
    label: str
    fields: list[str]  # the row fields it combines, such as an interval's bounds
    format: str | None = None
    tooltip: str | None = None
    lower_is_better: bool | None = None


# The projected dates when LLMs match the superforecasters: by source type (dataset, market, or
# overall, the two together), then by leaderboard, the lower bound, the upper bound and the
# intersection, or None without one.
type ParityDates = dict[str, dict[str, dict[str, str] | None]]


@dataclass(frozen=True)
class LeaderboardDocument:
    """One leaderboard as the website reads it: its columns, and one row per forecaster."""

    benchmark: str
    name: str  # the leaderboard, its spec's name
    ranking_column: str  # the key of the column the rows are ranked by
    columns: list[Column]
    # One row per forecaster, in the order shown; every value an int, a float, a str or None.
    rows: list[dict[str, Any]]

    def to_json(self, computed_for: date, failed_rounds: list[str]) -> str:
        """Return the document as JSON: what it is, the night it records, then its table.

        The document records its benchmark and leaderboard, the night it was computed for as
        `computed_for` (`YYYY-MM-DD`), the rounds whose resolution failed that night as
        `failed_rounds` (an empty list when none did), then its `columns` and its `rows`. Each
        float is written as the shortest text that reads back as the same number, so the rows read
        back exactly.

        Args:
          computed_for (date): The night the document was computed for
          failed_rounds (list[str]): The rounds whose resolution failed that night, as their
            folders are named

        Raises:
          ValueError: A row holds a value that is not a number, such as NaN.
        """
        return json.dumps(
            {
                "benchmark": self.benchmark,
                "leaderboard": self.name,
                "computed_for": computed_for.isoformat(),
                "failed_rounds": failed_rounds,
                "columns": [
                    {
                        "key": column.key,
                        "label": column.label,
                        "format": column.format,
                        "tooltip": column.tooltip,
                        "lower_is_better": column.lower_is_better,
                        "fields": column.fields,
                        "ranking": column.key == self.ranking_column,
                    }
                    for column in self.columns
                ],
                "rows": self.rows,
            },
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )


@dataclass(frozen=True)
class LeaderboardOutputs:
    """What one computation of a benchmark's leaderboards produces."""

    leaderboards: dict[str, LeaderboardDocument]  # by leaderboard name
    question_fixed_effects: Table | None  # when the difficulty adjustment estimates them
    parity_dates: ParityDates | None
    computed_for: date  # the night the leaderboards are computed for
    # The rounds whose resolution failed that night.
    failed_rounds: list[str] = field(default_factory=list)


class TaskStatus(Enum):
    """How one task of a step ended."""

    SUCCEEDED = auto()
    FAILED = auto()
    CANCELLED = auto()  # stopped before it ended, which counts as failed


@dataclass(frozen=True)
class TaskOutcome:
    """How one task of a step ended, and where its log is."""

    unit: str | None
    key: str | None  # the task's key, such as a round; None for a step without a split
    status: TaskStatus
    log_uri: str  # empty when the task never started


@dataclass(frozen=True)
class StepOutcome:
    """How every task of one step ended on one night, as the orchestrator recorded it."""

    night: date
    step: str  # the graph name, such as `binary.resolve_forecasts`
    tasks: list[TaskOutcome]  # in the order the tasks were launched

    @property
    def succeeded(self) -> list[TaskOutcome]:
        """The tasks that succeeded."""
        return [task for task in self.tasks if task.status is TaskStatus.SUCCEEDED]

    @property
    def failed_keys(self) -> list[str]:
        """The keys of the tasks that did not succeed, in launch order, leaving out keyless ones."""
        return [
            task.key
            for task in self.tasks
            if task.status is not TaskStatus.SUCCEEDED and task.key is not None
        ]


@dataclass(frozen=True)
class RunSettings:
    """How a run is set up, read from the environment once per task by the worker.

    Attributes:
      random_seed (int | None): `RANDOM_SEED`, for testing only: seeds the draws of a question set
        and the leaderboard's bootstrap. None, as in deployment, leaves them unseeded.
      running_locally (bool): `RUNNING_LOCALLY`: a run on a developer's machine.
      run_mode (RunMode): `TEST_OR_PROD`: a test run forecasts a few questions only.
      num_cpus (int): `NUM_CPUS`: the worker processes of the leaderboard's bootstrap.
    """

    random_seed: int | None
    running_locally: bool
    run_mode: RunMode
    num_cpus: int
