"""Lightweight source metadata — no heavy deps.

Single source of truth for source identity strings and name lists.
Importable by any Cloud Run Job without triggering source-specific dependencies.
"""

from datetime import date

from _fb_types import NullifiedQuestion, SourceType
from helpers.constants import BENCHMARK_START_DATE_DATETIME_DATE

SOURCE_METADATA = {
    "acled": {
        "source_type": SourceType.DATASET,
        "source_intro": (
            "The Armed Conflict Location & Event Data Project (ACLED) collects real-time data on "
            "the locations, dates, actors, fatalities, and types of all reported political violence "
            "and protest events around the world. You're going to predict how questions based on "
            "this data will resolve."
        ),
        "resolution_criteria": (
            "Resolves to the value calculated from the ACLED dataset once the data is published."
        ),
        "nullified_questions": [],
        "retired_question_types": frozenset({"last30DaysTimes10.gt.30DayAvgOverPast360DaysPlus1"}),
        "retired_country_spellings": frozenset({"Akrotiri and Dekhelia"}),
    },
    "dbnomics": {
        "source_type": SourceType.DATASET,
        "source_intro": (
            "DBnomics collects data on topics such as population and living conditions, "
            "environment and energy, agriculture, finance, trade and others from publicly "
            "available resources, for example national and international statistical institutions, "
            "researchers and private companies. You're going to predict how questions based on "
            "this data will resolve."
        ),
        "resolution_criteria": "Resolves to the value found at {url} once the data is published.",
        "nullified_questions": [],
        "retired_question_types": frozenset({"meteofrance"}),
        # Fixed exchange rates within the euro area keep these nominal indicators flat.
        "retired_question_ids": frozenset(
            {
                "ECB_EXR_D.H00.ATS.NN00.A",
                "ECB_EXR_D.H00.BEF.NN00.A",
                "ECB_EXR_D.H00.BGN.NN00.A",
                "ECB_EXR_D.H00.CYP.NN00.A",
                "ECB_EXR_D.H00.DEM.NN00.A",
                "ECB_EXR_D.H00.EEK.NN00.A",
                "ECB_EXR_D.H00.ESP.NN00.A",
                "ECB_EXR_D.H00.FRF.NN00.A",
                "ECB_EXR_D.H00.HRK.NN00.A",
                "ECB_EXR_D.H00.IEP.NN00.A",
                "ECB_EXR_D.H00.ITL.NN00.A",
                "ECB_EXR_D.H00.LTL.NN00.A",
                "ECB_EXR_D.H00.LUF.NN00.A",
                "ECB_EXR_D.H00.MTL.NN00.A",
                "ECB_EXR_D.H00.NLG.NN00.A",
                "ECB_EXR_D.H00.SIT.NN00.A",
                "ECB_EXR_D.H00.SKK.NN00.A",
            }
        ),
    },
    "fred": {
        "source_type": SourceType.DATASET,
        "source_intro": (
            "The Federal Reserve Economic Data database (FRED) provides economic data from "
            "national, international, public, and private sources.You're going to predict how "
            "questions based on this data will resolve."
        ),
        "resolution_criteria": "Resolves to the value found at {url} once the data is published.",
        "nullified_questions": [
            NullifiedQuestion(
                id="AMERIBOR",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="CURRCIR",
                nullification_start_date=date(2025, 11, 1),
            ),
            # Bank Term Funding Program loans; FRED marked both series discontinued on May 21, 2026.
            NullifiedQuestion(
                id="H41RESPPALDKNWW",
                nullification_start_date=date(2026, 5, 21),
            ),
            NullifiedQuestion(
                id="H41RESPPALDKXAWNWW",
                nullification_start_date=date(2026, 5, 21),
            ),
        ],
        "retired_question_ids": frozenset({"SOFRINDEX"}),
    },
    "infer": {
        "source_type": SourceType.MARKET,
        "source_intro": (
            "We would like you to predict the outcome of a prediction market. A prediction "
            "market, in this context, is the aggregate of predictions submitted by users on the "
            "website INFER Public. You're going to predict the probability that the market will "
            "resolve as 'Yes'."
        ),
        "resolution_criteria": "Resolves to the outcome of the question found at {url}.",
        # INFER became unavailable on Aug 1, 2026. It shut down before these questions resolved, so
        # their resolution files are frozen at the last values we fetched. Nullifying them makes
        # explicit that these questions are not currently resolvable and that their market values
        # are no longer updated. Delete a line once its question has been resolved, by hand or by
        # LLM.
        "nullified_questions": [
            NullifiedQuestion(id=nid, nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE)
            for nid in sorted(
                {
                    "1385",
                    "1401",
                    "1432",
                    "1451",
                    "1461",
                    "1473",
                    "1474",
                    "1509",
                    "1510",
                    "1511",
                    "1513",
                    "1515",
                    "1519",
                    "1525",
                    "1557",
                    "1611",
                    "1612",
                    "1613",
                    "1614",
                    "1615",
                    "1617",
                    "1644",
                    "1645",
                    "1659",
                    "1661",
                    "1677",
                    "1678",
                    "1679",
                    "1700",
                    "1701",
                    "1702",
                    "1705",
                    "1706",
                    "1728",
                    "1761",
                    "1765",
                    "1766",
                    "1773",
                    "1774",
                    "1775",
                }
            )
        ],
        # INFER / The RAND Forecasting Initiative shut down, so there is nothing left to fetch.
        # `run_update` is still True, allowing for LLM resolution of unresolved questions to be
        # implemented in a second pass. Until then that update is a no-op, so nothing writes the
        # question file and `dfq_is_frozen` keeps the resolve step from reading its age as an
        # error.
        "run_fetch": False,
        "dfq_is_frozen": True,
    },
    "kalshi": {
        "source_type": SourceType.MARKET,
        "source_intro": (
            "We would like you to predict the outcome of a prediction market. A prediction "
            "market, in this context, is the aggregate of predictions submitted by users on the "
            "website Kalshi. You're going to predict the probability that the market will "
            "resolve as 'Yes'."
        ),
        "resolution_criteria": "Resolves to the outcome of the question found at {url}.",
        # For missing markets, confirm absence from both live and historical APIs before adding
        # a ticker. A live 404 alone usually means the market has been archived.
        # These questions had conflicting deadlines in their titles and appended Yes labels.
        # Exclude all three conservatively, including the Powell titles later corrected upstream.
        "nullified_questions": [
            NullifiedQuestion(
                id="KXLEAVEPOWELLGOV-27JUN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXLEAVEPOWELLGOV-28JAN31",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXSOTHLEAVE-26-NOV",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            # Added 2026-10-09. Kalshi copied the 2026 title and criteria onto the 2027 market, so
            # its text is identical to KXGTEMP-26-P0.
            NullifiedQuestion(
                id="KXGTEMP-27-P0",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            # Added 2026-10-09. Kalshi reports an occurrence time or close time that has already
            # passed while the market is still open, so the close datetime cannot be trusted.
            # None of these were published in a question set. See
            # docs/kalshi-past-close-markets-2026-10-09.md for the list with close dates and URLs.
            NullifiedQuestion(
                id="KX1ALBUM-26DEC-BIL",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KX1ALBUM-26DEC-CHR",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KX1ALBUM-26DEC-JOJ",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KX1ALBUM-26DEC-KAN",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KX1ALBUM-26DEC-LUK",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KX1ALBUM-26DEC-XCX",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBURNHAMOUT-26JUL-27JAN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXCLAUDE-OPUS6-26NOV01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDATASET13-27JAN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXELECTVENEZUELA-27JAN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXELECTVENEZUELA-27JUN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXFARAGEOUTREFORM-26JUL-JAN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXLEAVEMILLS-26NOV03",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXLEAVEWALZ-27JAN01-TWAL-27JAN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXMARTINDNCOUT-26MAY-JAN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXSTRIPEIPO-27JUN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXIPOSTARLINK-27JUN30",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXGTA6-28JAN01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXGTATRAILER-26DEC",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXSONGRELEASEDATEPC-26-NOV01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBTCMAX100-26-DEC",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXLEAVEGROUPKATSEYE-27",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXALIENS-27",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXALIENS-27-28",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-ANDU",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-ANTH",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-BA",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-IONQ",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-LLY",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-LMT",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-MU",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-NVDA",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-OAI",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-PFE",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-PLTR",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-SPI",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXUSACOMPANYSTAKE-27JAN01-TSM",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXHURRICANENAMES-26DEC01EPAC-LOW",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-BFER",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-DRIC",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-EHAA",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-HKAN",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-JBEL",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-KKVA",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-KMBA",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-LDIA",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-LMAR",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-LMES",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-LYAM",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-MOLI",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-NMEN",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-ODEM",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-RODR",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-VITI",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBALLONDOR-26-VJUN",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXACQANNOUNCEANNUAL-27JAN01-ANYPAYP",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXMTGSWITCH-27JAN-JFET",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXMTGSWITCH-27JAN-LMURK",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXMTGSWITCH-27JAN-TMAS",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXWEEKSNUM1-26OCT31-CHO-5",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSRANK-226DEC31-AGLE",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSRANK-226DEC31-EFRE",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSRANK-226DEC31-GROD",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSRANK-226DEC31-JOLS",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSRANK-226DEC31-JSTIL",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSRANK-226DEC31-MHIG",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSFINALS-31DEC26-GROD",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSFINALS-31DEC26-HSHU",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSFINALS-31DEC26-JOLS",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSFINALS-31DEC26-TCAM",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBERLINGOVMAYOR-26OCT01-EERA",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXHEGSETHOUT-26AUG-26DEC01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXHEGSETHOUT-26AUG-26NOV01",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXHURCAT-26NOLO-T5",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSRANK-326DEC31-GROD",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXDWTSRANK-326DEC31-MHIG",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXLIMAMAYOR-26OCT04-RALI",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBOSNIANGEN2ND-26OCT04-2-HDZ",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBOSNIANGEN3RD-26OCT04-3-SDS",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXQCPQSEATS-26OCT05-AL64",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXQUEBEC2ND-26OCT05-2-PCQ",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXQUEBEC2ND-26OCT05-2-PQ",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXQUEBEC3RD-26OCT05-3-CAQ",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXQUEBEC3RD-26OCT05-3-PCQ",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXQUEBEC3RD-26OCT05-3-QS",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="KXBURNHAMMENTION-26SEP16-REFO",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
        ],
        "retired_question_ids": frozenset(
            {
                "KXAXP-26OCTCARDS-155500000.0",
                "KXEARNINGSMENTIONSTZ-26OCT05-MI",
                "KXEARNINGSMENTIONDPZ-26OCT15-DOOR",
                "KXFIRSTHURRICANE-26DEC01ATL-ISA",
                "KXFIRSTHURRICANE-26DEC01ATL-ART",
                "KXFIRSTHURRICANE-26DEC01ATL-BER",
                "KXFIRSTHURRICANE-26DEC01ATL-CRI",
                "KXFIRSTHURRICANE-26DEC01ATL-DOL",
                "KXFIRSTHURRICANE-26DEC01ATL-EDO",
                "KXFIRSTHURRICANE-26DEC01ATL-FAY",
                "KXFIRSTHURRICANE-26DEC01ATL-GON",
                "KXFIRSTHURRICANE-26DEC01ATL-HAN",
                "KXFIRSTHURRICANE-26DEC01ATL-JOS",
                "KXFIRSTHURRICANE-26DEC01ATL-NAN",
                "KXPGAR2LEAD-BAC26-BKOH",
                "KXHURCITYTPA-01JAN27-C3-YES",
                "KXHURCAT-26ISAIAS-T3",
                "KXHURCTOTMAJ-26DEC01-T0",
            }
        ),
    },
    "manifold": {
        "source_type": SourceType.MARKET,
        "source_intro": (
            "We would like you to predict the outcome of a prediction market. A prediction "
            "market, in this context, is the aggregate of predictions submitted by users on the "
            "website Manifold. You're going to predict the probability that the market will "
            "resolve as 'Yes'."
        ),
        "resolution_criteria": "Resolves to the outcome of the question found at {url}.",
        # See issue #299 for nS5zCqShsC nullification reason. In short: it resolved to 0.49,
        # which is invalid and the resolution was ambigious.
        "nullified_questions": [
            NullifiedQuestion(
                id="nS5zCqShsC",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
        ],
        # We no longer sample Manifold, so there are no new markets to pull in. `run_update` is
        # still True so the questions we have already published keep getting market values and
        # resolution status, and hence can still be resolved.
        "run_fetch": False,
    },
    "metaculus": {
        "source_type": SourceType.MARKET,
        "source_intro": (
            "We would like you to predict the outcome of a prediction market. A prediction "
            "market, in this context, is the aggregate of predictions submitted by users on the "
            "website Metaculus. You're going to predict the probability that the market will "
            "resolve as 'Yes'."
        ),
        "resolution_criteria": "Resolves to the outcome of the question found at {url}.",
        "nullified_questions": [
            # Resolves to the median probability of a panel of evaluators, not to Yes or No.
            NullifiedQuestion(
                id="40925", nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE
            ),
            # Deleted from Metaculus: the API gives 404 for the post.
            NullifiedQuestion(
                id="43327", nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE
            ),
        ],
        "retired_question_ids": frozenset(
            {
                "384",
                "585",
                "736",
                "915",
                "1480",
                "1500",
                "1501",
                "1502",
                "1585",
                "1604",
                "1626",
                "2514",
                "2632",
                "2711",
                "2802",
                "2823",
                "3351",
                "3359",
                "3385",
                "3477",
                "3507",
                "3733",
                "3795",
                "3842",
                "4290",
                "4409",
                "4788",
                "5039",
                "5313",
                "5459",
                "5832",
                "5886",
                "6509",
                "6885",
                "6903",
                "6946",
                "6973",
                "7010",
                "7037",
                "7316",
                "7329",
                "7333",
                "7340",
                "7523",
                "7544",
                "7565",
                "7631",
                "7740",
                "7861",
                "7872",
                "7962",
                "8093",
                "8110",
                "8183",
                "8324",
                "8391",
                "8408",
                "8505",
                "8515",
                "8526",
                "8583",
                "8609",
                "8614",
                "8619",
                "8649",
                "8677",
                "8745",
                "8805",
                "9042",
                "9060",
                "9488",
                "9491",
                "9492",
                "9524",
                "9532",
                "9534",
                "9535",
                "9734",
                "9795",
                "9796",
                "10393",
                "10424",
                "10574",
                "10709",
                "10806",
                "11045",
                "11411",
                "12298",
                "12794",
                "12813",
                "14145",
                "14415",
                "14962",
                "15069",
                "15146",
                "15206",
                "15211",
                "15610",
                "17112",
                "18042",
                "18174",
                "18266",
                "20157",
                "20374",
                "20709",
                "21374",
                "22037",
                "22377",
                "23873",
                "24803",
                "25578",
                "25585",
                "25598",
                "25720",
                "25736",
                "26162",
                "28267",
                "28284",
                "28683",
                "34504",
                "35366",
                "36271",
                "36427",
                "36494",
                "38405",
                "40281",
                "41685",
                "41686",
                "41883",
                "43339",
                "43511",
                "43527",
                "43616",
                "43857",
                "43885",
                "43912",
                "44188",
                "44190",
                "44236",
                "44529",
                "44882",
                "45230",
                "45415",
                "45464",
                "43861",
                "43882",
                "43883",
                "43884",
                "8600",
                "20466",
            }
        ),
    },
    "polymarket": {
        "source_type": SourceType.MARKET,
        "source_intro": (
            "We would like you to predict the outcome of a prediction market. A prediction "
            "market, in this context, is the aggregate of predictions submitted by users on the "
            "website Polymarket. You're going to predict the probability that the market will "
            "resolve as 'Yes'."
        ),
        "resolution_criteria": "Resolves to the outcome of the question found at {url}.",
        "nullified_questions": [
            NullifiedQuestion(id=nid, nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE)
            for nid in sorted(
                {
                    # IDs for which it is no longer possible to fetch data on Polymarket
                    # (though it was once possible)
                    "0x525820c5314f4143091d05079a8d810ecc07c8d5c8954ec2e6b6e163e40de9cb",
                    "0x9b46e4d85db0b2cd29acc36b836e1dad6cd2ac4fe495643cca64f7b962b6ab24",
                    "0x1e4d38c9b9e4aa154e350099216f4d86d94f1277eaa0d22fd33f48c0402155d5",
                    "0x738a551b7e2680669ea268911b2dc2079d156c350e40dc847d2a00eb0c57cfc2",
                    "0x0edd688013e4d08dd5367b9171bf85c6df73f2a4f561ed3c8ce004271c8278b7",
                    "0x42b4e02c1e95ca7b5e8610c3c1fad1dff6c0a46d01de6ae12565df026e3fc5a6",
                    "0x4afb076c5d9dfe1c33bf300cfd9fb93a5a8d9bfce8fe2beaeccbde5f8c269fc1",
                    "0x5642824719fa2e4d164de9a9ddaa1b5ca4f6fc57483eb222bec54082ad0bb57c",
                    "0xd8bf9a22e052cc97b14047a48552f3bd0e2605654e4fe580f48fa65e98d8487f",
                    "0xa0917fc36c80b2aef40b3be6e7c8f5abb16c512174b75073923cb52b53d7bbe0",
                    "0x2395fcf739d050877cb6fe38878aaac89bc5bf0a13d03e1c358becdbc38a65c3",
                    "0xb58fda1ae8a4ec9dfc6a0dfeef1c60f9a4058a26c47af3335995e47667717c56",
                    "0xb5d64fc95b4daa39e6d3cd34e554f426f96cca8ef0e33a489ff74e57eb7dde28",
                    "0x1465971378d04728d87dbbb5fe5f1e8a1f3a94c69128abdf983fb19b6f2ff589",
                    "0x01a38251945bffd583d9e1444c40b6ac6d000000000000000000000000000000",
                    "0x01b139af6a40c3699be53c3d8b82a688c4000000000000000000000000000000",
                    "0x01689286222261b04e72237bb93607af08000000000000000000000000000000",
                    "0x010e2ca5596354e6f815158fbb95163995000000000000000000000000000000",
                    # Markets that Polymarket resolved 50/50 because they became unresolvable.
                    # There's no outcome to score, so nullify them from the benchmark start
                    # instead of warning nightly that they resolved to 0.5.
                    "0x0ea8005efbc460378340a2f28a6d97b0d1d9d9d7fba4d16f529b8a415dca77a2",
                    "0x7b49b9bacb5f435bc10f3b100ff59e2fdd346f7f92a9001881bc9825a0af0f11",
                    "0xbb57ccf5853a85487bc3d83d04d669310d28c6c810758953b9d9b91d1aee89d2",
                    "0x84f8b70331323c2fba97d7ceaa9a35fb645a0770d0dbff169d07f24f376766e9",
                    "0x1fad72fae204143ff1c3035e99e7c0f65ea8d5cd9bd1070987bd1a3316f772be",
                    "0x50ddb9cd80d5c271664a2ebb7fcaed1d0a148d82c8e8d314d830f75a944c3dcc",
                }
            )
        ],
        "retired_question_ids": frozenset(
            {
                "0xb40b0cd531184a1e436d23ca898e1590418187b116f387158753d1adb9853e47",
                "0xc68fea7daba83292fdd7bb704f26d38c4f678cbc2ff69c4175d47c55e74b4321",
                "0xf32da8a1740a0d58ffdf87343afefb0bcca4b355cc88e2dba8fd78a88a5308d2",
                "0xdc7c8ada1b8d28300cdc783578e8754d2570a3da067965be15bba638cb94f83a",
                "0xd594753a5d2b4d3b9e65cdd06c3cbb0645d70be7626fad94774f45560b150d23",
                "0xbb379a14cd03f68c35c279ddbd928a6326f4fd2e21827f8cdaaf59715d6df50e",
                "0x99a1879635bc8873891cc472d5e39ca0efaf2017c562ae244810747a7f8edbd5",
                "0x07c7dc52d4acfee3570262251b638234684781e6438da839920e9d2a4af5f8c4",
                "0x8e1e5c26dec73aee98230dc0ef93a294142587ca24190c4728d4b7ff831a22e0",
                "0x73fee6c2068e758b1362f558502c0dbc86d85a0252f2b136bff85e698f27bbf0",
                "0x8db33416a2d1ebde7438c80129e898f89a5deb3852ca64b37c4bf46513204409",
                "0xb2263503942f0d018cc2ba2dacf5b9dd2a2cd875a164d1c4c81d75dc7720cf84",
                "0x7906968a07f6e8d52400965cda542cbf7eecad2a01491a70163ee5d8def0a2e0",
                "0x9144a020549bc624bd925f7c6e4e0255b30f47f7f5727433287191fc4087b307",
                "0xd840a4faf46b63d0be3f7918e8014fd848e396fdd76f2554f1497fb3553f8010",
            }
        ),
    },
    "serpapi": {
        "source_type": SourceType.DATASET,
        "source_intro": (
            "SerpApi retrieves live results from search engines, online stores, and other public "
            "websites. You're going to predict how questions based on this data will resolve."
        ),
        # SerpApi question types use different APIs and resolution rules, so each
        # entry in serpapi_questions.QUESTION_SPECS supplies custom resolution_criteria.
        "resolution_criteria": "",
        "nullified_questions": [],
    },
    "wikipedia": {
        "source_type": SourceType.DATASET,
        "source_intro": (
            "Wikipedia is an online encyclopedia created and edited by volunteers. You're going "
            "to predict how questions based on data sourced from Wikipedia will resolve."
        ),
        "resolution_criteria": "Resolves to the value calculated from {url} on the resolution date.",
        "nullified_questions": [
            # Name changed: "R. Vaishali" --> "Vaishali Rameshbabu"
            NullifiedQuestion(
                id="149b5a465d9640ee10afcd1c6dde90627a4b58918111c14455d369f304aae454",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="98e72a2d4c6daa0b0d8aee1d02a8628bbacf713f0e44b02f80a12b1dae1c618f",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            # Name changed: "Erigaisi Arjun" --> "Arjun Erigaisi"
            NullifiedQuestion(
                id="b70970a0440d1b7dedde9220fb60ffe3f2ed8b00ef12b45341772046caa12092",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            # Rameshbabu Praggnanandhaa — too many repeated name changes
            # NB: _not_ nullifying ff153a13... (first asked 2025-05-25) or a987eef3... (2025-03-30)
            NullifiedQuestion(
                id="7687186d5e0807f8925a694beafb3d6e057978a9a01f0d1a3e0eaf1a49959e78",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="479a40c45087510f72ee43a77aaccf78d563361728151ed3aab9b2b186db0b72",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="4b9175c88f855ee0d0fc54640158fc7da10b7b2dcc4fe1053bd180ac1a72bf39",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            # Virus common name changed from "Monkeypox" to "Mpox"
            NullifiedQuestion(
                id="f9323386a651ce67fc0da31285bee22a4ec53b8a2ea5220431ecb4560fb44c77",
                nullification_start_date=date(2022, 8, 21),
            ),
            NullifiedQuestion(
                id="3f04d0cfccd38b26e86c0939516c483eb31edf6aaa3a1eaaabe38a48f7a0996a",
                nullification_start_date=date(2022, 8, 21),
            ),
            # Leinier Domínguez Pérez — too many repeated name changes
            NullifiedQuestion(
                id="c8cc0816ce50a7fc018eccb7e6ed19628dc1f56e1cda26aca4b8f09c4edc7beb",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="21f7534aaa7292ba1e71ed0d1ce0fc350febe64414083b4b60d35765781eab35",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="9ab6734c6bf88f28a8c71b9d73995541b351f2663a7d8331a2c56dd5116d78a3",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="a9783d8184c3f43668cc21417788be00fd4ff70eec91064c5539ed5ebb0019e8",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="fa118e263e1218af8bb24cf7f6dd1c68e179d430584adf5b9b37d1b8488932d8",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="60d86f26a5b1e6576d218076ae7a66bf0fadc0bfe042ff1adf875918cc8d2781",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="6f8a3d10d39d69ecbdb10db2fabb66d852af39b95ce1af9f48ce5d9fd0175d87",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            NullifiedQuestion(
                id="dfa2dc6d7511437365132459a03e4d7bc10632ffd78c145fb98496699647f968",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            # Resolved keys from _TRANSFORM_ID_MAPPING — old erroneous IDs superseded
            # Tatjana Schoenmaker, lost swimming WR
            NullifiedQuestion(
                id="25891a351e97154028edc8075558470a6ec21d6d37dbd75f74268ee1b48253bf",
                nullification_start_date=date(2023, 7, 5),
            ),
            NullifiedQuestion(
                id="94297b75a6d18445c35a179a860b810bf0be7b6f296c502cec7caab24c8c1775",
                nullification_start_date=date(2023, 7, 5),
            ),
            # Anthony Ervin, lost swimming WR
            NullifiedQuestion(
                id="cf02d516cc8b14b7b2880baae0ca4d520b167fe271123e6adfeedaefb83a3ec5",
                nullification_start_date=date(2023, 8, 8),
            ),
            NullifiedQuestion(
                id="6358ab9dab0aa4b6fc2abe8aacf1b31c8cbed08d54557eb4982c230fe19fe774",
                nullification_start_date=date(2023, 8, 8),
            ),
            # Michael Phelps, lost swimming WR
            NullifiedQuestion(
                id="eea4cb0741c001c18ec28a58f64fb02bfba72e776f2d9ef2257309269b119526",
                nullification_start_date=date(2023, 8, 29),
            ),
            NullifiedQuestion(
                id="234175128275d109b5ffe5f8a30f863f150051e892e56566f88936b961be1f2f",
                nullification_start_date=date(2023, 8, 29),
            ),
            # Benedetta Pilato, lost swimming WR
            NullifiedQuestion(
                id="e4afa18eb3d8d08fbc37c114f876a93ddceac453da415512ef5d73c7d26f391d",
                nullification_start_date=date(2023, 8, 29),
            ),
            NullifiedQuestion(
                id="747aa3406023deab8175b051bac64b55c061d38c2aebc73c1ded759de7b0477a",
                nullification_start_date=date(2023, 8, 29),
            ),
            # Zac Stubblety-Cook, lost swimming WR
            NullifiedQuestion(
                id="5b078ec5a0d0a51c3668c62fe93441bd177ad4c58a1ff1d50b62a8bf6bc609fe",
                nullification_start_date=date(2023, 8, 29),
            ),
            NullifiedQuestion(
                id="afd040f28eb27f973ba1dc2cfeb3f613a7c29a543b14cbab4ba8d44ca8eb0d36",
                nullification_start_date=date(2023, 8, 29),
            ),
            # Federica Pellegrini, lost swimming WR
            NullifiedQuestion(
                id="6e295dc29db5dce0672097160d432e7a3af469317298cb3153d745b2270041f1",
                nullification_start_date=date(2023, 8, 29),
            ),
            NullifiedQuestion(
                id="f0054684e6c6c24c5595e5cdf8498ffc5479e82d26a8b0318af35a26cd9b9ce7",
                nullification_start_date=date(2023, 8, 29),
            ),
            # Liu Xiang, lost swimming WR
            NullifiedQuestion(
                id="245eb0146484bad467bbdb3d0c871f30390fb1a902105f86c85ec4637c52a9f4",
                nullification_start_date=date(2023, 10, 20),
            ),
            NullifiedQuestion(
                id="e222aa0998ad2e53a4cbfbdb11f3d80dfd13a263b4748e4a6cd8f4b965f0506f",
                nullification_start_date=date(2023, 10, 20),
            ),
            # Hunter Armstrong, lost swimming WR
            NullifiedQuestion(
                id="851337578d0bf07dc60b233f5ef2a49d0309c1728621dd7b4ac0724414887fde",
                nullification_start_date=date(2023, 11, 13),
            ),
            NullifiedQuestion(
                id="56e00c66d9d2bfa3dd3ad0656c81701e04033438f90320ba96a63b62e61a4ea5",
                nullification_start_date=date(2023, 11, 13),
            ),
            # David Popovici, lost swimming WR
            NullifiedQuestion(
                id="646cd3619a16c273007816e559834682e19754dcaf7d0ecb6ffebe64d351f177",
                nullification_start_date=date(2024, 3, 21),
            ),
            NullifiedQuestion(
                id="0e0f5a6cf1ac926657d43b909af4d2fb27ba975dfe3a274fbe0930dcf667d499",
                nullification_start_date=date(2024, 3, 21),
            ),
            # Mollie O'Callaghan, lost swimming WR
            NullifiedQuestion(
                id="ebb4e1e85bed81266e94dda8e84eafe1479d5697f850792d84b5fab7251f483f",
                nullification_start_date=date(2024, 7, 18),
            ),
            NullifiedQuestion(
                id="b4c4989ac25edfbb8510e8ffa9aeee70c0de0d82e22a360faac590304f67c575",
                nullification_start_date=date(2024, 7, 18),
            ),
            # Sun Yang, lost swimming WR
            NullifiedQuestion(
                id="7558c5b4f539cc922552c4f18a9a5cdaccbc100d6108acf117e886bd9dc67857",
                nullification_start_date=date(2024, 8, 4),
            ),
            NullifiedQuestion(
                id="04bfcc27745a1813367fcb5aad43423db616dccff54c1cc929bd32de3f43a38a",
                nullification_start_date=date(2024, 8, 4),
            ),
            # Kate Douglass, lost swimming WR
            NullifiedQuestion(
                id="eaf10e98fdc5ddd2227b212f1e446a1937a2e0529b8f89c9a2528cb469e7cc27",
                nullification_start_date=date(2024, 11, 2),
            ),
            NullifiedQuestion(
                id="c539c3ef6d2534204b4fc67a94b14eebc7c51f141fea3c30f337cb3ede390b11",
                nullification_start_date=date(2024, 11, 2),
            ),
            # Katinka Hosszú, lost swimming WR
            NullifiedQuestion(
                id="2e88b046538e239140043da9471c2b4894615a12173c3a52ee707321acf2ed8d",
                nullification_start_date=date(2025, 6, 10),
            ),
            NullifiedQuestion(
                id="c4db6cf85ef3ef4165705b863f1491f2903df3a2534e2d4e25f57edcbdfaac4b",
                nullification_start_date=date(2025, 6, 10),
            ),
            # Vaccine was created in 2023 but Wikipedia table had not been updated
            NullifiedQuestion(
                id="242926fea271734ef8d4920e532414b38dbfdf301516fd9f0c988abd0ce777dd",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
            # Ryan Lochte, lost swimming WR
            NullifiedQuestion(
                id="12486c21df689124f8fdad70760247dffe2b7696599748bcb5c7a738735285d5",
                nullification_start_date=date(2025, 7, 30),
            ),
            NullifiedQuestion(
                id="c6ee39b4504603aa5ddbe73f378d48d94ab128406e5dd1bbb70ead0207a43840",
                nullification_start_date=date(2025, 7, 30),
            ),
            # Non-existent swimmer "Jonny Liette" — fabricated 50m backstroke WR question. The name
            # is not a real record holder (the men's 50m backstroke WR is held by Kliment
            # Kolesnikov, 23.55) and never appeared in the source article's revision history.
            # Nullify from the benchmark start so it is never sampled and resolves to null.
            NullifiedQuestion(
                id="135a1523e67a012ce700a810c8c0c152a5bc6f0f01303ffe7ae28daf9ba4aa7c",
                nullification_start_date=BENCHMARK_START_DATE_DATETIME_DATE,
            ),
        ],
    },
    "yfinance": {
        "source_type": SourceType.DATASET,
        "source_intro": (
            "Yahoo Finance provides financial data on stocks, bonds, and currencies and also "
            "offers news, commentary and tools for personal financial management. You're going "
            "to predict how questions based on this data will resolve."
        ),
        "resolution_criteria": (
            "Resolves using the market close prices at {url}. If a date in the question "
            "coincides with a day the market is closed (weekend, holiday, etc.) the previous "
            "market close price is used."
        ),
        # Stocks that were delisted (via acquisition, merger, or going private) while still in the
        # question pool. nullification_start_date is the first calendar day after the last trading
        # session so that question sets whose forecast_due_date falls on or after this date are
        # nullified, while earlier sets continue to resolve to the final close price.
        "nullified_questions": [
            NullifiedQuestion(id="MRO", nullification_start_date=date(2024, 11, 22)),
            NullifiedQuestion(id="CTLT", nullification_start_date=date(2024, 12, 18)),
            NullifiedQuestion(id="DFS", nullification_start_date=date(2025, 5, 19)),
            NullifiedQuestion(id="JNPR", nullification_start_date=date(2025, 7, 2)),
            NullifiedQuestion(id="ANSS", nullification_start_date=date(2025, 7, 17)),
            NullifiedQuestion(id="HES", nullification_start_date=date(2025, 7, 18)),
            NullifiedQuestion(id="PARA", nullification_start_date=date(2025, 8, 7)),
            NullifiedQuestion(id="WBA", nullification_start_date=date(2025, 8, 28)),
            NullifiedQuestion(id="IPG", nullification_start_date=date(2025, 11, 27)),
            NullifiedQuestion(id="K", nullification_start_date=date(2025, 12, 11)),
            NullifiedQuestion(id="DAY", nullification_start_date=date(2026, 2, 4)),
            NullifiedQuestion(id="HOLX", nullification_start_date=date(2026, 4, 7)),
            NullifiedQuestion(id="CTRA", nullification_start_date=date(2026, 5, 7)),
            NullifiedQuestion(id="EA", nullification_start_date=date(2026, 8, 5)),
            NullifiedQuestion(id="AVB", nullification_start_date=date(2026, 8, 15)),
            NullifiedQuestion(id="QRVO", nullification_start_date=date(2026, 10, 3)),
            NullifiedQuestion(id="WBD", nullification_start_date=date(2026, 10, 6)),
            NullifiedQuestion(id="KVUE", nullification_start_date=date(2026, 10, 31)),
            NullifiedQuestion(id="AES", nullification_start_date=date(2026, 12, 2)),
            NullifiedQuestion(id="TECH", nullification_start_date=date(2026, 12, 2)),
            NullifiedQuestion(id="MKTX", nullification_start_date=date(2026, 12, 18)),
        ],
        # Tickers that were renamed on yfinance while still in the question pool. yfinance serves
        # all price history under the replacement ticker; the original ticker returns no data. The
        # update_questions code fetches data under the replacement ticker and writes it to the
        # original ticker's resolution file so that existing questions resolve correctly.
        "ticker_renames": [
            {"original_ticker": "FI", "replacement_ticker": "FISV"},
            {"original_ticker": "MMC", "replacement_ticker": "MRSH"},
            {"original_ticker": "BK", "replacement_ticker": "BNY"},
            {"original_ticker": "SATS", "replacement_ticker": "ECHO"},
            {"original_ticker": "EQR", "replacement_ticker": "VMRK"},
            {"original_ticker": "PSKY", "replacement_ticker": "SKYD"},
        ],
        "retired_question_types": frozenset({"single"}),
    },
}

ALL_SOURCE_NAMES = sorted(SOURCE_METADATA.keys())
DATASET_SOURCE_NAMES = sorted(
    name for name, m in SOURCE_METADATA.items() if m["source_type"] == SourceType.DATASET
)
MARKET_SOURCE_NAMES = sorted(
    name for name, m in SOURCE_METADATA.items() if m["source_type"] == SourceType.MARKET
)

# Per-source flags that every entry is guaranteed to carry, so consumers can index them directly
# rather than guessing a fallback. An entry that says nothing about them takes the default here.
#   run_fetch / run_update: which nightly jobs the source is scheduled for.
#   dfq_is_frozen: nothing writes the source's question file any more, so the resolve step must
#     not read its age as a failed nightly run. A source we stopped fetching but still update
#     keeps a fresh dfq and is not frozen.
#   retired_question_ids / retired_question_types: questions kept out of the sampling pool, see
#     `BaseSource.is_retired()`. Unlike nullification this touches nothing else: the bank keeps
#     the rows and published questions keep resolving.
_METADATA_DEFAULTS = {
    "run_fetch": True,
    "run_update": True,
    "dfq_is_frozen": False,
    "retired_question_ids": frozenset(),
    "retired_question_types": frozenset(),
}
for _meta in SOURCE_METADATA.values():
    for _key, _default in _METADATA_DEFAULTS.items():
        _meta.setdefault(_key, _default)
