"""Integration: the resolution set `GcsStorage` releases, against a ``local_bucket``."""

from datetime import date

import pandas as pd

from adapters.gcs_storage import GcsStorage


class TestWriteResolutionSet:
    """``GcsStorage.write_resolution_set`` builds the public resolution JSON.

    Its serialisation assumes a sized ``direction`` and a datetime ``resolution_date``.
    """

    def test_serializes_direction_and_dates(self, local_bucket, tmp_path):
        df = pd.DataFrame(
            [
                {
                    "id": "q1",
                    "source": "metaculus",
                    "direction": (),
                    "resolution_date": pd.Timestamp("2025-01-31"),
                    "resolved_to": 1.0,
                    "resolved": True,
                },
                {
                    "id": "q2",
                    "source": "acled",
                    "direction": ("Battles", 1),
                    "resolution_date": pd.Timestamp("2025-02-15"),
                    "resolved_to": 0.0,
                    "resolved": True,
                },
            ]
        )
        GcsStorage(local_dir=tmp_path).write_resolution_set(
            "binary", date(2025, 9, 9), "2025-09-09-llm.json", df
        )

        # Read the published copy, not the /tmp staging file an earlier run could have left.
        written = local_bucket.read_json(
            "PUBLIC_RELEASE_BUCKET", "datasets/resolution_sets/2025-09-09_resolution_set.json"
        )
        assert written["forecast_due_date"] == "2025-09-09"
        assert written["question_set"] == "2025-09-09-llm.json"
        by_id = {r["id"]: r for r in written["resolutions"]}
        assert by_id["q1"]["direction"] is None
        assert by_id["q2"]["direction"] == ["Battles", 1]
        assert by_id["q1"]["resolution_date"] == "2025-01-31"
        assert by_id["q2"]["resolution_date"] == "2025-02-15"
