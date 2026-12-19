"""Verify the pinned sample and that replay uses stable call IDs."""

from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from fetch_sample import OUTPUT
from profile_sample import profile


@pytest.mark.skipif(not OUTPUT.exists(), reason="Run scripts/fetch_sample.py first")
def test_known_sample_and_replay():
    rows, summary = profile(OUTPUT)
    repeated_rows, _ = profile(OUTPUT)
    assert summary["sessions"] == 500
    assert summary["turns"] == 1774
    assert summary["model_calls"] == 14697
    assert summary["distinct_event_ids"] == 14697
    assert summary["distinct_message_ids"] == 1837
    assert summary["missing_token_counts"]["total_tokens"] == 421
    assert summary["known_token_total"] == 972672197
    assert rows == repeated_rows
