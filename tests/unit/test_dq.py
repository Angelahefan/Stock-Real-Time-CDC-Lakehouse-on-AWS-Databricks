"""DQ test scaffold — explicitly skipped, not a fake passing implementation.

Reason: the DQ rule engine (src/asx_index/dq.py) is implemented in Phase 4
(Data Quality). These tests will cover Rule(name, condition, action),
quarantine / warn / fail behaviour, null-volume policy and abnormal prices.
"""

import pytest

pytestmark = pytest.mark.skip(
    reason="DQ engine is implemented in Phase 4; no fake passing tests in Phase 1"
)


def test_dq_rules_placeholder() -> None:
    raise AssertionError("unreachable — skipped scaffold")
