"""Signed timing changes and the advisory margin that labels them."""

import math
from decimal import Decimal
from typing import Any

from ivm_bench.domain.errors import require

LABELS = {
    "slower": "❌ slower",
    "faster": "✅ faster",
    "within_margin": "✅ within margin",
    "no_baseline": "⚪ zero baseline",
}
# A change is labelled only when it exceeds both this share of main and an absolute floor.
RELATIVE_MARGIN = Decimal("0.15")
QUERY_FLOOR_S = 1
E2E_FLOOR_S = 5


def is_number(value: object) -> bool:
    return type(value) in (float, int, Decimal) and math.isfinite(value)  # type: ignore[arg-type]


def seconds(value: Any) -> Any:
    require(is_number(value) and value >= 0, "Invalid timing: expected finite nonnegative seconds")
    return value


def difference(main: Any, pr: Any, floor: int | None = None) -> dict[str, Any]:
    """PR minus main; a percentage only for a positive baseline; a verdict when a floor is given."""
    main, pr = seconds(main), seconds(pr)
    # Decide on the decimal representations: 7.59 - 6.60 must not cross a margin through float noise.
    base = Decimal(str(main))
    delta = Decimal(str(pr)) - base
    pct = float(100 * delta / base) if base else None
    require(pct is None or math.isfinite(pct), "Percentage overflow")
    change: dict[str, Any] = {"main_s": float(main), "pr_s": float(pr), "delta_s": float(delta), "delta_pct": pct}
    if floor is not None:
        margin = max(Decimal(floor), RELATIVE_MARGIN * base)
        change["margin_s"] = float(margin)
        change["verdict"] = ("no_baseline" if not base else
                             "slower" if delta > margin else
                             "faster" if -delta > margin else "within_margin")
    return change


def seconds_text(value: float, sign: str = "") -> str:
    # Millisecond display only; report.json keeps the exact values behind every verdict.
    text = f"{value:{sign}.3f}".rstrip("0").rstrip(".")
    return "0" if float(text) == 0 else text


def percent_text(change: dict[str, Any]) -> str:
    return "— (main = 0)" if change["delta_pct"] is None else f"{change['delta_pct']:+.1f}%"
