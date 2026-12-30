"""What a comma inside a printed number, and a power of ten after it, mean,
decided in one place.

`250,000 /uL` is a platelet count and `1,25 mmol/L` a Russian or Estonian
calcium: the same character is a thousands separator in one report and a
decimal mark in the other. The value parser read every comma as a decimal
mark and stored the platelet count as 250, while the check of a value against
the document's text read `250,000` as thousands and found it printed, so the
wrong number was also marked as matching the report. The value parser
(`normalize`, `standardize.parse`) and that check read commas through this
module now. `kernel.citations` keeps a stdlib-only copy of the rule by
design; `mirobody/tests/test_printed_commas.py` holds it to this rule.

The rule, by the shape of the digits:

* Two or more commas, in groups of three (`1,250,000`) or in the lakh
  grouping Indian reports print (`2,50,000`): a grouping. A decimal mark
  appears once.
* One comma before a decimal point (`1,250.5`): a grouping.
* One comma with one to three digits before it, not starting with 0, and
  exactly three after it (`1,250`, `12,500`, `250,000`): a grouping. Both
  conventions can print this shape. Of the 583 numbers printed this way in
  `benchmarks/`, `demo/`, `docs/` and the tests on 2026-11-12, none is a
  decimal comma: they are counts (steps, tokens, bytes, a 1,650 kg weight)
  and a few lists of two readings; the decimal commas the repository does
  print have one or two digits after the mark (`5,6 mmol/L`, `6,1`). The
  price is a European value with exactly three decimals and a whole part,
  such as a urine specific gravity printed `1,015`.
* Any other single comma (`1,25`, `0,125`, `1234,5`): a decimal mark. A
  grouping never starts with 0 and has at most three digits before its
  first comma.

Anything else (`72,66,65`, `1,25.5`) has no reading as one number.

A power of ten is part of the number when its exponent is marked as one:
`1.811E4`, `1.811 E+04`, `2.61×10^4`, `2.61*10**4`, `2.61×10⁴`. Without the
mark it is not matched: `2.61×104` is a superscript the OCR lost or a
product, and `1.811 E4` may be units (E, *Einheiten*) and a footnote. Whether
a power belongs to the number or to a count unit after it (`5.2×10^9/L`) is a
question about units, answered by `normalize.written_out`.
"""

from __future__ import annotations

import re
from decimal import Decimal

__all__ = ["DIGITS", "POWER", "exponent", "fold", "is_factor", "plain", "scaled"]

#: One printed number without its sign: digit runs joined by commas, then an
#: optional decimal point and fraction; or the point and fraction alone, as a
#: report prints `.5 mg/dL` and `<.01 ng/mL`: without it the value did not
#: match, and the `5` after the point was read as the number. A regex fragment
#: for callers that put their own sign, comparator or exponent around it;
#: `plain` reads a match.
DIGITS = r"(?:[0-9]+(?:,[0-9]+)*(?:\.[0-9]+)?|\.[0-9]+)"

_POWER_END = r"(?![0-9]|[.,][0-9])"
# `×10^4`, `*10**4`, `x 10⁴`: a power printed as a factor.
_FACTOR = (r"[ \t]*[xX×*·⋅][ \t]*10[ \t]*(?:(?:\^|\*\*)[ \t]*[-+−]?[0-9]{1,2}|[⁺⁻]?[⁰¹²³⁴⁵⁶⁷⁸⁹]{1,2})"
           + _POWER_END)
#: Any power of ten printed after a number: a factor, or `E4`, `e+04`, ` E+04`,
#: and the `E+004` older Windows software writes.
POWER = rf"(?:{_FACTOR}|(?:[eE][-+−]?|[ \t]+[eE][-+−])0?[0-9]{{1,2}}{_POWER_END})"
_SUPERSCRIPT = str.maketrans("⁰¹²³⁴⁵⁶⁷⁸⁹⁺⁻−", "0123456789+--")

# Not after a digit or a point, so a fraction (`1.250,5`) is never read as the
# start of a number of its own. After a comma is allowed: `Glucose,95,99`.
_COMMA_NUMBER = re.compile(rf"(?<![0-9.]){DIGITS}")


def _grouped(head: str, groups: list[str]) -> bool:
    if head[0] == "0":
        return False
    if len(head) <= 3 and all(len(g) == 3 for g in groups):
        return True
    # Lakh grouping: the last three digits, then pairs.
    return (len(groups) > 1 and len(head) <= 2 and len(groups[-1]) == 3
            and all(len(g) == 2 for g in groups[:-1]))


def plain(printed: str) -> str | None:
    """`printed`, a match of `DIGITS`, as a plain decimal: `"250,000"` is
    `"250000"`, `"1,25"` is `"1.25"`, `"1,250.5"` is `"1250.5"`. `None` when
    the commas fit no reading as one number (`"72,66,65"`)."""
    if "," not in printed:
        return printed
    whole, dot, fraction = printed.partition(".")
    head, *groups = whole.split(",")
    if _grouped(head, groups):
        return head + "".join(groups) + dot + fraction
    if len(groups) == 1 and not dot:
        return f"{head}.{groups[0]}"
    return None


def is_factor(power: str) -> bool:
    """Whether a match of `POWER` is a factor (`×10^4`), which a range or a
    unit may share, and not a number's own format (`E4`)."""
    return power.strip()[0] not in "eE"


def exponent(power: str) -> int:
    """The exponent of a match of `POWER`: 4 for `E+04`, `×10^4` and `×10⁴`."""
    printed = power.translate(_SUPERSCRIPT).strip()
    marked = printed.partition("10")[2] if is_factor(power) else printed[1:]
    return int(marked.lstrip("^* \t"))


def scaled(printed: str, power: str) -> str | None:
    """`printed` (a match of `DIGITS`) times `power` (a match of `POWER`), as a
    plain decimal: `"1.811"` and `"E4"` are `"18110"`. `None` where the pair
    has no single reading: `10E4` is 10^5, or 10^4 as `10E9/L` writes 10^9;
    `12,500E4` groups a mantissa, which no notation does."""
    reading = plain(printed)
    if reading is None or ("," in printed and reading != printed.replace(",", ".")):
        return None
    if printed == "10" and not is_factor(power):
        return None
    return format(Decimal(reading).scaleb(exponent(power)), "f")


def fold(text: str, *, separators: bool = False) -> str:
    """`text` with every comma-bearing number written as `plain` reads it;
    one with no reading is left as printed. With `separators`, a comma read
    as a decimal mark is left as printed too: in running text and CSV a comma
    between digits may also separate two numbers (`2026-08-01,72`), so a
    caller asking whether a number is printed anywhere reads the text both
    ways. A grouping is never left: `250,000` does not print 250."""

    def one(m: re.Match[str]) -> str:
        printed = m.group()
        reading = plain(printed)
        if reading is None or (separators and reading != printed.replace(",", "")):
            return printed
        return reading

    return _COMMA_NUMBER.sub(one, text) if "," in text else text
