"""Which local day an instant belongs to.

The module docstring records two production bugs of the same shape: a reading
filed under the wrong day because one path computed the day in the server's
zone, another in the user's, and a third by casting a naive timestamp. The fix
was one implementation, so the tests pin the three behaviours that a fourth
implementation would get wrong:

  the sleep family opens its day at 18:00, so 01:30 belongs to the PREVIOUS date
  the same instant is a different date in a different zone
  a zone it cannot place raises, it is never silently defaulted
  a repeated DST hour belongs to the day whose bounds contain it, not the clock
"""

from __future__ import annotations

from datetime import datetime, UTC
from zoneinfo import ZoneInfo

from mirobody.kernel.series import day_bounds_ms, local_date
from mirobody.standardize.local_day import local_day, resolve_tz, zone_for

NEW_YORK = "America/New_York"
SHANGHAI = "Asia/Shanghai"


def at(y, mo, d, h, mi, tz=NEW_YORK):
    """An instant written in the local wall clock, returned as UTC."""
    return datetime(y, mo, d, h, mi, tzinfo=ZoneInfo(tz)).astimezone(UTC)


def test_calendar_day_is_the_local_date():
    """With the default window a day is simply the local calendar date."""
    assert local_day(at(2024, 3, 11, 0, 30), NEW_YORK) == datetime(2024, 3, 11).date()
    assert local_day(at(2024, 3, 11, 23, 59), NEW_YORK) == datetime(2024, 3, 11).date()


def test_sleep_window_opens_at_eighteen():
    """A sleep day runs 18:00 to 18:00 and is named for the evening it began."""
    assert local_day(at(2024, 3, 11, 17, 59), NEW_YORK, window="18:00") == datetime(2024, 3, 10).date()
    assert local_day(at(2024, 3, 11, 18, 0), NEW_YORK, window="18:00") == datetime(2024, 3, 11).date()
    # 01:30 is the middle of the night that began on the 11th, not the 12th
    assert local_day(at(2024, 3, 12, 1, 30), NEW_YORK, window="18:00") == datetime(2024, 3, 11).date()


def test_the_same_instant_is_a_different_date_in_another_zone():
    """23:30 UTC is still the 10th in New York and already the 11th in Shanghai."""
    instant = datetime(2024, 3, 10, 23, 30, tzinfo=UTC)
    assert local_day(instant, NEW_YORK) == datetime(2024, 3, 10).date()
    assert local_day(instant, SHANGHAI) == datetime(2024, 3, 11).date()


def test_a_fixed_offset_places_the_day_but_is_tagged_as_such():
    """A device that ships `UTC+08:00` is placed correctly, and the caller can
    tell it was an offset rather than an IANA zone."""
    tz, source = resolve_tz("UTC+08:00", "UTC")
    assert tz == "UTC+08:00"
    assert source == "offset-only"
    instant = datetime(2024, 3, 10, 23, 30, tzinfo=UTC)
    assert local_day(instant, tz) == datetime(2024, 3, 11).date()


def test_missing_zone_falls_back_to_the_user_default_and_says_so():
    tz, source = resolve_tz(None, "Europe/Berlin")
    assert tz == "Europe/Berlin"
    assert source == "user-default"


def test_an_impossible_offset_falls_back_to_the_user_default_and_says_so():
    for bad in ("GMT+25:00", "+99:99", "UTC-24:30", "+05:60"):
        assert resolve_tz(bad, "Europe/Berlin") == ("Europe/Berlin", "user-default"), bad

    assert resolve_tz("GMT+05:30", "Europe/Berlin") == ("UTC+05:30", "offset-only")
    assert resolve_tz("UTC+14:00", "Europe/Berlin") == ("UTC+14:00", "offset-only")

    try:
        zone_for("UTC+05:60")
    except ValueError:
        pass
    else:
        raise AssertionError("UTC+05:60 was accepted; it must raise ValueError")


def test_an_unplaceable_zone_raises_instead_of_defaulting():
    """The dangerous failure is a silent UTC default: it files readings under
    the wrong day without anyone noticing."""
    for bad in ("Mars/Base", "GMT+25:00", "not-a-zone"):
        try:
            zone_for(bad)
        except Exception:
            continue
        raise AssertionError(f"{bad!r} was accepted; it must raise")


def test_the_second_pass_of_a_repeated_hour_stays_on_the_day_that_contains_it():
    """America/New_York repeats 01:00-02:00 on 2024-11-03. A window of 01:30
    opens at the first 01:30, and 06:15 UTC is the second 01:15: already inside
    that interval, even though the clock reads 01:15. The first 01:15 is still
    the 2nd, because the window has not opened."""
    second = datetime(2024, 11, 3, 6, 15, tzinfo=UTC)
    day = datetime(2024, 11, 3).date()
    ms = int(second.timestamp() * 1000)
    start, end = day_bounds_ms(day, NEW_YORK, "01:30")
    assert start <= ms < end
    assert local_date(ms, NEW_YORK, "01:30") == day
    assert local_day(second, NEW_YORK, window="01:30") == day

    first = at(2024, 11, 3, 1, 15)
    assert local_day(first, NEW_YORK, window="01:30") == datetime(2024, 11, 2).date()


def test_an_ordinary_day_still_splits_at_the_window():
    """2024-11-01 is not a transition. Before 01:30 is the previous day; 01:30
    and later are the 1st."""
    assert local_day(at(2024, 11, 1, 1, 15), NEW_YORK, window="01:30") == datetime(2024, 10, 31).date()
    assert local_day(at(2024, 11, 1, 1, 30), NEW_YORK, window="01:30") == datetime(2024, 11, 1).date()
    assert local_day(at(2024, 11, 1, 12, 0), NEW_YORK, window="01:30") == datetime(2024, 11, 1).date()


def test_a_window_in_the_skipped_hour_keeps_the_spring_forward_dates():
    """America/New_York skips 02:00-03:00 on 2024-03-10. A window of 02:30 has
    no wall time that morning: 01:30 is still the 9th, and both 03:00 and
    03:30 stay on the 10th."""
    assert local_day(at(2024, 3, 10, 1, 30), NEW_YORK, window="02:30") == datetime(2024, 3, 9).date()
    assert local_day(at(2024, 3, 10, 3, 0), NEW_YORK, window="02:30") == datetime(2024, 3, 10).date()
    assert local_day(at(2024, 3, 10, 3, 30), NEW_YORK, window="02:30") == datetime(2024, 3, 10).date()


def test_dst_day_still_assigns_sleep_nights_correctly():
    """America/New_York loses an hour on 2024-03-10; the night that began on
    the 9th and the one that began on the 10th must not collapse into one."""
    nightly = [local_day(at(2024, 3, d, 22, 0), NEW_YORK, window="18:00") for d in (9, 10, 11)]
    assert nightly == [datetime(2024, 3, 9).date(), datetime(2024, 3, 10).date(),
                       datetime(2024, 3, 11).date()], nightly


if __name__ == "__main__":  # runs without pytest
    failures = 0
    for name, fn in sorted(globals().items()):
        if not name.startswith("test_") or not callable(fn):
            continue
        try:
            fn()
            print(f"  PASS {name}")
        except AssertionError as exc:
            failures += 1
            print(f"  FAIL {name}: {str(exc)[:180]}")
        except Exception as exc:
            failures += 1
            print(f"  ERROR {name}: {exc!r}")
    raise SystemExit(1 if failures else 0)
