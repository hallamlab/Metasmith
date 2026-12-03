"""The AOI table's `time` syntax is a wire format: pin parse and window."""
from datetime import datetime as D, timedelta, timezone
import pytest
from geoquery.moment import parse, window, NOW

LEAF_ON = lambda t: (D(t.year, 6, 15), D(t.year, 8, 31))


@pytest.mark.parametrize("text, spans", [
    ("2024-07-16T12:00 ± 12 hours", [(D(2024, 7, 16), D(2024, 7, 17))]),
    ("2024-07-16T12:00+02:00", [(D(2024, 7, 16, 10), D(2024, 7, 16, 10))]),
    ("2019-07-15 +/- 45 days", [(D(2019, 5, 31), D(2019, 8, 29, 23, 59, 59))]),
    ("2019", [(D(2019, 1, 1), D(2019, 12, 31, 23, 59, 59))]),
    ("2019-02", [(D(2019, 2, 1), D(2019, 2, 28, 23, 59, 59))]),
    ("2020-01 ± 1 month", [(D(2019, 12, 1), D(2020, 2, 29, 23, 59, 59))]),
    ("2016; 2021 ± 1 year", [(D(2016, 1, 1), D(2016, 12, 31, 23, 59, 59)),
                             (D(2020, 1, 1), D(2022, 12, 31, 23, 59, 59))]),
])
def test_parse(text, spans):
    assert [(m.start, m.end) for m in parse(text)] == spans


@pytest.mark.parametrize("blank", [None, "", " ; ", "now"])
def test_blank_is_now(blank):
    (m,) = parse(blank)
    assert m.text == NOW and m.exact and m.start.date() == D.now(timezone.utc).date()


@pytest.mark.parametrize("bad", ["July 2019", "2019-13", "2019 ± 3 fortnights", "2019 ± 1.5 years", "2019-02-30"])
def test_malformed(bad):
    with pytest.raises(ValueError):
        parse(bad)


def test_window():
    (exact,) = parse("2024-07-16T00:00")
    assert window(exact, timedelta(days=30)) == (D(2024, 6, 16), D(2024, 7, 16))
    assert window(exact, LEAF_ON) == (D(2024, 6, 15), D(2024, 8, 31))
    (year,) = parse("2019")
    assert window(year, timedelta(days=30)) == (year.start, year.end)
