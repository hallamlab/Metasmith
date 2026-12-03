"""Query time: the Moments an AOI's `time` property asks about, and the window each source reads.

A Moment is a written time plus an accuracy, e.g. "2024-07-16 ± 12 hours". A date written to
year, month or day precision spans that period; `±` widens both ends. A full datetime, or a
blank value (now), has no accuracy, so each source applies its own default window ending at t.
"""
import calendar, re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

NOW = "now"
_TIME = re.compile(r"(\d{4})(?:-(\d{2})(?:-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2}))?(Z|[+-]\d{2}:?\d{2})?)?)?)?")
_ACC = re.compile(r"(?:±|\+/-)\s*(\d+)\s*(hour|day|week|month|year)s?")


class NoDataAtTime(LookupError):
    """The source has nothing for the asked moment; nothing nearer is substituted."""
    def __init__(self, moment, source, covers):
        super().__init__(f"{moment.text}; {source} covers {covers}")


def add_months(d, n):
    y, m = divmod(d.month - 1 + n, 12)
    y += d.year
    return d.replace(year=y, month=m + 1, day=min(d.day, calendar.monthrange(y, m + 1)[1]))


def _shift(d, n, unit):
    if unit in ("month", "year"):
        return add_months(d, n * (12 if unit == "year" else 1))
    return d + timedelta(**{unit + "s": n})


@dataclass(frozen=True)
class Moment:
    text: str
    start: datetime
    end: datetime

    @property
    def t(self):
        return self.start + (self.end - self.start) / 2

    @property
    def now(self):
        return self.text == NOW

    @property
    def exact(self):
        """True when the query states no accuracy, so the source's default window applies."""
        return self.start == self.end


def _one(text):
    s = text.strip()
    if s.lower() == NOW:
        d = datetime.now(timezone.utc).replace(tzinfo=None, hour=0, minute=0, second=0, microsecond=0)
        return Moment(NOW, d, d)
    m = _TIME.match(s)
    if not m:
        raise ValueError(f"not an ISO date or datetime: {text!r}")
    rest = s[m.end():].strip()
    acc = _ACC.fullmatch(rest) if rest else None
    if rest and not acc:
        raise ValueError(f"accuracy must read '± <n> <hours|days|weeks|months|years>': {text!r}")
    y, mo, dd, hh, mi, ss, tz = m.groups()
    try:
        if hh:
            start = end = datetime(int(y), int(mo), int(dd), int(hh), int(mi), int(ss or 0))
            if tz and tz != "Z":
                sign = 1 if tz[0] == "+" else -1
                start = end = start - sign * timedelta(hours=int(tz[1:3]), minutes=int(tz[-2:]))
        elif dd:
            start = datetime(int(y), int(mo), int(dd))
            end = start + timedelta(days=1) - timedelta(seconds=1)
        elif mo:
            start = datetime(int(y), int(mo), 1)
            end = add_months(start, 1) - timedelta(seconds=1)
        else:
            start = datetime(int(y), 1, 1)
            end = datetime(int(y) + 1, 1, 1) - timedelta(seconds=1)
    except ValueError as e:
        raise ValueError(f"{e}: {text!r}") from None
    if acc:
        n, unit = int(acc.group(1)), acc.group(2)
        start, end = _shift(start, -n, unit), _shift(end, n, unit)
    return Moment(" ".join(s.split()), start, end)


def parse(text):
    """The `time` property -> its Moments; blank means one Moment, now, with no accuracy."""
    parts = [p for p in str(text or "").split(";") if p.strip()]
    return [_one(p) for p in parts] or [_one(NOW)]


def window(moment, default):
    """(start, end) to read: the moment's own span, or `default` when it states no accuracy.

    `default` is a timedelta (a window ending at t) or a function t -> (start, end)."""
    if not moment.exact:
        return moment.start, moment.end
    if callable(default):
        return default(moment.t)
    return moment.t - default, moment.t


def covers(spans):
    spans = list(spans)
    if not spans:
        return "nothing"
    return f"{min(a for a, _ in spans):%Y-%m-%d} to {max(b for _, b in spans):%Y-%m-%d}"


def years(ys):
    """Annual editions -> {year: (start, end)} for pick_edition."""
    return {y: (datetime(y, 1, 1), datetime(y, 12, 31, 23, 59, 59)) for y in ys}


def pick_edition(editions, moment, source):
    """{key: (start, end)} -> the keys that answer the moment, best first.

    With an accuracy, editions overlapping the moment's span, nearest t first. Without one,
    editions starting at or before t, latest first. None fits: NoDataAtTime."""
    mid = lambda k: editions[k][0] + (editions[k][1] - editions[k][0]) / 2
    if moment.exact:
        ok = sorted((k for k, (a, _) in editions.items() if a <= moment.t), key=lambda k: editions[k][0], reverse=True)
    else:
        ok = sorted((k for k, (a, b) in editions.items() if a <= moment.end and b >= moment.start),
                    key=lambda k: abs(mid(k) - moment.t))
    if not ok:
        raise NoDataAtTime(moment, source, covers(editions.values()))
    return ok


def load_edition(editions, moment, source, load):
    """load(key) for the best edition that loads; one whose load raises LookupError is skipped,
    and NoDataAtTime is raised when none loads.

    KeyError and IndexError are LookupErrors too, but they mean a bug, not a missing edition."""
    err = None
    for k in pick_edition(editions, moment, source):
        try:
            return load(k)
        except (KeyError, IndexError):
            raise
        except LookupError as e:
            err = e
    raise NoDataAtTime(moment, source, f"no edition that loads ({err})")


def iso_range(start, end):
    """A STAC/ISO datetime interval."""
    return f"{start:%Y-%m-%dT%H:%M:%SZ}/{end:%Y-%m-%dT%H:%M:%SZ}"
