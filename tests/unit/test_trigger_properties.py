"""Triggers compared with a slow reference model on seeded random schedules.

The model restates the rules of ``docs/guides/scheduling.md`` and nothing of
the implementation: walk through every local time of a window, keep the ones the
schedule names, and turn each into the instants at which it runs. The generators
return each cron field as text *and* as the values it means, so the model never
parses an expression.
"""

from __future__ import annotations

import json
import random
from collections.abc import Callable, Iterator
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from functools import cache
from time import process_time
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from taskflow.scheduler.calendar import CalendarRule, CalendarTrigger
from taskflow.scheduler.composite import CompositeTrigger
from taskflow.scheduler.cron import CronTrigger
from taskflow.scheduler.interval import IntervalTrigger
from taskflow.scheduler.misfires import MisfirePolicy, resolve_misfires
from taskflow.scheduler.triggers import OnceTrigger, build_trigger, trigger_to_spec

DAY = timedelta(days=1)
TICK = timedelta(microseconds=1)

ZONES = [
    "UTC",
    "America/New_York",
    "America/Santiago",  # southern hemisphere, changes at midnight
    "America/St_Johns",  # changed at 00:01 until 2011
    "America/Havana",
    "America/Caracas",  # half an hour, 2007 and 2016, no DST
    "Africa/Cairo",
    "Africa/Casablanca",  # DST around Ramadan
    "Antarctica/Troll",  # two hours
    "Asia/Kathmandu",
    "Asia/Pyongyang",
    "Australia/Lord_Howe",  # half an hour
    "Australia/Sydney",
    "Europe/Berlin",
    "Europe/Dublin",  # "negative" DST in winter
    "Pacific/Apia",  # skipped 2011-12-30
    "Pacific/Chatham",
]
MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
WEEKDAYS = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"]


# -- the model -------------------------------------------------------------------
def instants(wall: datetime, zone: ZoneInfo, *, repeats: bool) -> Iterator[datetime]:
    """When a schedule naming the local time *wall* runs, in UTC.

    Existing times run when the clock shows them, in the second pass only if
    *repeats*. Skipped ones run where the old offset puts them (fold=0).
    """
    first = wall.replace(tzinfo=zone).astimezone(UTC)
    yield first
    if repeats:
        second = wall.replace(tzinfo=zone, fold=1).astimezone(UTC)
        if second > first:  # it is smaller for a skipped time
            yield second


@dataclass
class Model:
    """A trigger with the reference for its fires in ``(start, end]``."""

    trigger: Any
    fires: Callable[[datetime, datetime], set[datetime]]
    anchor: datetime | None = None


def local_model(
    zone_name: str,
    *,
    repeats: bool,
    day_matches: Callable[[date], bool],
    times: list[time],
) -> Callable[[datetime, datetime], set[datetime]]:
    zone = ZoneInfo(zone_name)

    def fires(start: datetime, end: datetime) -> set[datetime]:
        found: set[datetime] = set()
        day = start.astimezone(zone).date() - DAY
        while day <= end.astimezone(zone).date() + DAY:
            if day_matches(day):
                for at in times:
                    found.update(instants(datetime.combine(day, at), zone, repeats=repeats))
            day += DAY
        return {fire for fire in found if start < fire <= end}

    return fires


# -- random schedules ------------------------------------------------------------
def cron_field(
    rng: random.Random, low: int, high: int, names: list[str] | None = None
) -> tuple[str, set[int]]:
    """A random list of values, ranges and steps, and what it means."""
    texts, values = [], set()

    def show(value: int) -> str:
        if names and rng.random() < 0.5:
            return rng.choice([str.lower, str.upper])(names[value - low])
        return str(value)

    for _ in range(rng.choice([1, 1, 2, 3])):
        first, last = sorted((rng.randint(low, high), rng.randint(low, high)))
        step = rng.randint(2, max(2, (high - low) // 2))
        kind = rng.choice(["value", "value", "range", "range/step", "start/step", "*/step"])
        if kind == "value" or (first == last and kind.startswith("range")):
            # Not "9-9": croniter reads that as every value.
            texts.append(show(first))
            values.add(first)
        elif kind == "range":
            texts.append(f"{show(first)}-{show(last)}")
            values.update(range(first, last + 1))
        elif kind == "range/step":
            texts.append(f"{show(first)}-{show(last)}/{step}")
            values.update(range(first, last + 1, step))
        elif kind == "start/step":
            texts.append(f"{first}/{step}")
            values.update(range(first, high + 1, step))
        else:
            texts.append(f"*/{step}")
            values.update(range(low, high + 1, step))
    return ",".join(texts), values


def last_day(day: date) -> date:
    while (day + DAY).month == day.month:
        day += DAY
    return day


def random_cron(rng: random.Random, zone: str, *, seconds: bool = False) -> Model:
    """A cron trigger; with *seconds* it has six fields and uses croniter."""
    minute, minutes = ("*", set(range(60))) if rng.random() < 0.1 else cron_field(rng, 0, 59)
    hour, hours = ("*", set(range(24))) if rng.random() < 0.3 else cron_field(rng, 0, 23)
    if rng.random() < 0.3:  # the hours in which clocks usually change
        value = rng.randint(0, 3)
        hour, hours = str(value), {value}
    month, months = "*", set(range(1, 13))
    if rng.random() < 0.3:
        month, months = cron_field(rng, 1, 12, MONTHS)
    dom, days = "*", set(range(1, 32))
    if rng.random() < 0.4:
        dom, days = cron_field(rng, 1, 31)
    dow, weekdays = "*", set(range(7))
    if rng.random() < 0.4:
        dow, weekdays = cron_field(rng, 0, 6, WEEKDAYS)
        if weekdays == {0} and rng.random() < 0.5:
            dow = "7"
    # A list that happens to name every day is left out: whether it still
    # counts as restricted is not documented.
    if len(days) == 31:
        dom = "*"
    if len(weekdays) == 7:
        dow = "*"

    def dom_matches(day: date) -> bool:
        return day.day in days

    def dow_matches(day: date) -> bool:
        return day.isoweekday() % 7 in weekdays

    if seconds and rng.random() < 0.3:  # croniter only
        if rng.random() < 0.5:
            dom, dow = "L", "*"

            def dom_matches(day: date) -> bool:
                return day == last_day(day)
        else:
            weekday, nth = rng.randint(0, 6), rng.randint(1, 4)
            dom, dow = "*", f"{weekday}#{nth}"

            def dow_matches(day: date) -> bool:
                return day.isoweekday() % 7 == weekday and (day.day - 1) // 7 + 1 == nth

    def day_matches(day: date) -> bool:
        if day.month not in months:
            return False
        if dom != "*" and dow != "*":
            return dom_matches(day) or dow_matches(day)
        return (dom == "*" or dom_matches(day)) and (dow == "*" or dow_matches(day))

    expression = f"{minute} {hour} {dom} {month} {dow}"
    second_values = {0}
    if seconds:
        second_values = set(rng.sample(range(60), rng.choice([1, 2])))
        expression += " " + ",".join(map(str, sorted(second_values)))
    return Model(
        CronTrigger(expression, timezone=zone),
        local_model(
            zone,
            repeats=minute[0] == "*" or hour[0] == "*" or len(hours) == 24,
            day_matches=day_matches,
            times=[time(h, m, s) for h in hours for m in minutes for s in second_values],
        ),
    )


def random_calendar(rng: random.Random, zone: str, near: date) -> Model:
    times = [
        time(
            rng.choice([0, 1, 2, 3, rng.randint(0, 23)]), rng.randint(0, 59), rng.choice([0, 0, 30])
        )
        for _ in range(rng.randint(1, 4))
    ]
    kind = rng.choice(["daily", "weekdays", "monthly", "nth", "dates"])
    if kind == "daily":
        rule = CalendarRule.daily(times)
    elif kind == "weekdays":
        chosen = rng.sample(range(7), rng.randint(1, 5))
        rule = CalendarRule.on_weekdays(chosen, times)
    elif kind == "monthly":
        number = rng.choice([-1, near.day, rng.randint(1, 31)])
        rule = CalendarRule.monthly(number, times)
    elif kind == "nth":
        n, weekday = rng.choice([-5, -2, -1, 1, 2, 3, 4, 5]), rng.randint(0, 6)
        rule = CalendarRule.nth_weekday_of_month(n, weekday, times)
    else:
        pinned = {near + rng.randint(-3, 9) * DAY for _ in range(4)}
        rule = CalendarRule.on_dates(sorted(pinned), times)
    excluded = {near + rng.randint(-3, 3) * DAY for _ in range(rng.choice([0, 0, 2]))}
    rule = CalendarRule(
        times=rule.times,
        weekdays=rule.weekdays,
        monthly_day=rule.monthly_day,
        nth_weekday=rule.nth_weekday,
        dates=rule.dates,
        exclude_dates=tuple(excluded),
    )

    def day_matches(day: date) -> bool:
        if day in excluded:
            return False
        if kind == "weekdays":
            return day.weekday() in chosen
        if kind == "monthly":
            return day == last_day(day) if number == -1 else day.day == number
        if kind == "nth":
            same = [
                other
                for other in (day.replace(day=1) + i * DAY for i in range(31))
                if other.month == day.month and other.weekday() == weekday
            ]
            index = n - 1 if n > 0 else n
            return -len(same) <= index < len(same) and same[index] == day
        return kind == "daily" or day in pinned

    return Model(
        CalendarTrigger(rule, timezone=zone),
        local_model(zone, repeats=False, day_matches=day_matches, times=times),
    )


def random_interval(rng: random.Random, anchor: datetime) -> Model:
    every = rng.choice([300, 420, 900, 3600, 5400, 86400, rng.randint(200, 100_000)])
    align_to = rng.choice([None, None, 300, 3600])
    origin = anchor
    if align_to is not None:
        origin = datetime.fromtimestamp(int(anchor.timestamp()) // align_to * align_to, UTC)

    def fires(start: datetime, end: datetime) -> set[datetime]:
        found, fire = set(), origin
        while fire <= end:
            if fire > start:
                found.add(fire)
            fire += timedelta(seconds=every)
        return found

    return Model(IntervalTrigger(every=every, align_to=align_to), fires, anchor)


def random_composite(rng: random.Random, zone: str, near: datetime) -> Model:
    anchor = near - rng.randint(1, 5) * DAY

    def member() -> Model:
        pick = rng.random()
        if pick < 0.6:
            return random_cron(rng, rng.choice([zone, zone, rng.choice(ZONES)]))
        if pick < 0.8:
            return random_calendar(rng, zone, near.date())
        return random_interval(rng, anchor)

    operator = rng.choice(["or", "and"])
    members = [member() for _ in range(rng.randint(1, 3))]
    if operator == "and" and rng.random() < 0.7:
        # Unrelated schedules rarely meet; these share the quarter hours.
        members = [
            Model(CronTrigger("*/15 * * * *", timezone=zone), cron_every(15, zone)),
            random_cron(rng, zone),
        ]
    excluded = [member() for _ in range(rng.choice([0, 1, 1]))]

    def fires(start: datetime, end: datetime) -> set[datetime]:
        sets = [model.fires(start, end) for model in members]
        combined = set.union(*sets) if operator == "or" else set.intersection(*sets)
        return combined.difference(*(model.fires(start, end) for model in excluded))

    return Model(
        CompositeTrigger(
            operator=operator,
            triggers=tuple(model.trigger for model in members),
            exclude=tuple(model.trigger for model in excluded),
        ),
        fires,
        anchor,
    )


def cron_every(minutes: int, zone: str) -> Callable[[datetime, datetime], set[datetime]]:
    return local_model(
        zone,
        repeats=True,
        day_matches=lambda day: True,
        times=[time(h, m) for h in range(24) for m in range(0, 60, minutes)],
    )


# -- the comparison --------------------------------------------------------------
@cache
def clock_changes(zone_name: str) -> list[datetime]:
    """When the offset of the zone changes, 2007 to 2040, to within an hour."""
    zone = ZoneInfo(zone_name)
    changes, day = [], datetime(2007, 1, 1, tzinfo=UTC)
    while day.year < 2041:
        offset = day.astimezone(zone).utcoffset()
        if (day + DAY).astimezone(zone).utcoffset() != offset:
            hour = day
            while hour.astimezone(zone).utcoffset() == offset:
                hour += timedelta(hours=1)
            changes.append(hour)
        day += DAY
    return changes


def random_start(rng: random.Random, zone: str) -> datetime:
    """Mostly in the hours before a clock change, else near a month or year end."""
    changes = clock_changes(zone)
    if changes and rng.random() < 0.8:
        base, earlier = rng.choice(changes), rng.choice([6 * 3600, 6 * 3600, 86400])
    else:
        month = rng.choice([1, 3, 3, rng.randint(1, 12)])
        base, earlier = datetime(rng.randint(2007, 2040), month, 1, tzinfo=UTC), 2 * 86400
    return base - timedelta(
        seconds=rng.randint(0, earlier), microseconds=rng.choice([0, 1, 999_999])
    )


def cron_start(rng: random.Random) -> tuple[str, datetime]:
    """A zone and start for cron, which handles shifts of up to three hours.

    Only Samoa's move across the date line in December 2011 is longer.
    """
    while True:
        zone = rng.choice(ZONES)
        start = random_start(rng, zone)
        if (start.year, start.month) != (2011, 12):
            return zone, start


def stored(trigger: Any) -> Any:
    """The trigger as an engine sees it: through its JSON specification."""
    return build_trigger(json.loads(json.dumps(trigger_to_spec(trigger))))


def compare(rng: random.Random, model: Model, start: datetime, days: float) -> int:
    """Follow the trigger from *start* and check each fire; returns how many."""
    end = start + timedelta(days=days)
    expected = sorted(model.fires(start, end))
    trigger = rng.choice([model.trigger, stored(model.trigger)])
    context = f"{trigger!r} after {start}: {model.trigger!r}"
    cursor = start
    for index, wanted in enumerate([*expected[:150], None]):
        if wanted is None and (len(expected) > 150 or isinstance(trigger, CompositeTrigger)):
            break  # members that never meet again are slow to search
        after = cursor.astimezone(ZoneInfo(rng.choice(ZONES)))
        fire = trigger.next_fire_time(after=after, anchor=model.anchor)
        found = fire.astimezone(UTC) if fire is not None else None
        if wanted is None:
            assert found is None or found > end, f"{context}: extra fire {found}"
            break
        assert found == wanted, f"{context}: fire {index} is {found}, not {wanted}"
        # Any instant before a fire leads to that fire, not only the last one.
        between = cursor + (wanted - cursor) * rng.random()
        if between < wanted:
            again = trigger.next_fire_time(after=between, anchor=model.anchor)
            assert again is not None and again.astimezone(UTC) == wanted, (
                f"{context}: from {between}"
            )
        cursor = wanted
    return min(len(expected), 150)


def check_cron(rng: random.Random, *, seconds: bool = False) -> int:
    zone, start = cron_start(rng)
    return compare(rng, random_cron(rng, zone, seconds=seconds), start, 2)


def check_cron_with_seconds(rng: random.Random) -> int:
    return check_cron(rng, seconds=True)


def check_calendar(rng: random.Random) -> int:
    zone = rng.choice(ZONES)
    start = random_start(rng, zone)
    return compare(rng, random_calendar(rng, zone, start.date()), start, 40)


def check_interval(rng: random.Random) -> int:
    start = random_start(rng, "UTC")
    anchor = start + timedelta(seconds=rng.randint(-(10**6), 10**5))
    return compare(rng, random_interval(rng, anchor), start, 3)


def check_composite(rng: random.Random) -> int:
    zone, start = cron_start(rng)
    return compare(rng, random_composite(rng, zone, start), start, 3)


def check_long_exclusions(rng: random.Random) -> int:
    """Exclusions that cover every minute are passed over in hours or days."""
    zone, start = cron_start(rng)
    member = random_cron(rng, zone)
    other = rng.choice([zone, zone, rng.choice(ZONES)])
    hour, hours = rng.choice([("*", set(range(24))), cron_field(rng, 0, 23)])
    dom, days = rng.choice([("*", set(range(1, 32))), cron_field(rng, 1, 31)])
    if len(days) == 31 and len(hours) == 24:
        dom, days = "1-20", set(range(1, 21))
    excluded = local_model(
        other,
        repeats=True,
        day_matches=lambda day: day.day in days,
        times=[time(h, m) for h in hours for m in range(60)],
    )
    trigger = CompositeTrigger(
        operator="or",
        triggers=(member.trigger,),
        exclude=(CronTrigger(f"* {hour} {dom} * *", timezone=other),),
    )
    model = Model(trigger, lambda a, b: member.fires(a, b) - excluded(a, b))
    return compare(rng, model, start, 2)


def check_misfires(rng: random.Random) -> int:
    """Downtime around a clock change: which runs are owed, and what is next."""
    zone, start = cron_start(rng)
    model = rng.choice(
        [
            lambda: random_cron(rng, zone),
            lambda: random_calendar(rng, zone, start.date()),
            lambda: random_interval(rng, start - rng.randint(1, 5) * DAY),
        ]
    )()
    fires = sorted(model.fires(start, start + 4 * DAY))
    if len(fires) < 3:
        return 0
    index = rng.randrange(1, len(fires) - 1)
    last_run, first_due = fires[index - 1], fires[index]
    grace = 60.0
    # The engine comes back at a fire, soon after one, or at any time.
    back = rng.choice(fires[index:-1])
    now = min(
        back + timedelta(seconds=rng.choice([0, 1, 60, 61, rng.randint(0, 200_000)])),
        fires[-1] - timedelta(seconds=1),
    )
    limit = rng.choice([1, 5, 50])
    owed = [fire for fire in fires[index:] if fire <= now]
    on_time = (now - owed[-1]).total_seconds() <= grace
    for policy in MisfirePolicy:
        if policy is MisfirePolicy.FIRE_ALL:
            expected = owed[-limit:]
        elif on_time or policy is MisfirePolicy.FIRE_LATEST:
            expected = owed[-1:]
        else:
            expected = [now] if policy is MisfirePolicy.FIRE_ONCE else []
        decision = resolve_misfires(
            stored(model.trigger),
            last_run=last_run,
            now=now,
            grace_seconds=grace,
            policy=policy,
            catchup_limit=limit,
            anchor=model.anchor or start,
            first_due=first_due,
        )
        context = f"{policy} {model.trigger!r} down from {last_run} to {now}"
        assert [fire.astimezone(UTC) for fire in decision.fire_times] == expected, context
        assert decision.next_after is not None, context
        assert decision.next_after.astimezone(UTC) == next(f for f in fires if f > now), context
    return len(owed)


# -- the tests --------------------------------------------------------------------
@pytest.mark.parametrize(
    ("check", "cases"),
    [
        (check_cron, 100),
        (check_cron_with_seconds, 25),
        (check_calendar, 40),
        (check_interval, 40),
        (check_composite, 25),
        (check_long_exclusions, 40),
        (check_misfires, 80),
    ],
    ids=lambda value: getattr(value, "__name__", ""),
)
def test_random_triggers_agree_with_the_model(check, cases) -> None:
    if check is check_cron_with_seconds:
        pytest.importorskip("croniter")
    compared = 0
    for seed in range(cases):
        try:
            compared += check(random.Random(f"{check.__name__}-{seed}"))
        except AssertionError as error:
            error.add_note(f"seed {seed}")
            raise
    assert compared > cases  # the schedules do run in their windows


@pytest.mark.parametrize("year", [2027, 2096, 2399])
@pytest.mark.parametrize("suffix", ["", " 0"], ids=["builtin", "croniter"])
def test_leap_days_are_found_across_skipped_leap_years(year, suffix) -> None:
    if suffix:
        pytest.importorskip("croniter")
    cursor = datetime(year, 3, 1, tzinfo=UTC)
    trigger = CronTrigger("0 12 29 feb *" + suffix)
    for _ in range(3):
        wanted = cursor.date()
        while (wanted.month, wanted.day) != (2, 29) or wanted <= cursor.date():
            wanted += DAY
        fire = trigger.next_fire_time(after=cursor)
        assert fire == datetime.combine(wanted, time(12), UTC)
        cursor = fire


@pytest.mark.parametrize("expression", ["0 0 31 2 *", "0 0 30,31 2 *", "0 0 31 4,6,9,11 *"])
@pytest.mark.parametrize("suffix", ["", " 0"], ids=["builtin", "croniter"])
def test_a_date_that_never_exists_ends_the_search(expression, suffix) -> None:
    if suffix:
        pytest.importorskip("croniter")
    trigger = CronTrigger(expression + suffix)
    began = process_time()
    with suppress(ValueError):  # no fire, or a refusal: both are an answer
        assert trigger.next_fire_time(after=datetime(2027, 1, 1, tzinfo=UTC)) is None
    assert process_time() - began < 5


def test_jittered_fires_stay_in_their_slot_and_skip_none() -> None:
    random.seed(394)  # the jitter
    anchor = datetime(2027, 3, 14, 6, 0, tzinfo=UTC)
    trigger = stored(IntervalTrigger(every=600, jitter=400))
    cursor = anchor
    for slot in range(1, 200):
        cursor = trigger.next_fire_time(after=cursor, anchor=anchor)
        assert 0 <= (cursor - anchor).total_seconds() - 600 * slot <= 400


def test_fixed_delay_counts_from_the_previous_fire() -> None:
    trigger = stored(IntervalTrigger(every=5400, fixed_rate=False))
    fire = anchor = datetime(2027, 3, 14, 6, 0, tzinfo=UTC)
    rng = random.Random(394)
    for _ in range(50):
        previous = fire + timedelta(seconds=rng.randint(0, 5399))  # it ran late
        fire = trigger.next_fire_time(after=previous, anchor=anchor, last_fire=previous)
        assert fire == previous + timedelta(seconds=5400)


def test_a_one_off_in_a_repeated_hour_keeps_its_pass() -> None:
    zone = ZoneInfo("America/New_York")
    for fold in (0, 1):
        run_at = datetime(2027, 11, 7, 1, 30, tzinfo=zone, fold=fold)
        instant = run_at.astimezone(UTC)
        for trigger in (OnceTrigger(run_at), stored(OnceTrigger(run_at))):
            before = (instant - TICK).astimezone(ZoneInfo("Pacific/Apia"))
            fire = trigger.next_fire_time(after=before)
            assert fire is not None and fire.astimezone(UTC) == instant
            assert trigger.next_fire_time(after=run_at) is None
