import datetime


def parse_vk_birth_date(value):
    """Normalize profile birthdays to ISO, using 1900 only when yearless."""
    raw_value = str(value or "").strip()
    for pattern in ("%d.%m.%Y", "%Y.%m.%d", "%d.%m"):
        is_yearless = pattern == "%d.%m"
        try:
            parsed = datetime.datetime.strptime(
                f"{raw_value}.2000" if is_yearless else raw_value,
                "%d.%m.%Y" if is_yearless else pattern,
            )
        except ValueError:
            continue
        if is_yearless:
            return f"1900-{parsed.month:02d}-{parsed.day:02d}"
        return parsed.date().isoformat()
    return None


def birthday_year_is_known(value):
    """Return whether the supplied birthday included an explicit valid year."""
    raw_value = str(value or "").strip()
    for pattern in ("%d.%m.%Y", "%Y.%m.%d", "%Y-%m-%d"):
        try:
            datetime.datetime.strptime(raw_value, pattern)
            return True
        except ValueError:
            continue
    try:
        datetime.datetime.strptime(f"{raw_value}.2000", "%d.%m.%Y")
        return False
    except ValueError:
        return None


def display_birth_date(value, year_known=True):
    if not value:
        return "не указана"
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.strftime("%d.%m.%Y" if year_known else "%d.%m")

    raw_value = str(value).strip()
    if not year_known:
        month_day = birthday_month_day(raw_value)
        if month_day:
            month, day = month_day
            return f"{day:02d}.{month:02d}"
    for pattern in ("%Y-%m-%d", "%Y.%m.%d", "%d.%m.%Y"):
        try:
            parsed = datetime.datetime.strptime(raw_value, pattern)
        except ValueError:
            continue
        return parsed.strftime("%d.%m.%Y" if year_known else "%d.%m")
    for pattern in ("%d.%m", "%d.%m."):
        try:
            normalized = raw_value[:-1] if pattern == "%d.%m." and raw_value.endswith(".") else raw_value
            parsed = datetime.datetime.strptime(f"{normalized}.2000", "%d.%m.%Y")
        except ValueError:
            continue
        return parsed.strftime("%d.%m")
    return raw_value


def birthday_month_day(value):
    """Return (month, day) from a full or yearless stored birthday."""
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.month, value.day
    raw_value = str(value or "").strip()
    if raw_value == "1900-02-29":
        return 2, 29
    for pattern in ("%Y-%m-%d", "%Y.%m.%d", "%d.%m.%Y", "%d.%m"):
        is_yearless = pattern == "%d.%m"
        try:
            parsed = datetime.datetime.strptime(
                f"{raw_value}.2000" if is_yearless else raw_value,
                "%d.%m.%Y" if is_yearless else pattern,
            )
        except ValueError:
            continue
        return parsed.month, parsed.day
    return None


def birthday_occurrence(value, year):
    month_day = birthday_month_day(value)
    if not month_day:
        return None
    month, day = month_day
    try:
        return datetime.date(year, month, day)
    except ValueError:
        # Treat a February 29 birthday as February 28 in non-leap years.
        if month == 2 and day == 29:
            return datetime.date(year, 2, 28)
        return None


def birthday_reminder_due(value, today, days_before):
    occurrence = birthday_occurrence(value, today.year)
    if occurrence is None:
        return None
    if occurrence < today:
        occurrence = birthday_occurrence(value, today.year + 1)
    return occurrence if occurrence and occurrence - today == datetime.timedelta(days=days_before) else None


def birthday_day_month(value):
    month_day = birthday_month_day(value)
    if not month_day:
        return None
    month, day = month_day
    return f"{day:02d}.{month:02d}"
