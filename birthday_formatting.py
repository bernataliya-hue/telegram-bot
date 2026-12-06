import datetime


def parse_vk_birth_date(value):
    """Normalize VK's full or yearless ``bdate`` value for storage."""
    raw_value = str(value or "").strip()
    for pattern in ("%d.%m.%Y", "%d.%m"):
        try:
            parsed = datetime.datetime.strptime(
                raw_value if pattern.endswith("%Y") else f"{raw_value}.2000",
                pattern if pattern.endswith("%Y") else "%d.%m.%Y",
            )
        except ValueError:
            continue
        return parsed.date().isoformat() if pattern.endswith("%Y") else parsed.strftime("%d.%m")
    return None


def display_birth_date(value):
    if not value:
        return "не указана"
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.strftime("%d.%m.%Y")

    raw_value = str(value).strip()
    for pattern in ("%Y-%m-%d", "%d.%m.%Y"):
        try:
            parsed = datetime.datetime.strptime(raw_value, pattern)
        except ValueError:
            continue
        return parsed.strftime("%d.%m.%Y")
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
    for pattern in ("%Y-%m-%d", "%d.%m.%Y", "%d.%m"):
        try:
            parsed = datetime.datetime.strptime(
                f"{raw_value}.2000" if pattern == "%d.%m" else raw_value,
                "%d.%m.%Y" if pattern == "%d.%m" else pattern,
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
