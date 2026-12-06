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
