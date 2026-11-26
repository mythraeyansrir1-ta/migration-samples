def partition_path(root, year, month, day=None):
    parts=[root.rstrip("/"), "year=%04d"%year, "month=%02d"%month]
    if day is not None: parts.append("day=%02d"%day)
    return "/".join(parts)
def validate_partition_values(year, month, day=None):
    if not 1 <= int(month) <= 12: raise ValueError("month outside range")
    if day is not None and not 1 <= int(day) <= 31: raise ValueError("day outside range")
