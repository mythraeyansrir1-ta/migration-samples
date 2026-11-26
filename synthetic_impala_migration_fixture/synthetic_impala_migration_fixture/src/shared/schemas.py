def validate_required(record, required):
    missing=[field for field in required if record.get(field) is None]
    if missing: raise ValueError("required fields missing: %s" % ",".join(missing))
    return record
def normalize_schema_fields(fields):
    return [str(name).strip().lower().replace(" ","_") for name in fields]
