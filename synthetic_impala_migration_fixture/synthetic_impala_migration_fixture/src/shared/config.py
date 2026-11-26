import os
def get_setting(name, default=None, required=False):
    value=os.environ.get(name, default)
    if required and value is None: raise RuntimeError("missing setting %s" % name)
    return value
def parse_bool(value):
    return str(value).strip().lower() in ("1","true","yes","y")
