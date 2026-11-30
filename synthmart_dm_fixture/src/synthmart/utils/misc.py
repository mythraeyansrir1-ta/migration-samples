import os, json, time


def chunks(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def env_flag(name, default="0"):
    return os.getenv(name, default) in ("1", "true", "True", "yes")


def dump_json(obj, path):
    d = os.path.dirname(path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    with open(path, "w") as fh:
        json.dump(obj, fh, indent=2, default=str)
    return path


def stamp():
    return time.strftime("%Y%m%d_%H%M%S")
