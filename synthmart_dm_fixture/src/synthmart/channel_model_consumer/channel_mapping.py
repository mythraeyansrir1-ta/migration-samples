from synthmart.channel_model_consumer.lookups import EVENT_CHANNEL, TXN_CHANNEL, MOBILE_DEVICES
from synthmart.channel_model_consumer.constants import CHANNELS, UNK


def map_event_channel(channel_cd, device_type=None):
    """Event feed code -> model channel. Phone browsers count as mobile."""
    if channel_cd is None:
        return UNK
    code = str(channel_cd).strip().upper()
    ch = EVENT_CHANNEL.get(code, UNK)
    if ch == "WEB" and device_type and str(device_type).lower() in MOBILE_DEVICES:
        return "MOB"
    return ch


def map_txn_channel(channel_cd):
    if channel_cd is None:
        return None
    return TXN_CHANNEL.get(str(channel_cd).strip().upper(), None)


def is_valid_channel(ch):
    return ch in CHANNELS


def top_two(counts):
    # counts: dict channel -> number; returns (first, second), second may be None
    items = [(k, v) for k, v in counts.items() if v and k in CHANNELS]
    items.sort(key=lambda kv: (-kv[1], CHANNELS.index(kv[0])))
    if not items:
        return UNK, None
    first = items[0][0]
    second = items[1][0] if len(items) > 1 else None
    return first, second


def channel_counts_from_events(events):
    """Counts model channels from (channel_cd, device_type) tuples, used by the notebook checks.

    Args:
        events (list): Tuples of (channel_cd, device_type).

    Returns:
        dict: channel -> count, UNK included.
    """
    out = {}
    for ch_cd, dev in events:
        ch = map_event_channel(ch_cd, dev)
        out[ch] = out.get(ch, 0) + 1
    return out


def unmapped_codes(codes, kind="event"):
    table = EVENT_CHANNEL if kind == "event" else TXN_CHANNEL
    return sorted({str(c).strip().upper() for c in codes if c is not None} - set(table))


def event_channel_col(channel_col="channel_cd", device_col="device_type"):
    # spark column version of map_event_channel; imports here so the pure functions test without spark
    import pyspark.sql.functions as F
    m = F.create_map(*[x for k, v in EVENT_CHANNEL.items() for x in (F.lit(k), F.lit(v))])
    base = F.coalesce(m[F.upper(F.trim(F.col(channel_col)))], F.lit(UNK))
    return (
        F.when((base == "WEB") & F.lower(F.col(device_col)).isin(*MOBILE_DEVICES), F.lit("MOB"))
        .otherwise(base)
    )


def txn_channel_col(channel_col="channel_cd"):
    import pyspark.sql.functions as F
    pairs = [(k, v) for k, v in TXN_CHANNEL.items() if v is not None]
    m = F.create_map(*[x for k, v in pairs for x in (F.lit(k), F.lit(v))])
    return m[F.upper(F.trim(F.col(channel_col)))]
