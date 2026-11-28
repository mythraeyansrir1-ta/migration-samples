#!/usr/bin/env python3
"""
Hive TRANSFORM script: map free-text return reasons to the standard return_reason_cd.

Used by sql/staging/stg_returns_load.hql::

    ADD FILE ${hivevar:scripts_dir}/normalize_return_reason.py;
    SELECT TRANSFORM (return_id, reason_raw, channel, condition_cd)
           USING 'python3 normalize_return_reason.py'
           AS (return_id STRING, return_reason_cd STRING, match_rule STRING)

stdin  (tab separated): return_id, raw reason, channel, condition_cd
stdout (tab separated): return_id, return_reason_cd, match_rule

Older store kiosks and the returns portal send short codes ("DMG", "NO RCPT") or free text
("too small", "arrived late").  Rules are applied in order: exact standard code, alias
table, keyword patterns, condition fallback (a DAMAGED item without a reason is DAMAGED),
then OTHER with match_rule 'fallback'.  Hive NULLs arrive as ``\\N`` and are kept.

Maintained together with Returns Analytics (keyword list reviewed every quarter); the
same mapping is implemented for the Spark path in engineering/staging/stage_returns.py.
Runs on the worker nodes with the Anaconda parcel python3: standard library only.
"""
import re
import sys

STANDARD_CODES = (
    "DAMAGED", "DEFECTIVE", "NOT_AS_DESCRIBED", "WRONG_SIZE", "WRONG_ITEM",
    "LATE_DELIVERY", "CHANGED_MIND", "NO_RECEIPT", "OTHER",
)
HIVE_NULL = "\\N"

# short codes of the 2016-2019 kiosk firmware and the portal drop-down values
ALIASES = {
    "DMG": "DAMAGED", "DAMG": "DAMAGED", "BROKEN": "DAMAGED", "CRUSHED": "DAMAGED",
    "DEF": "DEFECTIVE", "DEFECT": "DEFECTIVE", "FAULTY": "DEFECTIVE", "DOA": "DEFECTIVE",
    "NAD": "NOT_AS_DESCRIBED", "NOT AS DESCRIBED": "NOT_AS_DESCRIBED", "MISDESCRIBED": "NOT_AS_DESCRIBED",
    "SIZE": "WRONG_SIZE", "WRONG SIZE": "WRONG_SIZE", "TOO SMALL": "WRONG_SIZE", "TOO BIG": "WRONG_SIZE",
    "WRG ITEM": "WRONG_ITEM", "WRONG ITEM": "WRONG_ITEM", "WRONG PRODUCT": "WRONG_ITEM",
    "LATE": "LATE_DELIVERY", "DELAYED": "LATE_DELIVERY",
    "CHG MIND": "CHANGED_MIND", "CHANGED MIND": "CHANGED_MIND", "NO LONGER NEEDED": "CHANGED_MIND",
    "UNWANTED": "CHANGED_MIND", "GIFT": "CHANGED_MIND",
    "NO RCPT": "NO_RECEIPT", "NORCPT": "NO_RECEIPT", "NO RECEIPT": "NO_RECEIPT",
}

# (compiled pattern, code, rule name) - order matters: more specific first
KEYWORD_RULES = [
    (re.compile(r"\b(arriv\w* (late|after)|late deliver\w*|took too long|delivery (was )?late)\b"), "LATE_DELIVERY", "kw_late"),
    (re.compile(r"\b(wrong (item|product|colou?r|model)|not what i ordered|sent the wrong)\b"), "WRONG_ITEM", "kw_wrong_item"),
    (re.compile(r"\b(too (small|big|large|tight|loose|short|long)|does(n't| not) fit|size)\b"), "WRONG_SIZE", "kw_size"),
    (re.compile(r"\b(not as (described|pictured|advertised)|different from (the )?(picture|description))\b"),
     "NOT_AS_DESCRIBED", "kw_description"),
    (re.compile(r"\b(stopped working|does(n't| not) work|faulty|defect\w*|won't (turn|switch) on|dead on arrival)\b"),
     "DEFECTIVE", "kw_defective"),
    (re.compile(r"\b(damag\w*|broken|crack\w*|dent\w*|torn|leak\w*|smashed|spoil\w*|expired)\b"), "DAMAGED", "kw_damaged"),
    (re.compile(r"\b(no receipt|lost (the )?receipt|without receipt)\b"), "NO_RECEIPT", "kw_receipt"),
    (re.compile(r"\b(changed (my )?mind|don't (need|want)|no longer (need|want)\w*|found (it )?cheaper|duplicate gift)\b"),
     "CHANGED_MIND", "kw_preference"),
]


def normalize_text(raw):
    text = (raw or "").strip().lower()
    text = re.sub(r"[_\-/]+", " ", text)
    text = re.sub(r"[^a-z0-9' ]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def classify(raw_reason, channel="", condition_cd=""):
    """Return ``(return_reason_cd, match_rule)`` for one return."""
    raw = "" if raw_reason in (None, HIVE_NULL) else raw_reason
    upper = raw.strip().upper()
    if upper in STANDARD_CODES:
        return upper, "standard"
    compact = re.sub(r"[_\-]+", " ", upper).strip()
    if compact.replace(" ", "_") in STANDARD_CODES:
        return compact.replace(" ", "_"), "standard"
    if compact in ALIASES:
        return ALIASES[compact], "alias"
    text = normalize_text(raw)
    for pattern, code, rule in KEYWORD_RULES:
        if pattern.search(text):
            if code == "LATE_DELIVERY" and (channel or "").upper() == "STORE":
                # store returns cannot be late deliveries; customers mean "too late for the event"
                return "CHANGED_MIND", rule + "_store"
            return code, rule
    condition = "" if condition_cd in (None, HIVE_NULL) else condition_cd.strip().upper()
    if not text and condition == "DAMAGED":
        return "DAMAGED", "condition"
    return "OTHER", "fallback"


def process(stream_in, stream_out, stream_err=None):
    bad = 0
    for line_no, line in enumerate(stream_in, 1):
        fields = line.rstrip("\n").split("\t")
        if len(fields) < 2 or not fields[0] or fields[0] == HIVE_NULL:
            bad += 1
            if stream_err is not None and bad <= 20:
                stream_err.write("normalize_return_reason: skipping malformed line %d\n" % line_no)
            continue
        fields += [""] * (4 - len(fields))
        return_id, raw_reason, channel, condition_cd = fields[:4]
        code, rule = classify(raw_reason, channel, condition_cd)
        stream_out.write("%s\t%s\t%s\n" % (return_id, code, rule))
    if stream_err is not None and bad:
        stream_err.write("reporter:counter:normalize_return_reason,malformed_lines,%d\n" % bad)
    return bad


if __name__ == "__main__":
    process(sys.stdin, sys.stdout, sys.stderr)
