"""Business rules for the commercial channel preference.

The rules came from the commercial banking ops team before there was a model. They still decide
the label for low-activity customers and act as the fallback when the model is not confident.
Pure python on purpose, so test_segment_rules.py runs without a cluster.
"""
from synthmart.channel_model_commercial.constants import (
    PREF_BRANCH,
    PREF_ONLINE,
    PREF_RM,
    PREF_PAYMENTS,
    PREF_UNKNOWN,
    MIN_ACTIVITY,
)


class SegmentRules(object):

    # thresholds agreed with ops (email from Feb 2025)
    PAYMENTS_MIN = 10          # wires + ach per month
    PAYMENTS_SHARE = 0.50
    RM_CONTACT_MIN = 2
    ONLINE_SHARE = 0.60
    BRANCH_SHARE = 0.50
    LARGE_BAL = 2000000.0      # big balance customers default to RM when unclear

    def __init__(self, payments_min=None, online_share=None, rm_contact_min=None):

        if payments_min is not None:
            self.PAYMENTS_MIN = payments_min

        if online_share is not None:
            self.ONLINE_SHARE = online_share

        if rm_contact_min is not None:
            self.RM_CONTACT_MIN = rm_contact_min


    @staticmethod
    def _num(row, key):
        v = row.get(key)
        try:
            return float(v) if v is not None else 0.0
        except (TypeError, ValueError):
            return 0.0


    def activity(self, row):

        return sum(self._num(row, k) for k in ("branch_visits", "online_sessions", "rm_contacts", "wire_cnt", "ach_cnt"))


    def shares(self, row):

        total = self.activity(row)

        if total <= 0:
            return {"online": 0.0, "branch": 0.0, "payments": 0.0, "rm": 0.0}

        return {
            "online": self._num(row, "online_sessions") / total,
            "branch": self._num(row, "branch_visits") / total,
            "payments": (self._num(row, "wire_cnt") + self._num(row, "ach_cnt")) / total,
            "rm": self._num(row, "rm_contacts") / total,
        }


    def classify(self, row):
        """Returns the rule-based preferred channel for one customer row.

        Args:
            row (dict): Feature values keyed by column name.

        Returns:
            str: One of BRANCH, ONLINE, RM, PAYMENTS, UNK.
        """
        act = self.activity(row)

        if act < MIN_ACTIVITY:
            # nearly inactive: big balances go to the RM, the rest are unknown
            if self._num(row, "total_bal") >= self.LARGE_BAL:
                return PREF_RM
            return PREF_UNKNOWN

        sh = self.shares(row)

        payments = self._num(row, "wire_cnt") + self._num(row, "ach_cnt")

        if payments >= self.PAYMENTS_MIN and sh["payments"] >= self.PAYMENTS_SHARE:
            return PREF_PAYMENTS

        if self._num(row, "rm_contacts") >= self.RM_CONTACT_MIN and self._num(row, "has_primary_rm") >= 1:
            return PREF_RM

        if sh["online"] >= self.ONLINE_SHARE:
            return PREF_ONLINE

        if sh["branch"] >= self.BRANCH_SHARE:
            return PREF_BRANCH

        # nothing dominant: pick the biggest share, ties go to RM
        best = max(sh.items(), key=lambda kv: (kv[1], kv[0] == "rm"))[0]

        return {"online": PREF_ONLINE, "branch": PREF_BRANCH, "payments": PREF_PAYMENTS, "rm": PREF_RM}[best]


    def classify_many(self, rows):

        return [self.classify(r) for r in rows]


    def to_sql_case(self):
        # same rules as classify, as a SQL CASE for the spark side (keep the two in sync!)
        act = "(branch_visits + online_sessions + rm_contacts + wire_cnt + ach_cnt)"
        return (
            "CASE WHEN " + act + " < " + str(MIN_ACTIVITY) + " AND total_bal >= " + str(self.LARGE_BAL) + " THEN '" + PREF_RM + "' "
            "WHEN " + act + " < " + str(MIN_ACTIVITY) + " THEN '" + PREF_UNKNOWN + "' "
            "WHEN (wire_cnt + ach_cnt) >= " + str(self.PAYMENTS_MIN) + " AND (wire_cnt + ach_cnt) / " + act + " >= "
            + str(self.PAYMENTS_SHARE) + " THEN '" + PREF_PAYMENTS + "' "
            "WHEN rm_contacts >= " + str(self.RM_CONTACT_MIN) + " AND has_primary_rm >= 1 THEN '" + PREF_RM + "' "
            "WHEN online_sessions / " + act + " >= " + str(self.ONLINE_SHARE) + " THEN '" + PREF_ONLINE + "' "
            "WHEN branch_visits / " + act + " >= " + str(self.BRANCH_SHARE) + " THEN '" + PREF_BRANCH + "' "
            "ELSE '" + PREF_RM + "' END"
        )


# old rules, before payments was split out of online
# def old_rule(row):
#     if row["online_sessions"] > row["branch_visits"]:
#         return "ONLINE"
#     return "BRANCH"


DEFAULT_RULES = SegmentRules()
