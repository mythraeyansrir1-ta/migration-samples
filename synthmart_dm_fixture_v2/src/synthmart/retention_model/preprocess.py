import os, sys, time
import datetime
import logging

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from pyspark.sql.types import *

from synthmart.retention_model.spark_model_config import spark_model_config
from synthmart.retention_model.Utils.Spark_oracle import get_oracle_reader
from synthmart.retention_model.Utils.change_lowercase import to_lowercase_cols, changecase
from synthmart.retention_model.Utils.change_dt import changedt
from synthmart.retention_model.Utils.decrypt import decrypt
from synthmart.retention_model.Utils.monthsix_four import monthsix, monthsix_four
from lakeio.vault import get_secret

logging.basicConfig(level=logging.INFO)

# Creating variables
KUDU_MASTERS = "kudu-m1.synthcorp.invalid:7051,kudu-m2.synthcorp.invalid:7051,kudu-m3.synthcorp.invalid:7051"
KUDU_SNAPSHOT_TABLE = "impala::synth_core.customer_monthly_snapshot"
MDM_ORACLE_HOST = "ora-mdm-prod.synthcorp.invalid:1521/MDMSVC"
MDM_USER = "SVC_SYNTH_MDM"
MDM_PASSWORD = "CHANGE_ME_MDM_PASSWORD"
HOME_PATH = "/home/workbench"

# columns of the revenue fact (Oracle synth_mdm.account_fact_profit and its Hive copies)
REVENUE_AMOUNT_COLS = [
    "revenue_amount",
    "deposit_fee_amount",
    "loan_fee_amount",
    "card_fee_amount",
    "service_charge_amount",
    "overdraft_fee_amount",
    "nsf_fee_amount",
    "wire_fee_amount",
    "atm_fee_amount",
    "interchange_amount",
    "net_interest_income_amount",
    "interest_income_amount",
    "interest_expense_amount",
    "ftp_credit_amount",
    "ftp_charge_amount",
    "provision_amount",
    "charge_off_amount",
    "recovery_amount",
    "direct_expense_amount",
    "indirect_expense_amount",
    "allocated_overhead_amount",
    "capital_charge_amount",
    "tax_amount",
    "other_income_amount",
    "other_expense_amount",
    "fee_waiver_amount",
    "rebate_amount",
    "gross_profit_amount",
    "net_profit_amount",
]

TRANS_CHANNELS = ["ach", "teller", "zelle", "atm", "ach_trfr", "inte_trfr", "wire", "elec"]
TRANS_KINDS = ["credit", "debit", "credit_count", "debit_count"]


class preprocess:
    """One method per source read. Every read is a spark.sql f-string against the Hive metastore, except the
    Oracle twins (JDBC), the Kudu snapshot and the revenue loader."""

    def __init__(self, spark=None):

        if spark is None:
            spark = SparkSession.builder.getOrCreate()
        self.spark = spark
        self.instance = spark_model_config()
        self.data_mart_name = self.instance.data_mart_name

        # per-instance cache of the population tables (customer / customer_account / account are read by
        # several builders for the same date)
        self._cache = {}

        # self.ignore_rcif = ("0000000000000", "2222222222222")
        self.ignore_keys = ("0000000000000", "2222222222222")

        self.logger = logging.getLogger(__name__)

    def _cached(self, key):
        # the same frame is joined back to the population (customer_attribute, customer_revenue); toDF gives fresh
        # column ids, otherwise Spark fails the join with "Column ... are ambiguous" (self join)
        df = self._cache[key]
        return df.toDF(*df.columns)

    # ------------------------------------------------------------------------------------------------------
    # population: Hive versions
    # ------------------------------------------------------------------------------------------------------
    def customer(self, var):
        """Reads synth_core.customer.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: 20 customer columns, customers with a first account opened at least 180 days before var
        """
        key = "customer_" + str(var)
        if key in self._cache:
            return self._cached(key)

        df = self.spark.sql(f"""
            select cust_key,
                   cust_seq,
                   cust_name,
                   to_date(close_dt) as close_dt,
                   web_banking_nbr,
                   household_id,
                   cust_type,
                   tax_id,
                   cust_id,
                   private_wlth_ind,
                   charge_off_ind,
                   priority_bnk_ind,
                   valid_email_ind,
                   valid_prim_phone_ind,
                   to_date(first_acct_open_dt) as first_acct_open_dt,
                   pwm_code,
                   priority_banking_bus_ind,
                   ccsi_current_ind,
                   cust_tiebreaker,
                   to_date(create_business_dt) as create_business_dt
            from synth_core.customer
            where cust_key not in {self.ignore_keys}
            and to_date(first_acct_open_dt) <= date_sub(to_date('{var}'), 180)
        """)

        self._cache[key] = df
        return df


    # old version (before the 180 day tenure rule and before the ignore list moved to __init__)
    # def customer(self, var):
    #     df = self.spark.sql(f"""
    #         select cust_key, cust_seq, cust_name, close_dt, web_banking_nbr, household_id, cust_type,
    #                tax_id, cust_id, private_wlth_ind, charge_off_ind, priority_bnk_ind, valid_email_ind,
    #                valid_prim_phone_ind, first_acct_open_dt, pwm_code, priority_banking_bus_ind,
    #                ccsi_current_ind, cust_tiebreaker, create_business_dt
    #         from synth_core.customer
    #         where cust_key not in ('0000000000000', '2222222222222')
    #         and first_acct_open_dt <= '{var}'
    #     """)
    #     return df

    def customer_account(self):
        """Reads the customer to account bridge (account holders only)."""
        key = "customer_account"
        if key in self._cache:
            return self._cached(key)

        df = self.spark.sql(f"""
            select cust_key,
                   cust_seq,
                   ar_id,
                   acct_holder_ind,
                   prim_cust_ind
            from synth_core.customer_account
            where cust_key not in {self.ignore_keys}
            and acct_holder_ind == 'Y'
        """)

        self._cache[key] = df
        return df

    def account(self):

        key = "account"
        if key in self._cache:
            return self._cached(key)

        df = self.spark.sql("""
            select ar_id,
                   to_date(close_dt) as close_dt,
                   closed_ind,
                   product_cd,
                   business_segment_cd,
                   to_date(open_dt) as open_dt,
                   closed_to_post_type_cd
            from synth_core.account
        """)

        self._cache[key] = df
        return df

    def product(self):

        key = "product"
        if key in self._cache:
            return self._cached(key)

        # small table, broadcast joined in features.cust_account
        df = self.spark.sql("""
            select product_cd,
                   core_product_class_desc,
                   current_product_ind
            from synth_core.product_hier
        """)

        self._cache[key] = df
        return df

    # ------------------------------------------------------------------------------------------------------
    # population: Oracle twins (config.yml use_oracle_population : True)
    # The Oracle mirror returns UPPER case column names; features.cust_account lowercases them.
    # ------------------------------------------------------------------------------------------------------
    def customer_oracle(self, var):
        """Oracle twin of customer(var).

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame (upper case column names)
        """
        query = f"""( SELECT CUST_KEY,
                         CUST_SEQ,
                         CUST_NAME,
                         TRUNC(CLOSE_DT) AS CLOSE_DT,
                         WEB_BANKING_NBR,
                         HOUSEHOLD_ID,
                         CUST_TYPE,
                         TAX_ID,
                         CUST_ID,
                         PRIVATE_WLTH_IND,
                         CHARGE_OFF_IND,
                         PRIORITY_BNK_IND,
                         VALID_EMAIL_IND,
                         VALID_PRIM_PHONE_IND,
                         TRUNC(FIRST_ACCT_OPEN_DT) AS FIRST_ACCT_OPEN_DT,
                         PWM_CODE,
                         PRIORITY_BANKING_BUS_IND,
                         CCSI_CURRENT_IND,
                         CUST_TIEBREAKER,
                         TRUNC(CREATE_BUSINESS_DT) AS CREATE_BUSINESS_DT
                  FROM SYNTH_ORA.CUSTOMER
                  WHERE CUST_KEY NOT IN ('0000000000000', '2222222222222')
                  AND TRUNC(FIRST_ACCT_OPEN_DT) <= TO_DATE('{var}','YYYY-MM-DD') - 180 ) alias_q"""

        reader = get_oracle_reader(self.spark)
        df = reader.option("dbtable", query).load()
        return df

    def customer_account_oracle(self):

        query = """( SELECT CUST_KEY,
                        CUST_SEQ,
                        AR_ID,
                        ACCT_HOLDER_IND,
                        PRIM_CUST_IND
                 FROM SYNTH_ORA.CUSTOMER_ACCOUNT
                 WHERE CUST_KEY NOT IN ('0000000000000', '2222222222222')
                 AND ACCT_HOLDER_IND = 'Y' ) alias_q"""

        reader = get_oracle_reader(self.spark)
        df = reader.option("dbtable", query).load()
        return df

    def account_oracle(self):

        query = """( SELECT AR_ID,
                        TRUNC(CLOSE_DT) AS CLOSE_DT,
                        CLOSED_IND,
                        PRODUCT_CD,
                        BUSINESS_SEGMENT_CD,
                        TRUNC(OPEN_DT) AS OPEN_DT,
                        CLOSED_TO_POST_TYPE_CD
                 FROM SYNTH_ORA.ACCOUNT ) alias_q"""

        reader = get_oracle_reader(self.spark)
        df = reader.option("dbtable", query).load()
        return df

    def product_oracle(self):

        query = """( SELECT PRODUCT_CD,
                        CORE_PRODUCT_CLASS_DESC,
                        CURRENT_PRODUCT_IND
                 FROM SYNTH_ORA.PRODUCT_HIER ) alias_q"""

        reader = get_oracle_reader(self.spark)
        df = reader.option("dbtable", query).load()
        return df

    # ------------------------------------------------------------------------------------------------------
    # mainframe reference snapshots (partitioned by ods_business_dt)
    # ------------------------------------------------------------------------------------------------------
    def customer_retail_nonretail(self, d1, d2):
        """Retail and non-retail customer reference snapshots renamed to common names and stacked.

        Args:
            d1 (str): ods_business_dt of ref_retail_cust_h
            d2 (str): ods_business_dt of ref_nonretail_cust_h

        Returns:
            DataFrame: tax_id, cust_number, unq_id_in_src_sys, city, alpha, accum, tiebrkr, business_dt
        """
        df = self.spark.sql(f"""
            select rr_tax_id as tax_id,
                   trim(rr_cust_no) as cust_number,
                   unq_id_in_src_sys,
                   rr_city as city,
                   rr_alpha as alpha,
                   rr_accum as accum,
                   rr_tiebrkr as tiebrkr,
                   ods_business_dt as business_dt
            from synth_raw_ref.ref_retail_cust_h
            where ods_business_dt = '{d1}'
            union all
            select rn_tax_id as tax_id,
                   trim(rn_cust_no) as cust_number,
                   unq_id_in_src_sys,
                   rn_city as city,
                   rn_alpha as alpha,
                   rn_accum as accum,
                   rn_tiebrkr as tiebrkr,
                   ods_business_dt as business_dt
            from synth_raw_ref.ref_nonretail_cust_h
            where ods_business_dt = '{d2}'
        """)

        return df

    def customer_account_rf(self, d2):

        # relationship numbers 28, 51, 63, 71, 80 are trustee / custodial links, not owners
        df = self.spark.sql(f"""
            select unq_id_in_src_sys,
                   rb_prodcode,
                   rb_acct,
                   rb_prim_flag,
                   rb_rel_nbr,
                   rb_alpha,
                   rb_accum,
                   rb_tiebrkr
            from synth_raw_ref.ref_acct_bridge_h
            where ods_business_dt == '{d2}'
            and rb_rel_nbr not in ('28','51','63','71','80')
        """)

        return df

    def account_rf(self, d3, var):

        # ar_unq_id_in_src_sys is encrypted here (decrypted in features.cust_account_no, distinct ids only)
        df = self.spark.sql(f"""
            select ra_acct,
                   ra_prodcode,
                   ar_unq_id_in_src_sys,
                   ods_business_dt
            from synth_raw_ref.ref_acct_h
            where ods_business_dt == '{d3}'
            and (ra_dt_closed is null or to_date(ra_dt_closed) > '{var}')
            and ra_type == 'B'
        """)

        return df

    # ------------------------------------------------------------------------------------------------------
    # contact centre
    # ------------------------------------------------------------------------------------------------------
    def cc_callcount(self, start, end):
        """Function reads the CC tables from synth_raw_cc and returns one row per customer and call day.

        Args:
            start (str): first day of the window (tw_mon[6])
            end (str): last day of the window (tw_mon[11])

        Returns:
            DataFrame: cust_key, calleddate
        """
        df = self.spark.sql(f"""
            select cust_key,
                   to_date(updatedon) as calleddate
            from synth_raw_cc.call_master_h
            where updatedon >= '{start}'
            and updatedon < date_add('{end}', 1)
            group by cust_key, to_date(updatedon)
        """)

        return df

    # first version counted every call (not call days) over six months: start = tw_mon[0], end = tw_mon[11]
    # def cc_callcount(self, start, end):
    #     df = self.spark.sql(f"""
    #         select cust_key,
    #                updatedon as calleddate
    #         from synth_raw_cc.call_master_h
    #         where updatedon >= '{start}'
    #         and updatedon <= '{end}'
    #     """)
    #     return df

    def cc_last_callreason_q1(self, start, end):

        df = self.spark.sql(f"""
            select cust_key,
                   cast(updatedon as string) as updatedon,
                   max(id) as id
            from synth_raw_cc.call_master_h
            where updatedon >= '{start}'
            and updatedon < date_add('{end}', 1)
            group by cust_key, updatedon
        """)

        return df

    def cc_last_callreason_q2(self, start, end):

        df = self.spark.sql(f"""
            select r.callmasterid,
                   r.callcategory,
                   r.callreason
            from synth_raw_cc.call_reason_h r
            inner join synth_feat.call_reason_lookup l
            on r.callreason = l.description
            where r.updatedon >= '{start}'
            and r.updatedon < date_add('{end}', 1)
        """)

        return df

    # old version, call reason without the lookup (the lookup removes free-text reasons)
    # def cc_last_callreason_q2(self, start, end):
    #     df = self.spark.sql(f"""
    #         select callmasterid, callcategory, callreason
    #         from synth_raw_cc.call_reason_h
    #         where updatedon >= '{start}' and updatedon < date_add('{end}', 1)
    #     """)
    #     return df

    # ------------------------------------------------------------------------------------------------------
    # deposits / savings / time deposits / loans
    # ------------------------------------------------------------------------------------------------------
    def dep_sav_tm_cols(self, param, var, col1, col2):
        """Builds the select list for the master files.

        The source columns are named by CALENDAR month (dpm_balavg_1 = January). The alias re-indexes them by
        position starting at the snapshot month: ls_dpm_balavg_1 is the snapshot month, ls_dpm_balavg_2 the
        next calendar month, wrapping from 12 to 1.

        Args:
            param (str): 'd' demand / savings, 'i' time deposits, 'out_' loans
            var (str): ods_business_dt of the snapshot that is read
            col1 (str): source column prefix ("dpm", "tdm", "out_prn_bal")
            col2 (list): monthly column stems (["balavg", "ody", "nsfretcky", "nsfy"]) or [""] for loans

        Returns:
            list: select expressions
        """
        snapshot_month = int(str(var)[5:7])
        cols = []

        if param == "d":
            static = ["mtype", "unq_id_in_src_sys", "account", "balcur", "nsfitems", "nsfretck", "odcount"]
            for c in static:
                if c == "unq_id_in_src_sys":
                    cols.append(c)
                else:
                    cols.append(col1 + "_" + c + " as dpm_" + c)
            for col in col2:
                month = snapshot_month
                for x in range(1, 13):
                    cols.append(col1 + "_" + col + "_" + str(month) + " as ls_dpm_" + col + "_" + str(x))
                    month += 1
                    if month > 12:
                        month = 1

        elif param == "i":
            # time deposits: only balcur and balavg are meaningful; nsf / od counters do not exist on the file
            static = ["mtype", "unq_id_in_src_sys", "account", "balcur"]
            for c in static:
                if c == "unq_id_in_src_sys":
                    cols.append(c)
                else:
                    cols.append(col1 + "_" + c + " as tdm_" + c)
            cols.append("0 as tdm_nsfitems")
            cols.append("0 as tdm_nsfretck")
            cols.append("0 as tdm_odcount")
            for col in col2:
                month = snapshot_month
                for x in range(1, 13):
                    if col == "balavg":
                        # the TD file is one month behind the DD/SV files
                        prev = month - 1 if month != 1 else 12
                        cols.append(col1 + "_" + col + "_" + str(prev) + " as ls_tdm_" + col + "_" + str(x))
                    else:
                        cols.append("0 as ls_tdm_" + col + "_" + str(x))
                    month += 1
                    if month > 12:
                        month = 1

        elif param == "out_":
            month = snapshot_month
            for x in range(1, 13):
                cols.append(col1 + "_" + str(month) + "_ixr as ls_out_prn_bal_" + str(x))
                month += 1
                if month > 12:
                    month = 1

        return cols

    def deposit_savings_balance(self, d0, d1, d2):
        """Function reads the CC tables from the deposit master files and stacks them.

        UNION ALL is positional, so the final column names are the ones of the first (demand) branch.

        Args:
            d0 (str): ods_business_dt of dp_master_h
            d1 (str): ods_business_dt of sv_master_h
            d2 (str): ods_business_dt of td_master_h

        Returns:
            DataFrame
        """
        stems = ["balavg", "ody", "nsfretcky", "nsfy"]
        dd_cols = self.dep_sav_tm_cols("d", d0, "dpm", stems)
        sv_cols = self.dep_sav_tm_cols("d", d1, "dpm", stems)
        td_cols = self.dep_sav_tm_cols("i", d2, "tdm", stems)

        query = f"""
            select {", ".join(dd_cols)}
            from synth_raw_dep.dp_master_h
            where ods_business_dt = '{d0}'
            union all
            select {", ".join(sv_cols)}
            from synth_raw_dep.sv_master_h
            where ods_business_dt = '{d1}'
            union all
            select {", ".join(td_cols)}
            from synth_raw_tm.td_master_h
            where ods_business_dt = '{d2}'
        """
        df = self.spark.sql(query)

        return df

    # first version, hard-coded for a January snapshot (before dep_sav_tm_cols existed)
    # def deposit_savings_balance(self, d0, d1, d2):
    #     df = self.spark.sql(f"""
    #         select dpm_mtype, unq_id_in_src_sys, dpm_account, dpm_balcur, dpm_nsfitems, dpm_nsfretck, dpm_odcount,
    #                dpm_balavg_1 as ls_dpm_balavg_1, dpm_balavg_2 as ls_dpm_balavg_2, dpm_balavg_3 as ls_dpm_balavg_3, dpm_balavg_4 as ls_dpm_balavg_4, dpm_balavg_5 as ls_dpm_balavg_5, dpm_balavg_6 as ls_dpm_balavg_6,
    #                dpm_balavg_7 as ls_dpm_balavg_7, dpm_balavg_8 as ls_dpm_balavg_8, dpm_balavg_9 as ls_dpm_balavg_9, dpm_balavg_10 as ls_dpm_balavg_10, dpm_balavg_11 as ls_dpm_balavg_11, dpm_balavg_12 as ls_dpm_balavg_12,
    #                dpm_ody_1 as ls_dpm_ody_1, dpm_ody_2 as ls_dpm_ody_2, dpm_ody_3 as ls_dpm_ody_3, dpm_ody_4 as ls_dpm_ody_4, dpm_ody_5 as ls_dpm_ody_5, dpm_ody_6 as ls_dpm_ody_6,
    #                dpm_ody_7 as ls_dpm_ody_7, dpm_ody_8 as ls_dpm_ody_8, dpm_ody_9 as ls_dpm_ody_9, dpm_ody_10 as ls_dpm_ody_10, dpm_ody_11 as ls_dpm_ody_11, dpm_ody_12 as ls_dpm_ody_12,
    #                dpm_nsfretcky_1 as ls_dpm_nsfretcky_1, dpm_nsfretcky_2 as ls_dpm_nsfretcky_2, dpm_nsfretcky_3 as ls_dpm_nsfretcky_3, dpm_nsfretcky_4 as ls_dpm_nsfretcky_4, dpm_nsfretcky_5 as ls_dpm_nsfretcky_5, dpm_nsfretcky_6 as ls_dpm_nsfretcky_6,
    #                dpm_nsfretcky_7 as ls_dpm_nsfretcky_7, dpm_nsfretcky_8 as ls_dpm_nsfretcky_8, dpm_nsfretcky_9 as ls_dpm_nsfretcky_9, dpm_nsfretcky_10 as ls_dpm_nsfretcky_10, dpm_nsfretcky_11 as ls_dpm_nsfretcky_11, dpm_nsfretcky_12 as ls_dpm_nsfretcky_12,
    #                dpm_nsfy_1 as ls_dpm_nsfy_1, dpm_nsfy_2 as ls_dpm_nsfy_2, dpm_nsfy_3 as ls_dpm_nsfy_3, dpm_nsfy_4 as ls_dpm_nsfy_4, dpm_nsfy_5 as ls_dpm_nsfy_5, dpm_nsfy_6 as ls_dpm_nsfy_6,
    #                dpm_nsfy_7 as ls_dpm_nsfy_7, dpm_nsfy_8 as ls_dpm_nsfy_8, dpm_nsfy_9 as ls_dpm_nsfy_9, dpm_nsfy_10 as ls_dpm_nsfy_10, dpm_nsfy_11 as ls_dpm_nsfy_11, dpm_nsfy_12 as ls_dpm_nsfy_12
    #         from synth_raw_dep.dp_master_h where ods_business_dt = '{d0}'
    #         union all
    #         select dpm_mtype, unq_id_in_src_sys, dpm_account, dpm_balcur, dpm_nsfitems, dpm_nsfretck, dpm_odcount,
    #                ... same 48 columns ...
    #         from synth_raw_dep.sv_master_h where ods_business_dt = '{d1}'
    #         union all
    #         select tdm_mtype, unq_id_in_src_sys, tdm_account, tdm_balcur, 0, 0, 0,
    #                tdm_balavg_1, tdm_balavg_2, tdm_balavg_3, tdm_balavg_4, tdm_balavg_5, tdm_balavg_6,
    #                tdm_balavg_7, tdm_balavg_8, tdm_balavg_9, tdm_balavg_10, tdm_balavg_11, tdm_balavg_12,
    #                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    #                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    #                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
    #         from synth_raw_tm.td_master_h where ods_business_dt = '{d2}'
    #     """)
    #     return df

    def loan_balance(self, d):
        """Function reads the CC tables from synth_raw_ln.loan_master_h.

        Args:
            d (str): ods_business_dt of loan_master_h

        Returns:
            DataFrame: unq_id_in_src_sys is still encrypted
        """
        out_cols = self.dep_sav_tm_cols("out_", d, "out_prn_bal", [""])

        df = self.spark.sql(f"""
            select ods_business_dt,
                   unq_id_in_src_sys,
                   cur_ln_bal_ixr as curr_bal_ln,
                   {", ".join(out_cols)}
            from synth_raw_ln.loan_master_h
            where ods_business_dt = '{d}'
        """)

        return df


    # old version: decrypted inside the query with the hive udf (very slow, every row is decrypted)
    # def loan_balance(self, d):
    #     df = self.spark.sql(f"""
    #         select ods_business_dt,
    #                default.decrypt(unq_id_in_src_sys) as unq_id_in_src_sys,
    #                cur_ln_bal_ixr as curr_bal_ln,
    #                out_prn_bal_1_ixr, out_prn_bal_2_ixr, out_prn_bal_3_ixr, out_prn_bal_4_ixr,
    #                out_prn_bal_5_ixr, out_prn_bal_6_ixr, out_prn_bal_7_ixr, out_prn_bal_8_ixr,
    #                out_prn_bal_9_ixr, out_prn_bal_10_ixr, out_prn_bal_11_ixr, out_prn_bal_12_ixr
    #         from synth_raw_ln.loan_master_h
    #         where ods_business_dt = '{d}'
    #     """)
    #     return df

    # ------------------------------------------------------------------------------------------------------
    # digital
    # ------------------------------------------------------------------------------------------------------
    def digital_activity(self, d):

        df = self.spark.sql(f"""
            select *
            from synth_raw_dig.digital_daily_h
            where ods_business_dt = '{d}'
        """)

        # dig_lst_dt_* arrive as timestamps
        df = changedt(df, "timestamp")

        return df


    # old version with the column list spelled out (select * + changedt replaced it)
    # def digital_activity(self, d):
    #     df = self.spark.sql(f"""
    #         select dig_relt_tin,
    #                dig_relt_tb,
    #                dig_mth_cnt_logins_olb,
    #                dig_mth_cnt_logins_mob,
    #                dig_mth_cnt_pymts_olb,
    #                dig_mth_cnt_pymts_mob,
    #                dig_mth_cnt_tfrs_olb,
    #                dig_mth_cnt_tfrs_mob,
    #                dig_mth_cnt_zashpay_tfrs,
    #                dig_mth_cnt_wu_tfrs,
    #                dig_mth_cnt_wu_pymts,
    #                dig_mth_amt_pymts_olb,
    #                dig_mth_amt_pymts_mob,
    #                dig_mth_amt_tfrs_olb,
    #                dig_mth_amt_tfrs_mob,
    #                dig_mth_amt_zashpay_tfrs,
    #                dig_mth_amt_wu_tfrs,
    #                dig_mth_amt_wu_pymts,
    #                dig_mth30_cnt_logins_olb,
    #                dig_mth30_cnt_logins_mob,
    #                dig_mth30_cnt_pymts_olb,
    #                dig_mth30_cnt_pymts_mob,
    #                dig_mth30_cnt_tfrs_olb,
    #                dig_mth30_cnt_tfrs_mob,
    #                dig_mth30_cnt_zashpay_tfrs,
    #                dig_mth30_cnt_wu_tfrs,
    #                dig_mth30_cnt_wu_pymts,
    #                dig_mth30_amt_pymts_olb,
    #                dig_mth30_amt_pymts_mob,
    #                dig_mth30_amt_tfrs_olb,
    #                dig_mth30_amt_tfrs_mob,
    #                dig_mth30_amt_zashpay_tfrs,
    #                dig_mth30_amt_wu_tfrs,
    #                dig_mth30_amt_wu_pymts,
    #                to_date(dig_lst_dt_login_olb) as dig_lst_dt_login_olb,
    #                to_date(dig_lst_dt_login_mob) as dig_lst_dt_login_mob,
    #                to_date(dig_lst_dt_pymt_olb) as dig_lst_dt_pymt_olb,
    #                to_date(dig_lst_dt_pymt_mob) as dig_lst_dt_pymt_mob,
    #                to_date(dig_lst_dt_trfr_olb) as dig_lst_dt_trfr_olb,
    #                to_date(dig_lst_dt_trfr_mob) as dig_lst_dt_trfr_mob,
    #                to_date(dig_lst_dt_pfm) as dig_lst_dt_pfm,
    #                ods_business_dt
    #         from synth_raw_dig.digital_daily_h
    #         where ods_business_dt = '{d}'
    #     """)
    #     return df

    # ------------------------------------------------------------------------------------------------------
    # deposit transactions (synth_feat.deposit_txn, ~48 billion rows / ~1 TB)
    # ------------------------------------------------------------------------------------------------------
    def deposit_trans(self, start, end, df1):
        """One month of deposit transactions for the accounts in df1 (old per-month version, one scan per call).

        Kept because the commented-out 6-scan builder in features.py still calls it.
        """
        df1.select("ar_unq_id_in_src_sys").distinct().createOrReplaceTempView("_acct_ids")

        sums = []
        for kind in TRANS_KINDS:
            for ch in TRANS_CHANNELS:
                sums.append("sum(" + ch + "_" + kind + ") as " + ch + "_" + kind)

        df = self.spark.sql(f"""
            select unq_id_in_src_sys,
                   sum(ods_tramt) as ods_tramt,
                   sum(ods_trcnt) as ods_trcnt,
                   sum(card_purchase_debit + pin_purchase_debit) as card_pin_debit,
                   sum(card_credit) as card_credit,
                   sum(card_purchase_debit_count + pin_purchase_debit_count) as card_pin_debit_count,
                   sum(card_credit_count) as card_credit_count,
                   {", ".join(sums)}
            from synth_feat.deposit_txn
            where ods_trdatetime >= '{start}'
            and ods_trdatetime < date_add('{end}', 1)
            and unq_id_in_src_sys in (select ar_unq_id_in_src_sys from _acct_ids)
            group by unq_id_in_src_sys
        """)

        return df

    def deposit_trans_full_range(self, tw_mon, df1):
        """All six months of deposit transactions in ONE scan.

        deposit_txn is the largest table the model reads (~48 billion rows, ~1 TB), so instead of six scans
        (one per month, see the commented-out builder in features.py) every row is bucketed into its month with a
        CASE expression and summed once. The account list is pushed into the scan through the _acct_ids view.

        Args:
            tw_mon (list): the 12 month boundaries from monthsix (index 0 = first day of the oldest month)
            df1 (DataFrame): account level population (cust_key, ar_unq_id_in_src_sys, ra_prodcode)

        Returns:
            DataFrame: unq_id_in_src_sys, _period (0 = oldest month ... 5 = most recent), 38 sums
        """
        t0 = time.time()

        # distinct ids only; the view is re-registered on every call (same name as deposit_trans)
        df1.select("ar_unq_id_in_src_sys").distinct().createOrReplaceTempView("_acct_ids")

        case_parts = []
        for i, (s, e) in enumerate([(0, 1), (2, 3), (4, 5), (6, 7), (8, 9), (10, 11)]):
            case_parts.append(
                f"WHEN ods_trdatetime >= '{tw_mon[s]}' AND ods_trdatetime < date_add('{tw_mon[e]}',1) THEN {i}")
        case_expr = "CASE " + " ".join(case_parts) + " END"

        sums = []
        for kind in TRANS_KINDS:
            for ch in TRANS_CHANNELS:
                sums.append("sum(" + ch + "_" + kind + ") as " + ch + "_" + kind)

        # TODO: deposit_txn is partitioned by txn_month; add it to the where clause so the scan is pruned
        query = f"""
            select unq_id_in_src_sys,
                   {case_expr} as _period,
                   sum(ods_tramt) as ods_tramt,
                   sum(ods_trcnt) as ods_trcnt,
                   sum(card_purchase_debit + pin_purchase_debit) as card_pin_debit,
                   sum(card_credit) as card_credit,
                   sum(card_purchase_debit_count + pin_purchase_debit_count) as card_pin_debit_count,
                   sum(card_credit_count) as card_credit_count,
                   {", ".join(sums)}
            from synth_feat.deposit_txn
            where ods_trdatetime >= '{tw_mon[0]}'
            and ods_trdatetime < date_add('{tw_mon[11]}',1)
            and unq_id_in_src_sys IN (select ar_unq_id_in_src_sys from _acct_ids)
            group by unq_id_in_src_sys, {case_expr}
        """
        print(query)
        df = self.spark.sql(query)

        self.logger.info("deposit_trans_full_range query built in", time.time() - t0)

        return df

    # ------------------------------------------------------------------------------------------------------
    # merchant / segments
    # ------------------------------------------------------------------------------------------------------
    def merchant_services(self, var):

        df = self.spark.sql(f"""
            select tax_id,
                   date_open as mer_date_open,
                   last_deposit_date as mer_last_deposit_date,
                   current_ind as mer_current_ind
            from synth_core.merchant_services
            where to_date(date_open) < to_date('{var}')
        """)

        return df

    # old version: only current merchant relationships, broke the history for closed merchant accounts
    # def merchant_services(self, var):
    #     df = self.spark.sql(f"""
    #         select tax_id,
    #                date_open as mer_date_open,
    #                last_deposit_date as mer_last_deposit_date,
    #                current_ind as mer_current_ind
    #         from synth_core.merchant_services
    #         where current_ind = 'Y'
    #     """)
    #     return df

    # def segment_code(self):
    #     df = self.spark.sql("""
    #         select t.cust_seq, t.cust_key, t1.lifestage, t1.affluence, t.spending_velocity, t.segment_ne
    #         from synth_core.customer_demograph t, synth_core.segment_codes t1
    #         where t.segment_ne = t1.segment_code
    #     """)
    #     return df

    def segment_code(self):
        """psycle-style segment lookup for every customer (lifestage, affluence, spending velocity)."""
        key = "segment_code"
        if key in self._cache:
            return self._cached(key)

        df = self.spark.sql(f"""
            select t.cust_seq,
                   t.cust_key,
                   t1.lifestage,
                   t1.affluence,
                   t.spending_velocity
            from synth_core.customer_demograph t
            left join synth_core.segment_codes t1
            on t.segment_ne = t1.segment_code
            where t.cust_key not in {self.ignore_keys}
        """)

        self._cache[key] = df
        return df

    # ------------------------------------------------------------------------------------------------------
    # monthly snapshot (Kudu)
    # ------------------------------------------------------------------------------------------------------
    def customer_snapshot(self, var):
        """Customer monthly snapshot from Kudu for the last day of the month before last.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: 29 flag columns, cust_type, lifestyle_segment, value_segment, income, orig_cust_key,
                       orig_cust_seq, cust_tiebreaker
        """
        tw_mon = list(monthsix(var, "none").keys())
        print(tw_mon[9])

        df = self.spark.read.format("org.apache.kudu.spark.kudu") \
            .option("kudu.master", KUDU_MASTERS) \
            .option("kudu.table", KUDU_SNAPSHOT_TABLE) \
            .load()

        # business_dt is a timestamp string in Kudu ("yyyy-MM-dd 00:00:00.0")
        df = df.filter(F.col("business_dt") == str(tw_mon[9]) + " 00:00:00.0")

        cols = [c for c in df.columns if "ind" in c]
        cols = cols + ["cust_type", "lifestyle_segment", "value_segment", "income", "orig_cust_key", "orig_cust_seq",
                       "cust_tiebreaker"]
        df = df.select(cols)

        return df

    # old Hive copy of the snapshot (stopped refreshing when the table moved to Kudu)
    # def customer_snapshot(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df = self.spark.sql(f"""
    #         select * from synth_core.customer_monthly_snapshot_hist
    #         where business_dt = '{tw_mon[9]} 00:00:00.0'
    #     """)
    #     cols = [c for c in df.columns if "ind" in c]
    #     return df.select(cols + ["cust_type", "lifestyle_segment", "value_segment", "income",
    #                              "orig_cust_key", "orig_cust_seq", "cust_tiebreaker"])

    # ------------------------------------------------------------------------------------------------------
    # revenue (synth_core.account_fact_profit, ~31 billion rows)
    # ------------------------------------------------------------------------------------------------------
    def account_profit_revenue(self, dates):
        """Month-end revenue per account for the given dates.

        account_fact_profit holds ~31 billion rows (every account, every month-end, ~30 amount columns), so the
        date list goes into the where clause and only three columns are selected.

        Args:
            dates (list): month-end dates (10 for training, the first 6 for scoring)

        Returns:
            DataFrame: ar_id, business_date, revenue_amount
        """
        date_list = ", ".join(["'" + str(d) + "'" for d in dates])

        df = self.spark.sql(f"""
            select ar_id,
                   to_date(business_date) as business_date,
                   revenue_amount
            from synth_core.account_fact_profit
            where to_date(business_date) in ({date_list})
        """)

        return df

    def account_revenue(self, dates):
        """Same as account_profit_revenue but from the Hive copy loaded by account_profit_revenue_loadk."""
        date_list = ", ".join(["'" + str(d) + "'" for d in dates])

        df = self.spark.sql(f"""
            select ar_id,
                   to_date(business_date) as business_date,
                   revenue_amount
            from synth_feat.account_revenue
            where business_date in ({date_list})
        """)

        return df

    def account_profit_revenue_oracle(self, dates):
        """Oracle twin of account_profit_revenue (straight from synth_mdm.account_fact_profit, no Hive copy).

        Args:
            dates (list): month-end dates

        Returns:
            DataFrame: ar_id, business_date, revenue_amount (lower case names)
        """
        date_list = ", ".join(["TO_DATE('" + str(d) + "','YYYY-MM-DD')" for d in dates])
        query = f"""( SELECT AR_ID,
                         TRUNC(BUSINESS_DATE) AS BUSINESS_DATE,
                         REVENUE_AMOUNT
                  FROM SYNTH_MDM.ACCOUNT_FACT_PROFIT
                  WHERE TRUNC(BUSINESS_DATE) IN ({date_list}) ) alias_q"""

        reader = get_oracle_reader(self.spark)
        df = reader.option("url", "jdbc:oracle:thin:@//" + MDM_ORACLE_HOST).option("dbtable", query).load()
        df = to_lowercase_cols(df)

        return df

    def account_profit_revenue_loadk(self, dates):
        """Loads month-end revenue from the Oracle MDM source into synth_feat.account_revenue.

        Args:
            dates (list): business dates (yyyy-mm-dd) to load

        Returns:
            None
        """
        jdbc_url = "jdbc:oracle:thin:" + MDM_USER + "/" + MDM_PASSWORD + "@//" + MDM_ORACLE_HOST

        amount_cols = ",\n                   ".join([c.upper() for c in REVENUE_AMOUNT_COLS])
        min_date = min(dates)
        query = f"""( SELECT AR_ID,
                   TO_CHAR(BUSINESS_DATE,'YYYY-MM-DD') AS BUSINESS_DATE,
                   {amount_cols}
            FROM SYNTH_MDM.ACCOUNT_FACT_PROFIT
            WHERE TRUNC(BUSINESS_DATE) >= TO_DATE('{min_date}','YYYY-MM-DD') ) alias_q"""

        df = self.spark.read.format("jdbc") \
            .option("url", jdbc_url) \
            .option("driver", "oracle.jdbc.OracleDriver") \
            .option("dbtable", query) \
            .option("fetchsize", "50000") \
            .load()

        df = df.filter(F.col("BUSINESS_DATE").isin(dates))

        df = changecase(df)

        print("loading " + str(len(dates)) + " dates into synth_feat.account_revenue")
        df.write.partitionBy("business_date").mode("append").format("hive").saveAsTable("synth_feat.account_revenue")

        return None


if __name__ == "__main__":
    p = preprocess()
    p.customer("2025-01-01").show(5)
    print(p.dep_sav_tm_cols("d", "2025-01-01", "dpm", ["balavg"]))
