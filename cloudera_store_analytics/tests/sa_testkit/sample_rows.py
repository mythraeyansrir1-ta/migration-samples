"""
Canonical sample rows shared by the unit and integration tests.

The rows describe two business days, Sunday 2024-01-14 and Monday 2024-01-15 (the standard
run date: FY2023 P12, fiscal week 51), and are consistent across tables: every store,
SKU, loyalty id and promotion referenced by a transaction exists in the dimension rows,
amounts add up the way the pipeline computes them, and the raw (string) rows are the
landing representation of the stage rows.

Cast
----
* stores S0101-S0104, S0109 (Canadian, CAD), S0112 (opened 2023-09-10, not comparable) and
  the online fulfilment DC S0900 - the same records as hdfs_download/reference/
  store_master_extract_20240115.csv; ``store_sk`` is the position in that extract
* 12 products, one or two per department; SKU0000124 has an SCD2 history (price drop on
  2023-11-26)
* 9 loyalty members; L000100608 changed tier SILVER -> GOLD on 2023-11-20 (two versions),
  L000100710 was soft-deleted on 2024-01-10; ``stg_customer_cdc`` carries the CDC records of
  2024-01-15 (an opt-in change, an out-of-order update, a delete and a new member)
* 3 promotions: PRM240121 (20% off, chain-wide), PRM240122 ($10 off, supplier funded),
  PRM240123 (BOGO 50%)
* 13 POS transactions (SALE, RETURN, VOID; one CAD sale and return; one late arrival -
  business date 2024-01-14 delivered in the 2024-01-15 file; one register re-send),
  3 e-commerce orders (WEB, APP, one cancelled), 29 click events in 5 visitors
  (a session over midnight, a 49 minute gap, a crawler), loyalty events, inventory
  snapshots for both days, shipments, price changes, returns and FX rates

Amount rules (same as common.business_rules): ``ext_price = qty * unit_price``; a
receipt-level coupon is allocated over the lines pro rata (BR-03); tax is computed per line
on the net amount at the region rate, Canadian stores use the HST rate ``CA`` and FOOD /
EXEMPT / RX are zero rated (BR-02); ``discount_amt`` on the header is line discounts plus
the coupon and ``total_amt = subtotal_amt - discount_amt + tax_amt``.  Returns carry negative
quantities and amounts.  Fact amounts are in the transaction currency; ``unit_cost`` /
``cost_amt`` are converted into it with the day's CAD rate, ``net_amt_usd`` back to USD.

Every accessor returns new objects, so tests can modify the rows freely.
"""
import copy
import datetime
import hashlib
import json
import uuid
from collections import OrderedDict
from decimal import Decimal, ROUND_CEILING, ROUND_HALF_UP

from store_analytics.common.table_registry import Tables

dt = datetime.datetime

RUN_DATE = datetime.date(2024, 1, 15)
PRIOR_DATE = datetime.date(2024, 1, 14)
SAMPLE_DATES = (PRIOR_DATE, RUN_DATE)
UNKNOWN_SK = -1
HIGH_TS = dt(9999, 12, 31, 23, 59, 59)

#: dimensions as published by the run of 2024-01-14 (before the 2024-01-15 CDC is applied)
DIM_LOAD_TS = dt(2024, 1, 15, 2, 45, 0)
#: the 2024-01-15 core run, which also rewrote 2024-01-14 for the late arriving receipt
FACT_LOAD_TS = dt(2024, 1, 16, 3, 5, 0)
EXTRACT_TS = dt(2024, 1, 16, 0, 30, 0)

CENT = Decimal("0.01")
_QTY4 = Decimal("0.0001")
_RATE8 = Decimal("0.00000001")
_ID_NAMESPACE = uuid.UUID("6f1c2a3e-58d4-4c1b-9a8e-3d2f7b6c5a41")

REGION_NAMES = {"R01": "Harbor", "R02": "Prairie", "R03": "Summit", "R04": "Coastal", "ONL": "Online"}
TAX_RATES = {"default": Decimal("0.0725"), "R01": Decimal("0.0650"), "R02": Decimal("0.0700"),
             "R03": Decimal("0.0825"), "R04": Decimal("0.0600"), "CA": Decimal("0.1300")}
ZERO_RATED_TAX_CODES = ("FOOD", "EXEMPT", "RX")
LOYALTY_EARN_RATES = {"BASIC": Decimal("1.00"), "SILVER": Decimal("1.25"), "GOLD": Decimal("1.50"),
                      "PLATINUM": Decimal("2.00")}
NON_COMPARABLE_STORES = ("S0112",)

# -------------------------------------------------------------------------------------------
# reference data
# -------------------------------------------------------------------------------------------
_STORES = (
    # store_sk, store_id, name, format, region, district, line1, city, state, postal, country,
    # latitude, longitude, open_date, sq_footage, manager, timezone, currency
    (1, "S0101", "SynthMart Port Alder Hyper", "HYPER", "R01", "DS101", "100 Example Way", "Port Alder", "WA",
     "10010", "US", 47.21, -122.41, datetime.date(2009, 3, 1), 180000, "E900100", "America/Los_Angeles", "USD"),
    (2, "S0102", "SynthMart Bayview Heights Super", "SUPER", "R01", "DS102", "117 Example Way", "Bayview Heights",
     "WA", "10047", "US", 47.62, -122.18, datetime.date(2009, 9, 28), 93000, "E900101", "America/Los_Angeles", "USD"),
    (3, "S0103", "SynthMart Cedar Hollow Super", "SUPER", "R01", "DS103", "134 Example Way", "Cedar Hollow", "OR",
     "10084", "US", 45.48, -122.77, datetime.date(2010, 4, 27), 94000, "E900102", "America/Los_Angeles", "USD"),
    (4, "S0104", "SynthMart North Prairie Express", "EXPRESS", "R02", "DS201", "151 Example Way", "North Prairie",
     "MN", "10121", "US", 44.98, -93.41, datetime.date(2010, 11, 24), 27000, "E900103", "America/Chicago", "USD"),
    (9, "S0109", "SynthMart Seabright Hyper", "HYPER", "R04", "DS403", "236 Example Way", "Seabright", "BC",
     "V8A 1B3", "CA", 49.25, -123.1, datetime.date(2013, 10, 14), 188000, "E900108", "America/Vancouver", "CAD"),
    (12, "S0112", "SynthMart Ironwood Express", "EXPRESS", "R03", "DS303", "287 Example Way", "Ironwood", "NM",
     "10417", "US", 35.08, -106.65, datetime.date(2023, 9, 10), 35000, "E900111", "America/Denver", "USD"),
    (13, "S0900", "SynthMart Online Fulfilment DC", "ONLINE_DC", "ONL", "DS900", "900 Fulfilment Parkway",
     "Willow Bend", "IA", "52240", "US", 41.63, -91.5, datetime.date(2016, 5, 2), 640000, "E900900",
     "America/Chicago", "USD"),
)
_STORE_KEYS = ("store_sk", "store_id", "store_name", "store_format", "region_cd", "district_cd", "line1", "city",
               "state_cd", "postal_cd", "country_cd", "latitude", "longitude", "open_date", "sq_footage",
               "manager_emp_id", "timezone", "currency_cd")

_SUPPLIERS = (
    # supplier_sk, supplier_id, name, country, lead_time_days, min_order_qty, payment_terms, rating, active
    (1, "SUP10010", "Harborline Provisions Co", "US", 3, 24, "NET30", "3.10", True),
    (2, "SUP10011", "Prairie Dairy Cooperative", "US", 5, 48, "NET45", "3.27", True),
    (3, "SUP10012", "Summit Housewares Ltd", "CA", 7, 96, "NET60", "3.44", True),
    (4, "SUP10013", "Tidewater Apparel Group", "US", 9, 144, "2/10NET30", "3.61", True),
    (5, "SUP10014", "Clearview Electronics Supply", "US", 11, 24, "NET30", "3.78", True),
    (6, "SUP10015", "Fernleaf Wellness Inc", "US", 13, 48, "NET45", "3.95", True),
    (7, "SUP10016", "Moonbeam Playthings", "CA", 3, 96, "NET60", "4.12", True),
    (8, "SUP10017", "Granite Outdoor Goods", "US", 5, 144, "2/10NET30", "4.29", True),
    (9, "SUP10018", "Cedar Hollow Bakeries", "US", 7, 24, "NET30", "4.46", False),
    (10, "SUP10019", "Lantern Health Partners", "US", 9, 48, "NET45", "4.63", True),
)

_PRODUCTS = (
    # sku_id, upc, product_name, brand, dept_cd, dept_name, category_cd, category_name, subcategory_cd,
    # subcategory_name, supplier_id, unit_cost, list_price, uom, pack_size, launch_date, private_label,
    # default tax code, attributes
    ("SKU0000101", "073000000707", "Orchard Lane Gala Apples 3lb Bag", "Orchard Lane", "D10", "GROCERY", "C1010",
     "Fresh Produce", "S101001", "Apples", "SUP10010", "2.6500", "4.99", "EA", 1, datetime.date(2019, 5, 6), False,
     "FOOD", {"organic": "false", "origin": "US"}),
    ("SKU0000104", "073000000728", "Brightfield 2% Milk 1gal", "Brightfield", "D10", "GROCERY", "C1020", "Dairy",
     "S102001", "Milk", "SUP10011", "2.4100", "3.79", "EA", 1, datetime.date(2019, 2, 11), False, "FOOD",
     {"fat_pct": "2", "refrigerated": "true"}),
    ("SKU0000107", "073000000749", "Cedar Hollow Sourdough Loaf", "Cedar Hollow Bakehouse", "D10", "GROCERY",
     "C1030", "Bakery", "S103001", "Bread", "SUP10018", "1.9500", "4.49", "EA", 1, datetime.date(2020, 8, 17),
     False, "FOOD", {"shelf_life_days": "4"}),
    ("SKU0000112", "073000000784", "Brightfield Sparkling Water 12pk", "Brightfield", "D10", "GROCERY", "C1050",
     "Beverages", "S105001", "Sparkling Water", "SUP10010", "3.1000", "5.99", "PK", 12, datetime.date(2021, 3, 1),
     False, "FOOD", {"flavor": "lime", "container": "can"}),
    ("SKU0000114", "073000000798", "Tidewater Nonstick Skillet 12in", "Tidewater", "D20", "HOME", "C2010",
     "Kitchen", "S201001", "Cookware", "SUP10012", "11.5600", "24.99", "EA", 1, datetime.date(2019, 9, 2), False,
     "STD", {"material": "aluminium", "dishwasher_safe": "false"}),
    ("SKU0000116", "073000000812", "SynthMart Select Cotton Sheet Set Queen", "SynthMart Select", "D20", "HOME",
     "C2020", "Bedding", "S202001", "Sheet Sets", "SUP10012", "18.5000", "39.99", "EA", 1,
     datetime.date(2020, 1, 20), True, "STD", {"thread_count": "300", "size": "QUEEN"}),
    ("SKU0000118", "073000000826", "Fernleaf Naturals Womens Fleece Jacket", "Fernleaf Naturals", "D30", "APPAREL",
     "C3010", "Womens", "S301001", "Outerwear", "SUP10013", "21.0000", "49.99", "EA", 1,
     datetime.date(2022, 9, 12), False, "STD", {"size_range": "XS-XL", "color": "spruce"}),
    ("SKU0000124", "073000000868", "Clearview Audio Wireless Earbuds", "Clearview Audio", "D40", "ELECTRONICS",
     "C4010", "Audio", "S401001", "Earbuds", "SUP10014", "34.0000", "79.99", "EA", 1, datetime.date(2023, 3, 6),
     False, "STD", {"battery_hours": "28", "warranty_months": "12"}),
    ("SKU0000128", "073000000896", "Brightfield Daily Moisturizer SPF30", "Brightfield", "D50", "BEAUTY", "C5010",
     "Skincare", "S501001", "Moisturizers", "SUP10015", "6.7500", "16.99", "EA", 1, datetime.date(2021, 11, 1),
     False, "STD", {"spf": "30", "skin_type": "all"}),
    ("SKU0000132", "073000000924", "Moonbeam Toys Strategy Board Game", "Moonbeam Toys", "D60", "TOYS", "C6010",
     "Games", "S601001", "Board Games", "SUP10016", "9.8000", "22.99", "EA", 1, datetime.date(2022, 10, 3), False,
     "STD", {"players": "2-6", "age_min": "10"}),
    ("SKU0000137", "073000000959", "Pinecrest Outfitters Camp Lantern LED", "Pinecrest Outfitters", "D70",
     "OUTDOOR", "C7020", "Camping", "S702001", "Lighting", "SUP10017", "8.4000", "19.99", "EA", 1,
     datetime.date(2021, 4, 19), False, "STD", {"lumens": "500", "rechargeable": "true"}),
    ("SKU0000141", "073000000987", "SynthMart Select Vitamin D3 120ct", "SynthMart Select", "D80", "PHARMACY",
     "C8020", "Vitamins", "S802001", "Vitamins & Minerals", "SUP10019", "4.2000", "11.49", "EA", 1,
     datetime.date(2020, 6, 8), True, "EXEMPT", {"dose_iu": "2000", "count": "120"}),
)
_PRODUCT_KEYS = ("sku_id", "upc", "product_name", "brand", "dept_cd", "dept_name", "category_cd", "category_name",
                 "subcategory_cd", "subcategory_name", "supplier_id", "unit_cost", "list_price", "uom", "pack_size",
                 "launch_date", "private_label_flag", "tax_code", "attributes")

#: SCD2 versions: product_sk, sku_id, overrides, effective_start_ts (None = launch), effective_end_ts (None = open)
_PRODUCT_VERSIONS = (
    (1, "SKU0000101", {}, None, None), (2, "SKU0000104", {}, None, None), (3, "SKU0000107", {}, None, None),
    (4, "SKU0000112", {}, None, None), (5, "SKU0000114", {}, None, None), (6, "SKU0000116", {}, None, None),
    (7, "SKU0000118", {}, None, None),
    (8, "SKU0000124", {"unit_cost": "36.0000", "list_price": "89.99"}, None, dt(2023, 11, 26, 5, 59, 59)),
    (9, "SKU0000128", {}, None, None), (10, "SKU0000132", {}, None, None), (11, "SKU0000137", {}, None, None),
    (12, "SKU0000141", {}, None, None),
    (13, "SKU0000124", {}, dt(2023, 11, 26, 6, 0, 0), None),
)

#: shelf prices of the Canadian store (S0109) in CAD
CAD_SHELF_PRICES = {
    "SKU0000101": "6.49", "SKU0000104": "4.99", "SKU0000107": "5.99", "SKU0000112": "7.99",
    "SKU0000114": "33.49", "SKU0000116": "53.99", "SKU0000118": "66.99", "SKU0000124": "106.99",
    "SKU0000128": "22.49", "SKU0000132": "30.99", "SKU0000137": "26.99", "SKU0000141": "15.49",
}

_CUSTOMERS = (
    # customer_ref, loyalty_id, first, last, email, phone, birth_date, gender, line1, city, region, postal,
    # country, enrollment_date, tier, marketing_opt_in, preferred_store_id
    ("CRM40021000", "L000100200", "Ava", "Testerson", "ava.testerson0@example.com", "555.0100.2000",
     datetime.date(1950, 1, 14), "F", "200 Sample Street Apt 1", "Port Alder", "R01", "10010", "US",
     datetime.date(2016, 6, 1), "BASIC", False, "S0101"),
    ("CRM40021001", "L000100217", "Noah", "Mockwell", "noah.mockwell1@example.com", "(555) 0101-1001",
     datetime.date(1951, 10, 16), "M", "203 Sample Street Apt 2", "Bayview Heights", "R01", "10047", "US",
     datetime.date(2016, 7, 24), "BASIC", False, "S0102"),
    ("CRM40021002", "L000100234", "Mia", "Exampleton", "mia.exampleton2@example.com", "(555) 0102-1002",
     datetime.date(1953, 7, 17), "X", "206 Sample Street Apt 3", "Cedar Hollow", "R01", "10084", "US",
     datetime.date(2016, 9, 15), "BASIC", True, "S0103"),
    ("CRM40021003", "L000100251", "Liam", "Seedling", "liam.seedling3@example.com", "(555) 0103-1003",
     datetime.date(1955, 4, 18), "U", "209 Sample Street Apt 4", "North Prairie", "R02", "10121", "US",
     datetime.date(2016, 11, 7), "BASIC", False, "S0104"),
    ("CRM40021008", "L000100336", "Nora", "Dataford", "nora.dataford8@example.com", "(555) 0108-1008",
     datetime.date(1964, 1, 21), "F", "224 Sample Street Apt 9", "Seabright", "R04", "V8A 1B3", "CA",
     datetime.date(2017, 7, 30), "BASIC", True, "S0109"),
    ("CRM40021012", "L000100404", "Ruby", "Exampleton", "ruby.exampleton12@example.com", "(555) 0112-1012",
     datetime.date(1971, 1, 24), "F", "236 Sample Street Apt 13", "Port Alder", "R01", "10010", "US",
     datetime.date(2018, 2, 27), "SILVER", False, "S0101"),
    ("CRM40021020", "L000100540", "Ava", "Testerson", "ava.testerson20@example.com", "(555) 0120-1020",
     datetime.date(1985, 1, 30), "F", "260 Sample Street Apt 1", "Seabright", "R04", "V8A 1B3", "CA",
     datetime.date(2019, 4, 27), "SILVER", True, "S0109"),
    ("CRM40021024", "L000100608", "Zoe", "Fixtureman", "zoe.fixtureman24@example.com", "(555) 0124-1024",
     datetime.date(1992, 2, 3), "F", "272 Sample Street Apt 5", "Port Alder", "R01", "10010", "US",
     datetime.date(2019, 11, 25), "GOLD", False, "S0101"),
    ("CRM40021030", "L000100710", "Theo", "Placeholder", "theo.placeholder30@example.com", "(555) 0130-1030",
     datetime.date(1979, 3, 3), "M", "290 Sample Street Apt 11", "Bayview Heights", "R01", "10047", "US",
     datetime.date(2018, 5, 5), "BASIC", False, "S0102"),
)
_CUSTOMER_KEYS = ("customer_ref", "loyalty_id", "first_name", "last_name", "email", "phone", "birth_date",
                  "gender_cd", "line1", "city", "region_cd", "postal_cd", "country_cd", "enrollment_date",
                  "loyalty_tier", "marketing_opt_in", "preferred_store_id")

#: customer_sk, loyalty_id, overrides, effective_start_ts (None = enrollment), effective_end_ts, is_deleted
_CUSTOMER_VERSIONS = (
    (1, "L000100200", {}, None, None, False),
    (2, "L000100217", {}, None, None, False),
    (3, "L000100234", {}, None, None, False),
    (4, "L000100251", {}, None, None, False),
    (5, "L000100336", {}, None, None, False),
    (6, "L000100404", {}, None, None, False),
    (7, "L000100540", {}, None, None, False),
    (8, "L000100608", {"loyalty_tier": "SILVER"}, None, dt(2023, 11, 20, 8, 14, 59), False),
    (9, "L000100710", {}, None, dt(2024, 1, 10, 6, 59, 59), False),
    (10, "L000100608", {}, dt(2023, 11, 20, 8, 15, 0), None, False),
    (11, "L000100710", {}, dt(2024, 1, 10, 7, 0, 0), None, True),
)

#: CDC records delivered on 2024-01-15 (customer_ref, cdc_op, cdc_ts, overrides)
_CDC_RECORDS = (
    ("CRM40021000", "U", dt(2024, 1, 15, 1, 0, 0), {}),
    ("CRM40021001", "U", dt(2024, 1, 15, 1, 1, 37), {"marketing_opt_in": True}),
    ("CRM40021003", "U", dt(2024, 1, 15, 1, 4, 51), {}),
    ("CRM40021012", "D", dt(2024, 1, 15, 1, 19, 24), {}),
    ("CRM40021026", "I", dt(2024, 1, 15, 1, 42, 2), {}),
    ("CRM40021003", "U", dt(2024, 1, 14, 22, 15, 3), {}),  # older update delivered last
)
_NEW_MEMBERS = {
    "CRM40021026": ("CRM40021026", "L000100642", "Ivy", "Demoski", "ivy.demoski26@example.com", "(555) 0126-1026",
                    datetime.date(1995, 8, 6), "X", "278 Sample Street Apt 7", "Cedar Hollow", "R01", "10084", "US",
                    datetime.date(2024, 1, 15), "GOLD", True, "S0103"),
}

_OPENING_POINTS = {"L000100200": 2150, "L000100217": 1340, "L000100234": 880, "L000100251": 410,
                   "L000100336": 1975, "L000100404": 760, "L000100540": 3320, "L000100608": 6480,
                   "L000100710": 0}

_PROMOTIONS = (
    # promo_sk, promo_id, name, type, discount_value, start, end, channels, skus, stores, funding supplier,
    # budget, terms, ingest_dt
    (1, "PRM240121", "Fresh Start Produce & Bakery 20% Off", "PCT_OFF", "20.0000", datetime.date(2024, 1, 8),
     datetime.date(2024, 1, 21), ["STORE", "WEB", "APP"], ["SKU0000101", "SKU0000107"], [], None, "15000.00",
     {"max_discount_amt": "10.00", "stackable": "false"}, "2024-01-05"),
    (2, "PRM240122", "Clearview Earbuds $10 Off", "AMT_OFF", "10.0000", datetime.date(2024, 1, 12),
     datetime.date(2024, 1, 18), ["STORE", "WEB"], ["SKU0000124"], ["S0101", "S0102", "S0900"], "SUP10014",
     "25000.00", {"limit_per_txn": "2", "funding_pct": "100"}, "2024-01-10"),
    (3, "PRM240123", "Game Night BOGO 50%", "BOGO", "50.0000", datetime.date(2024, 1, 1), datetime.date(2024, 1, 31),
     ["STORE"], ["SKU0000132"], ["S0101", "S0103", "S0112"], "SUP10016", "8000.00",
     {"buy_qty": "2", "get_pct_off": "50"}, "2023-12-28"),
)

# -------------------------------------------------------------------------------------------
# transactions
# -------------------------------------------------------------------------------------------
_POS_TXNS = (
    # txn_id, store_id, register_id, txn_ts, cashier_id, loyalty_id, txn_type, tender_type, receipt coupon,
    # ingest_dt, dup_count
    ("TS01012024011400001", "S0101", "R01", dt(2024, 1, 14, 10, 15, 32), "E100101", "L000100608", "SALE", "CREDIT",
     "0.00", "2024-01-14", 1),
    ("TS01022024011400002", "S0102", "R02", dt(2024, 1, 14, 11, 2, 10), "E100205", None, "SALE", "CASH",
     "0.00", "2024-01-15", 1),
    ("TS01032024011400003", "S0103", "R01", dt(2024, 1, 14, 15, 45, 0), "E100310", "L000100234", "SALE", "DEBIT",
     "0.00", "2024-01-14", 1),
    ("TS01092024011400004", "S0109", "R01", dt(2024, 1, 14, 17, 20, 45), "E100412", "L000100336", "SALE", "CREDIT",
     "0.00", "2024-01-14", 1),
    ("TS01042024011500051", "S0104", "R01", dt(2024, 1, 15, 8, 5, 33), "E100151", "L000100251", "SALE", "CASH",
     "0.00", "2024-01-15", 1),
    ("TS01012024011500012", "S0101", "R03", dt(2024, 1, 15, 9, 41, 7), "E100102", "L000100200", "SALE",
     "MOBILE_WALLET", "5.00", "2024-01-15", 1),
    ("TS01012024011500013", "S0101", "R03", dt(2024, 1, 15, 12, 5, 51), "E100102", "L000100608", "RETURN", "CREDIT",
     "0.00", "2024-01-15", 1),
    ("TS01022024011500021", "S0102", "R01", dt(2024, 1, 15, 13, 30, 0), "E100206", "L000100217", "SALE",
     "GIFT_CARD", "0.00", "2024-01-15", 1),
    ("TS01092024011500042", "S0109", "R02", dt(2024, 1, 15, 14, 22, 10), "E100413", "L000100336", "RETURN", "DEBIT",
     "0.00", "2024-01-15", 1),
    ("TS01032024011500031", "S0103", "R02", dt(2024, 1, 15, 16, 10, 0), "E100311", None, "VOID", "CASH",
     "0.00", "2024-01-15", 1),
    ("TS01022024011500022", "S0102", "R02", dt(2024, 1, 15, 17, 45, 0), "E100207", None, "RETURN", "STORE_CREDIT",
     "0.00", "2024-01-15", 1),
    ("TS01092024011500041", "S0109", "R02", dt(2024, 1, 15, 18, 55, 20), "E100413", "L000100540", "SALE", "DEBIT",
     "0.00", "2024-01-15", 1),
    ("TS01122024011500014", "S0112", "R04", dt(2024, 1, 15, 19, 12, 44), "E100103", None, "SALE", "CREDIT",
     "0.00", "2024-01-15", 2),
)

_POS_LINES = (
    # txn_id, line_nbr, sku_id, qty, unit_price, line_discount_amt, promo_id
    ("TS01012024011400001", 1, "SKU0000101", 2, "4.99", "2.00", "PRM240121"),
    ("TS01012024011400001", 2, "SKU0000124", 1, "79.99", "10.00", "PRM240122"),
    ("TS01012024011400001", 3, "SKU0000104", 1, "3.79", "0.00", None),
    ("TS01022024011400002", 1, "SKU0000112", 2, "5.99", "0.00", None),
    ("TS01022024011400002", 2, "SKU0000114", 1, "24.99", "0.00", None),
    ("TS01032024011400003", 1, "SKU0000132", 2, "22.99", "11.50", "PRM240123"),
    ("TS01032024011400003", 2, "SKU0000137", 1, "19.99", "0.00", None),
    ("TS01092024011400004", 1, "SKU0000118", 1, "66.99", "0.00", None),
    ("TS01092024011400004", 2, "SKU0000128", 2, "22.49", "0.00", None),
    ("TS01042024011500051", 1, "SKU0000112", 1, "5.99", "0.00", None),
    ("TS01042024011500051", 2, "SKU0000104", 1, "3.79", "0.00", None),
    ("TS01012024011500012", 1, "SKU0000107", 1, "4.49", "0.90", "PRM240121"),
    ("TS01012024011500012", 2, "SKU0000116", 1, "39.99", "0.00", None),
    ("TS01012024011500012", 3, "SKU0000141", 2, "11.49", "0.00", None),
    ("TS01012024011500013", 1, "SKU0000124", -1, "79.99", "-10.00", "PRM240122"),
    ("TS01022024011500021", 1, "SKU0000101", 1, "4.99", "1.00", "PRM240121"),
    ("TS01022024011500021", 2, "SKU0000104", 2, "3.79", "0.00", None),
    ("TS01022024011500021", 3, "SKU0000112", 1, "5.99", "0.00", None),
    ("TS01092024011500042", 1, "SKU0000128", -1, "22.49", "0.00", None),
    ("TS01022024011500022", 1, "SKU0000124", -2, "79.99", "0.00", None),
    ("TS01092024011500041", 1, "SKU0000137", 1, "26.99", "0.00", None),
    ("TS01092024011500041", 2, "SKU0000114", 1, "33.49", "0.00", None),
    ("TS01122024011500014", 1, "SKU0000132", 1, "22.99", "0.00", None),
    ("TS01122024011500014", 2, "SKU0000128", 1, "16.99", "0.00", None),
)

_ECOM_ORDERS = (
    # order_id, order_ts, customer_ref, loyalty_id, channel, (city, region, postal, country), payment method,
    # order_status, device_info
    ("W5100040001", dt(2024, 1, 14, 20, 15, 7), "CRM40021001", "L000100217", "WEB",
     ("Bayview Heights", "R01", "10047", "US"), "CREDIT", "SHIPPED",
     {"device_type": "desktop", "os": "windows", "app_version": ""}),
    ("W5100040002", dt(2024, 1, 15, 7, 46, 12), "CRM40021003", "L000100251", "APP",
     ("North Prairie", "R02", "10121", "US"), "MOBILE_WALLET", "SHIPPED",
     {"device_type": "mobile", "os": "android", "app_version": "5.12.1"}),
    ("W5100040003", dt(2024, 1, 15, 21, 3, 33), None, None, "WEB", ("Cedar Hollow", "R01", "10084", "US"),
     "CREDIT", "CANCELLED", {"device_type": "tablet", "os": "ipados", "app_version": ""}),
)
_ECOM_ITEMS = {
    # sku_id, qty, unit_price, discount_amt, promo_id
    "W5100040001": (("SKU0000124", 1, "79.99", "10.00", "PRM240122"), ("SKU0000128", 1, "16.99", "0.00", None)),
    "W5100040002": (("SKU0000112", 2, "5.99", "0.00", None), ("SKU0000141", 1, "11.49", "0.00", None)),
    "W5100040003": (("SKU0000116", 1, "39.99", "4.00", None),),
}
_ONLINE_STORE_ID = "S0900"
_SOURCE_SYSTEMS = {"STORE": "POS_STORELINE", "WEB": "ECOM_WEBSTORE", "APP": "ECOM_APP"}

_USER_AGENTS = {
    "desktop": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
               "Chrome/120.0.6099 Safari/537.36",
    "iphone": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) "
              "Version/17.2 Mobile/15E148 Safari/604.1",
    "app": "SynthMartApp/5.12.1 (Android 14; Pixel 7) okhttp/4.11.0",
    "ipad": "Mozilla/5.0 (iPad; CPU OS 17_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) "
            "Version/17.2 Mobile/15E148 Safari/604.1",
    "crawler": "Mozilla/5.0 (compatible; SynthCrawler/2.1; +https://crawler.synthmart.example/bot)",
}
_SITE = "https://www.synthmart.example"
_CLICK_VISITORS = (
    # anonymous_id, loyalty_id, agent, device_type, browser, (country, region, city), entry referrer, properties,
    # events: (event_ts, event_type, path, sku_id, search_term, order_id)
    ("anon-3f9a1c7e5b20", "L000100217", "desktop", "desktop", "Chrome", ("US", "R01", "Bayview Heights"),
     "https://search.example/?q=wireless+earbuds", {"utm_source": "search", "ab_bucket": "A"}, (
         (dt(2024, 1, 14, 20, 1, 5), "page_view", "/", None, None, None),
         (dt(2024, 1, 14, 20, 2, 40), "search", "/search?q=wireless+earbuds", None, "wireless earbuds", None),
         (dt(2024, 1, 14, 20, 4, 12), "product_view", "/p/SKU0000124", "SKU0000124", None, None),
         (dt(2024, 1, 14, 20, 6, 30), "add_to_cart", "/cart", "SKU0000124", None, None),
         (dt(2024, 1, 14, 20, 7, 55), "product_view", "/p/SKU0000128", "SKU0000128", None, None),
         (dt(2024, 1, 14, 20, 8, 20), "add_to_cart", "/cart", "SKU0000128", None, None),
         (dt(2024, 1, 14, 20, 11, 2), "checkout_start", "/checkout", None, None, None),
         (dt(2024, 1, 14, 20, 15, 7), "purchase", "/checkout/confirmation", None, None, "W5100040001"))),
    ("anon-8c2d4e6f1a3b", None, "iphone", "mobile", "Safari", ("US", "R01", "Cedar Hollow"),
     "https://social.example/feed", {"utm_source": "social", "ab_bucket": "B"}, (
         (dt(2024, 1, 14, 23, 52, 10), "page_view", "/c/home/bedding", None, None, None),
         (dt(2024, 1, 14, 23, 55, 41), "product_view", "/p/SKU0000116", "SKU0000116", None, None),
         (dt(2024, 1, 15, 0, 3, 18), "add_to_cart", "/cart", "SKU0000116", None, None),
         (dt(2024, 1, 15, 0, 9, 47), "page_view", "/cart", None, None, None))),
    ("anon-5e7f9a0b2c4d", "L000100251", "app", "mobile", "SynthMartApp", ("US", "R02", "North Prairie"),
     None, {"app_build": "5121"}, (
         (dt(2024, 1, 15, 7, 40, 2), "login", "/account/login", None, None, None),
         (dt(2024, 1, 15, 7, 41, 30), "product_view", "/p/SKU0000112", "SKU0000112", None, None),
         (dt(2024, 1, 15, 7, 42, 5), "add_to_cart", "/cart", "SKU0000112", None, None),
         (dt(2024, 1, 15, 7, 43, 10), "product_view", "/p/SKU0000141", "SKU0000141", None, None),
         (dt(2024, 1, 15, 7, 43, 50), "add_to_cart", "/cart", "SKU0000141", None, None),
         (dt(2024, 1, 15, 7, 45, 0), "checkout_start", "/checkout", None, None, None),
         (dt(2024, 1, 15, 7, 46, 12), "purchase", "/checkout/confirmation", None, None, "W5100040002"),
         (dt(2024, 1, 15, 8, 35, 10), "page_view", "/", None, None, None),
         (dt(2024, 1, 15, 8, 36, 2), "search", "/search?q=vitamin+d3", None, "vitamin d3", None))),
    ("anon-deadbeef0042", None, "crawler", "bot", "Other", ("US", "R02", "Willow Bend"), None, {}, (
        (dt(2024, 1, 15, 3, 0, 1), "product_view", "/p/SKU0000101", "SKU0000101", None, None),
        (dt(2024, 1, 15, 3, 0, 4), "product_view", "/p/SKU0000104", "SKU0000104", None, None),
        (dt(2024, 1, 15, 3, 0, 9), "product_view", "/p/SKU0000107", "SKU0000107", None, None))),
    ("anon-1b3d5f7a9c0e", None, "ipad", "tablet", "Safari", ("US", "R01", "Cedar Hollow"),
     "https://mail.example/promo", {"utm_source": "email", "utm_campaign": "jan_home"}, (
         (dt(2024, 1, 15, 20, 58, 0), "page_view", "/", None, None, None),
         (dt(2024, 1, 15, 21, 0, 12), "product_view", "/p/SKU0000116", "SKU0000116", None, None),
         (dt(2024, 1, 15, 21, 1, 30), "add_to_cart", "/cart", "SKU0000116", None, None),
         (dt(2024, 1, 15, 21, 2, 10), "checkout_start", "/checkout", None, None, None),
         (dt(2024, 1, 15, 21, 3, 33), "purchase", "/checkout/confirmation", None, None, "W5100040003"))),
)
_PAGE_TYPES = (("/checkout/confirmation", "CONFIRMATION"), ("/checkout", "CHECKOUT"), ("/cart", "CART"),
               ("/search", "SEARCH"), ("/p/", "PRODUCT"), ("/c/", "CATEGORY"), ("/account", "ACCOUNT"))

_SHIPMENTS = (
    # shipment_id, po_number, supplier_id, origin_dc, dest_store, sku, shipped, received, ship_ts,
    # expected_arrival_date, received_ts, carrier, status
    ("SHP000800101", "PO03400101", "SUP10014", "DC01", "S0101", "SKU0000124", 24, 24, dt(2024, 1, 10, 6, 30, 0),
     datetime.date(2024, 1, 12), dt(2024, 1, 12, 14, 5, 0), "CRR01", "RECEIVED"),
    ("SHP000800102", "PO03400102", "SUP10010", "DC02", "S0102", "SKU0000112", 120, 96, dt(2024, 1, 11, 5, 15, 0),
     datetime.date(2024, 1, 13), dt(2024, 1, 13, 10, 40, 0), "CRR02", "PARTIAL"),
    ("SHP000800103", "PO03400103", "SUP10016", "DC03", "S0103", "SKU0000132", 12, None, dt(2024, 1, 9, 7, 0, 0),
     datetime.date(2024, 1, 12), None, "CRR03", "DELAYED"),
    ("SHP000800104", "PO03400104", "SUP10013", "DC04", "S0109", "SKU0000118", 24, None, dt(2024, 1, 14, 9, 20, 0),
     datetime.date(2024, 1, 18), None, "CRR04", "IN_TRANSIT"),
    ("SHP000800105", "PO03400105", "SUP10019", "DC02", "S0900", "SKU0000141", 60, 60, dt(2024, 1, 13, 4, 0, 0),
     datetime.date(2024, 1, 15), dt(2024, 1, 14, 16, 30, 0), "CRR05", "RECEIVED"),
    ("SHP000800106", "PO03400106", "SUP10018", "DC01", "S0104", "SKU0000107", 30, 0, dt(2024, 1, 12, 3, 10, 0),
     datetime.date(2024, 1, 13), None, "CRR01", "CANCELLED"),
)

_RETURNS = (
    # return_id, original_txn_id, original_order_id, store_id, sku_id, qty, refund_amt, reason, return_ts,
    # channel, condition, restock_flag
    ("RTN000900101", "TS01012024011400001", None, "S0101", "SKU0000124", 1, "69.99", "DEFECTIVE",
     dt(2024, 1, 15, 12, 5, 51), "STORE", "OPENED", False),
    ("RTN000900102", None, "W5100039871", "S0900", "SKU0000118", 1, "49.99", "WRONG_SIZE",
     dt(2024, 1, 15, 10, 30, 0), "WEB", "NEW", True),
    ("RTN000900103", "TS01092024011400004", None, "S0109", "SKU0000128", 1, "22.49", "CHANGED_MIND",
     dt(2024, 1, 15, 14, 22, 10), "STORE", "NEW", True),
    ("RTN000900104", None, None, "S0102", "SKU0000124", 2, "159.98", "NO_RECEIPT",
     dt(2024, 1, 15, 17, 45, 0), "STORE", "OPENED", False),
)
RETURN_REASON_GROUPS = {"DAMAGED": "QUALITY", "DEFECTIVE": "QUALITY", "NOT_AS_DESCRIBED": "QUALITY",
                        "WRONG_SIZE": "FIT", "WRONG_ITEM": "FULFILLMENT", "LATE_DELIVERY": "FULFILLMENT",
                        "CHANGED_MIND": "PREFERENCE", "NO_RECEIPT": "POLICY", "OTHER": "OTHER"}
_FRAUD_REFUND_THRESHOLD = Decimal("100.00")

#: (rate_dt, from, to, rate, carried forward, source date) - weekdays from finance, weekend carried forward
_FX_RATES = (
    ("2024-01-11", "CAD", "USD", "0.74443535", False, "2024-01-11"),
    ("2024-01-11", "USD", "CAD", "1.34330000", False, "2024-01-11"),
    ("2024-01-12", "CAD", "USD", "0.74610162", False, "2024-01-12"),
    ("2024-01-12", "USD", "CAD", "1.34030000", False, "2024-01-12"),
    ("2024-01-13", "CAD", "USD", "0.74610162", True, "2024-01-12"),
    ("2024-01-13", "USD", "CAD", "1.34030000", True, "2024-01-12"),
    ("2024-01-14", "CAD", "USD", "0.74610162", True, "2024-01-12"),
    ("2024-01-14", "USD", "CAD", "1.34030000", True, "2024-01-12"),
    ("2024-01-15", "CAD", "USD", "0.74560095", False, "2024-01-15"),
    ("2024-01-15", "USD", "CAD", "1.34120000", False, "2024-01-15"),
)

#: on hand units and average daily units at a SUPER store, scaled by store format
_INVENTORY_BASE = {
    "SKU0000101": (140, "22.5"), "SKU0000104": (96, "30.0"), "SKU0000107": (40, "9.25"),
    "SKU0000112": (210, "18.0"), "SKU0000114": (18, "1.1"), "SKU0000116": (12, "0.6"),
    "SKU0000118": (22, "0.9"), "SKU0000124": (9, "1.4"), "SKU0000128": (30, "2.2"),
    "SKU0000132": (14, "1.8"), "SKU0000137": (16, "0.7"), "SKU0000141": (48, "3.6"),
}
_FORMAT_FACTORS = {"HYPER": Decimal("1.6"), "SUPER": Decimal("1.0"), "EXPRESS": Decimal("0.4"),
                   "ONLINE_DC": Decimal("3.0")}
_INVENTORY_OVERRIDES = {
    "2024-01-15": {
        ("S0103", "SKU0000132"): {"on_hand_qty": 0, "on_order_qty": 24, "in_transit_qty": 12},
        ("S0101", "SKU0000124"): {"on_hand_qty": 3},
        ("S0109", "SKU0000118"): {"on_hand_qty": 150, "in_transit_qty": 24},
        ("S0112", "SKU0000137"): {"on_hand_qty": 1},
        ("S0900", "SKU0000112"): {"reserved_qty": 6},
        ("S0900", "SKU0000141"): {"reserved_qty": 2},
    },
    "2024-01-14": {
        ("S0103", "SKU0000132"): {"on_order_qty": 24, "in_transit_qty": 12},
        ("S0900", "SKU0000112"): {"reserved_qty": 2},
    },
}
_SNAPSHOT_HOUR = 4
_DAYS_OF_SUPPLY_CAP = Decimal("999.99")

_PRICE_CHANGES = (
    # sku_id, store_id, price_type, price, start, end, reason, change_ts
    ("SKU0000124", "ALL", "REGULAR", "89.99", "2023-03-06", "2023-11-25", "NEW_ITEM", dt(2023, 3, 3, 22, 0, 0)),
    ("SKU0000124", "ALL", "REGULAR", "79.99", "2023-11-26", "9999-12-31", "COMPETITIVE_MATCH",
     dt(2023, 11, 24, 22, 0, 0)),
    ("SKU0000118", "S0109", "MARKDOWN", "59.99", "2024-01-16", "2024-01-31", "SEASONAL_MARKDOWN",
     dt(2024, 1, 15, 18, 0, 0)),
    ("SKU0000137", "S0112", "CLEARANCE", "12.99", "2024-01-20", "9999-12-31", "CLEARANCE",
     dt(2024, 1, 15, 18, 30, 0)),
)
_ANNUAL_REVIEW_TS = dt(2023, 6, 30, 22, 0, 0)


# -------------------------------------------------------------------------------------------
# small helpers
# -------------------------------------------------------------------------------------------
def _dec(value):
    return value if isinstance(value, Decimal) else Decimal(str(value))


def money(value):
    """Round half-up to cents (BR-01)."""
    return _dec(value).quantize(CENT, rounding=ROUND_HALF_UP)


def _iso(d):
    return d.strftime("%Y-%m-%d")


def _ts(value):
    return value.strftime("%Y-%m-%d %H:%M:%S")


def _iso_z(value, millis=True):
    return value.strftime("%Y-%m-%dT%H:%M:%S") + (".000Z" if millis else "Z")


def _stage_load_ts(ingest_dt):
    day = datetime.datetime.strptime(str(ingest_dt), "%Y-%m-%d") + datetime.timedelta(days=1)
    return day.replace(hour=2, minute=10)


def _sha256(*parts):
    text = "|".join("" if p is None else str(p) for p in parts)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _md5(*parts):
    text = "|".join("" if p is None else str(p) for p in parts)
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def stable_id(*parts):
    """Deterministic 32-hex id (event ids, session ids) - same input, same id."""
    return uuid.uuid5(_ID_NAMESPACE, "|".join(str(p) for p in parts)).hex


def _flag(value):
    return "Y" if value else "N"


def _blank(value):
    return "" if value is None else str(value)


def tax_rate(tax_code, region_key):
    """BR-02 rate: zero for FOOD/EXEMPT/RX, else the region (``CA`` for Canadian stores)."""
    if (tax_code or "STD").upper() in ZERO_RATED_TAX_CODES:
        return Decimal("0")
    return TAX_RATES.get(region_key, TAX_RATES["default"])


def allocate_discount(amounts, discount):
    """BR-03: pro rata over positive amounts, rounding remainder to the largest line."""
    discount = money(discount)
    if not amounts:
        return []
    if discount == 0:
        return [Decimal("0.00") for _ in amounts]
    weights = [a if a > 0 else Decimal("0") for a in amounts]
    total = sum(weights, Decimal("0"))
    if total == 0:
        weights = [Decimal(1)] * len(amounts)
        total = Decimal(len(amounts))
    shares = [money(discount * w / total) for w in weights]
    remainder = discount - sum(shares, Decimal("0"))
    if remainder:
        largest = max(range(len(amounts)), key=lambda i: (weights[i], -i))
        shares[largest] += remainder
    return shares


def loyalty_points(net_amount, tier):
    """BR-08: whole currency units x tier rate, truncated; nothing for negative amounts."""
    amount = _dec(net_amount)
    if amount <= 0:
        return 0
    return int(Decimal(int(amount)) * LOYALTY_EARN_RATES.get(tier, Decimal("1.00")))


def age_band(birth_year, as_of_year=2024):
    if birth_year is None:
        return "UNKNOWN"
    age = as_of_year - birth_year
    for upper, label in ((24, "18-24"), (34, "25-34"), (44, "35-44"), (54, "45-54"), (64, "55-64")):
        if age <= upper:
            return label if age >= 18 else "UNKNOWN"
    return "65+"


def _digits(phone):
    return "".join(ch for ch in str(phone) if ch.isdigit())


def _store(store_id):
    for row in _STORES:
        if row[1] == store_id:
            return dict(zip(_STORE_KEYS, row))
    raise KeyError("unknown sample store %s" % store_id)


def _product(sku_id):
    for row in _PRODUCTS:
        if row[0] == sku_id:
            return dict(zip(_PRODUCT_KEYS, row))
    raise KeyError("unknown sample sku %s" % sku_id)


def _customer(customer_ref=None, loyalty_id=None):
    for row in _CUSTOMERS + tuple(_NEW_MEMBERS.values()):
        record = dict(zip(_CUSTOMER_KEYS, row))
        if record["customer_ref"] == customer_ref or (loyalty_id and record["loyalty_id"] == loyalty_id):
            return record
    raise KeyError("unknown sample customer %s/%s" % (customer_ref, loyalty_id))


def _tax_region(store_id):
    store = _store(store_id)
    return "CA" if store["country_cd"] == "CA" else store["region_cd"]


def store_sk_for(store_id):
    return _store(store_id)["store_sk"] if store_id else UNKNOWN_SK


def product_sk_for(sku_id, as_of=None):
    """SCD2 as-of lookup over the sample product versions (current version without ``as_of``)."""
    for version in _product_versions():
        if version["sku_id"] != sku_id:
            continue
        if as_of is None and version["is_current"]:
            return version["product_sk"]
        if as_of is not None and version["effective_start_ts"] <= as_of <= version["effective_end_ts"]:
            return version["product_sk"]
    return UNKNOWN_SK


def customer_sk_for(loyalty_id, as_of=None):
    """SCD2 as-of lookup over the sample customer versions; ``UNKNOWN_SK`` for anonymous sales."""
    if not loyalty_id:
        return UNKNOWN_SK
    for version in _customer_versions():
        if version["loyalty_id"] != loyalty_id:
            continue
        if as_of is None and version["is_current"]:
            return version["customer_sk"]
        if as_of is not None and version["effective_start_ts"] <= as_of <= version["effective_end_ts"]:
            return version["customer_sk"]
    return UNKNOWN_SK


def fx_rate_to_usd(currency_cd, rate_dt):
    if currency_cd == "USD":
        return Decimal("1.00000000")
    for row in _FX_RATES:
        if row[0] == str(rate_dt) and row[1] == currency_cd and row[2] == "USD":
            return Decimal(row[3])
    raise KeyError("no sample FX rate %s->USD on %s" % (currency_cd, rate_dt))


def _promo_sk(promo_id):
    for row in _PROMOTIONS:
        if row[1] == promo_id:
            return row[0]
    return None


def page_type_for(path):
    if path in ("", "/"):
        return "HOME"
    for prefix, page_type in _PAGE_TYPES:
        if path.startswith(prefix):
            return page_type
    return "OTHER"


def _domain(url):
    if not url:
        return None
    return url.split("://", 1)[-1].split("/", 1)[0].split("?", 1)[0]


# -------------------------------------------------------------------------------------------
# calendar
# -------------------------------------------------------------------------------------------
_DAY_NAMES = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
_PERIOD_WEEKS = (4, 5, 4) * 4


def fiscal_year_start(year):
    """Sunday closest to Feb 1 of ``year`` (start of fiscal year ``year``)."""
    feb1 = datetime.date(year, 2, 1)
    since_sunday = (feb1.weekday() + 1) % 7
    if since_sunday <= 3:
        return feb1 - datetime.timedelta(days=since_sunday)
    return feb1 + datetime.timedelta(days=7 - since_sunday)


def fiscal_attributes(d):
    """(fiscal_year, quarter, period, week, period_start, period_end) on the 4-5-4 calendar.

    Kept independent of common.date_utils so fixture data does not move when the production
    calendar code is refactored; 53-week years add the extra week to period 12.
    """
    year = d.year + 1
    while fiscal_year_start(year) > d:
        year -= 1
    start = fiscal_year_start(year)
    weeks_in_year = (fiscal_year_start(year + 1) - start).days // 7
    week = (d - start).days // 7 + 1
    weeks = list(_PERIOD_WEEKS)
    if weeks_in_year == 53:
        weeks[11] += 1
    elapsed = 0
    for index, length in enumerate(weeks):
        if week <= elapsed + length:
            period_start = start + datetime.timedelta(weeks=elapsed)
            period_end = period_start + datetime.timedelta(weeks=length) - datetime.timedelta(days=1)
            period = index + 1
            return year, (period - 1) // 3 + 1, period, week, period_start, period_end
        elapsed += length
    raise ValueError("date %s outside fiscal year %s" % (d, year))


def fiscal_period_id(d):
    year, _, period, _, _, _ = fiscal_attributes(d)
    return "FY%04dP%02d" % (year, period)


def _nth_weekday(year, month, weekday, n):
    first = datetime.date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + datetime.timedelta(days=offset + 7 * (n - 1))


def holidays_for_year(year):
    thanksgiving = _nth_weekday(year, 11, 3, 4)
    return {
        datetime.date(year, 1, 1): "New Year's Day",
        datetime.date(year, 3, 1): "Founders Day",
        datetime.date(year, 7, 4): "Independence Day",
        _nth_weekday(year, 10, 0, 2): "Harvest Day",
        thanksgiving: "Thanksgiving Day",
        thanksgiving + datetime.timedelta(days=1): "Black Friday",
        datetime.date(year, 12, 24): "Christmas Eve",
        datetime.date(year, 12, 25): "Christmas Day",
    }


def _season(d):
    return {12: "WINTER", 1: "WINTER", 2: "WINTER", 3: "SPRING", 4: "SPRING", 5: "SPRING",
            6: "SUMMER", 7: "SUMMER", 8: "SUMMER"}.get(d.month, "FALL")


def dim_date_rows(start=datetime.date(2023, 1, 1), end=datetime.date(2024, 2, 29)):
    """One DIM_DATE row per day, both ends inclusive.  Default covers FY2023 plus LY dates."""
    start = _as_date(start)
    end = _as_date(end)
    if end < start:
        raise ValueError("end %s before start %s" % (end, start))
    rows = []
    holidays = {}
    day = start
    while day <= end:
        if day.year not in holidays:
            holidays[day.year] = holidays_for_year(day.year)
        year, quarter, period, week, period_start, period_end = fiscal_attributes(day)
        holiday = holidays[day.year].get(day)
        rows.append({
            "date_sk": int(day.strftime("%Y%m%d")),
            "calendar_date": day,
            "day_of_week": (day.weekday() + 1) % 7 + 1,
            "day_name": _DAY_NAMES[day.weekday()],
            "is_weekend": day.weekday() >= 5,
            "week_start_date": day - datetime.timedelta(days=(day.weekday() + 1) % 7),
            "month_start_date": day.replace(day=1),
            "fiscal_year": year,
            "fiscal_quarter": quarter,
            "fiscal_period": period,
            "fiscal_week": week,
            "fiscal_period_id": "FY%04dP%02d" % (year, period),
            "fiscal_period_start_date": period_start,
            "fiscal_period_end_date": period_end,
            "is_fiscal_period_end": day == period_end,
            "holiday_name": holiday,
            "is_holiday": holiday is not None,
            "season_cd": _season(day),
            "same_day_ly_date": day - datetime.timedelta(days=364),
            "load_ts": DIM_LOAD_TS,
        })
        day += datetime.timedelta(days=1)
    return rows


def _as_date(value):
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    text = str(value).strip()
    fmt = "%Y-%m-%d" if "-" in text else "%Y%m%d"
    return datetime.datetime.strptime(text, fmt).date()


# -------------------------------------------------------------------------------------------
# reference rows
# -------------------------------------------------------------------------------------------
def _store_address(store):
    return {"line1": store["line1"], "city": store["city"], "state_cd": store["state_cd"],
            "postal_cd": store["postal_cd"], "country_cd": store["country_cd"]}


def stg_store_rows():
    rows = []
    for row in _STORES:
        store = dict(zip(_STORE_KEYS, row))
        rows.append({
            "store_id": store["store_id"], "store_name": store["store_name"], "store_format": store["store_format"],
            "region_cd": store["region_cd"], "district_cd": store["district_cd"], "address": _store_address(store),
            "latitude": store["latitude"], "longitude": store["longitude"], "open_date": store["open_date"],
            "close_date": None, "sq_footage": store["sq_footage"], "manager_emp_id": store["manager_emp_id"],
            "timezone": store["timezone"], "currency_cd": store["currency_cd"], "extract_ts": EXTRACT_TS,
            "load_ts": EXTRACT_TS + datetime.timedelta(minutes=1, seconds=12),
        })
    return rows


def dim_store_rows():
    rows = []
    for row in _STORES:
        store = dict(zip(_STORE_KEYS, row))
        address = _store_address(store)
        rows.append({
            "store_sk": store["store_sk"], "store_id": store["store_id"], "store_name": store["store_name"],
            "store_format": store["store_format"], "region_cd": store["region_cd"],
            "region_name": REGION_NAMES[store["region_cd"]], "district_cd": store["district_cd"],
            "address": address, "geo": {"latitude": store["latitude"], "longitude": store["longitude"]},
            "open_date": store["open_date"], "close_date": None, "sq_footage": store["sq_footage"],
            "timezone": store["timezone"], "currency_cd": store["currency_cd"], "is_active": True,
            "is_comparable": store["store_id"] not in NON_COMPARABLE_STORES,
            "scd_hash": _sha256(store["store_name"], store["store_format"], store["region_cd"],
                                store["district_cd"], *sorted(address.items())),
            "load_ts": DIM_LOAD_TS,
        })
    return rows


def rating_band(rating):
    value = _dec(rating)
    if value >= Decimal("4.50"):
        return "PREFERRED"
    if value >= Decimal("3.50"):
        return "APPROVED"
    if value >= Decimal("2.50"):
        return "WATCHLIST"
    return "PROBATION"


def dim_supplier_rows():
    return [{
        "supplier_sk": sk, "supplier_id": supplier_id, "supplier_name": name, "country_cd": country,
        "lead_time_days": lead, "min_order_qty": moq, "payment_terms": terms, "rating": Decimal(rating),
        "rating_band": rating_band(rating), "active_flag": active, "extract_ts": EXTRACT_TS,
        "load_ts": DIM_LOAD_TS,
    } for sk, supplier_id, name, country, lead, moq, terms, rating, active in _SUPPLIERS]


def stg_product_rows():
    rows = []
    for row in _PRODUCTS:
        p = dict(zip(_PRODUCT_KEYS, row))
        rows.append({
            "sku_id": p["sku_id"], "upc": p["upc"], "product_name": p["product_name"], "brand": p["brand"],
            "dept_cd": p["dept_cd"], "dept_name": p["dept_name"], "category_cd": p["category_cd"],
            "category_name": p["category_name"], "subcategory_cd": p["subcategory_cd"],
            "subcategory_name": p["subcategory_name"], "supplier_id": p["supplier_id"],
            "unit_cost": Decimal(p["unit_cost"]), "list_price": Decimal(p["list_price"]), "uom": p["uom"],
            "pack_size": p["pack_size"], "launch_date": p["launch_date"], "discontinue_date": None,
            "private_label_flag": p["private_label_flag"], "attributes": dict(p["attributes"]),
            "record_hash": _sha256(p["sku_id"], p["product_name"], p["brand"], p["category_cd"], p["supplier_id"],
                                   p["unit_cost"], p["list_price"]),
            "ingest_dt": "2024-01-15", "load_ts": _stage_load_ts("2024-01-15"),
        })
    return rows


def _product_versions():
    versions = []
    for sk, sku_id, overrides, start, end in _PRODUCT_VERSIONS:
        p = _product(sku_id)
        p.update(overrides)
        versions.append({
            "product_sk": sk, "sku_id": sku_id, "upc": p["upc"], "product_name": p["product_name"],
            "brand": p["brand"], "dept_cd": p["dept_cd"], "dept_name": p["dept_name"],
            "category_cd": p["category_cd"], "category_name": p["category_name"],
            "subcategory_cd": p["subcategory_cd"], "subcategory_name": p["subcategory_name"],
            "supplier_id": p["supplier_id"], "unit_cost": Decimal(p["unit_cost"]),
            "list_price": Decimal(p["list_price"]), "private_label_flag": p["private_label_flag"],
            "attributes": dict(p["attributes"]),
            "scd_hash": _sha256(p["product_name"], p["brand"], p["category_cd"], p["supplier_id"], p["unit_cost"],
                                p["list_price"]),
            "effective_start_ts": start or dt.combine(p["launch_date"], datetime.time(0, 0)),
            "effective_end_ts": end or HIGH_TS, "is_current": end is None, "load_ts": DIM_LOAD_TS,
        })
    return versions


def dim_product_rows():
    return _product_versions()


def v_product_current_rows():
    return [row for row in _product_versions() if row["is_current"]]


def _customer_address(c):
    return {"line1": c["line1"], "city": c["city"], "region_cd": c["region_cd"], "postal_cd": c["postal_cd"],
            "country_cd": c["country_cd"]}


def _contact_channels(c, deleted=False):
    if deleted:
        return []
    return ["EMAIL", "SMS"] if c["marketing_opt_in"] else ["EMAIL"]


def _customer_versions():
    versions = []
    for sk, loyalty_id, overrides, start, end, deleted in _CUSTOMER_VERSIONS:
        c = _customer(loyalty_id=loyalty_id)
        c.update(overrides)
        address = _customer_address(c)
        versions.append({
            "customer_sk": sk, "customer_ref": c["customer_ref"], "loyalty_id": loyalty_id,
            "first_name": c["first_name"], "last_name": c["last_name"],
            "email_hash": _sha256(c["email"].lower()), "email_domain": c["email"].split("@")[-1],
            "phone_hash": _sha256(_digits(c["phone"])), "birth_year": c["birth_date"].year,
            "age_band": age_band(c["birth_date"].year), "gender_cd": c["gender_cd"], "address": address,
            "enrollment_date": c["enrollment_date"], "loyalty_tier": c["loyalty_tier"],
            "marketing_opt_in": c["marketing_opt_in"], "preferred_store_id": c["preferred_store_id"],
            "contact_channels": _contact_channels(c, deleted),
            "scd_hash": _sha256(c["first_name"], c["last_name"], c["email"].lower(), c["loyalty_tier"],
                                c["marketing_opt_in"], c["preferred_store_id"], *sorted(address.items())),
            "effective_start_ts": start or dt.combine(c["enrollment_date"], datetime.time(0, 0)),
            "effective_end_ts": end or HIGH_TS, "is_current": end is None, "is_deleted": deleted,
            "load_ts": DIM_LOAD_TS,
        })
    return versions


def dim_customer_rows():
    return _customer_versions()


def v_customer_current_rows():
    return [row for row in _customer_versions() if row["is_current"] and not row["is_deleted"]]


def stg_customer_cdc_rows():
    rows = []
    for customer_ref, op, cdc_ts, overrides in _CDC_RECORDS:
        c = _customer(customer_ref=customer_ref)
        c.update(overrides)
        address = _customer_address(c)
        rows.append({
            "customer_ref": customer_ref, "loyalty_id": c["loyalty_id"], "first_name": c["first_name"],
            "last_name": c["last_name"], "email_hash": _sha256(c["email"].lower()),
            "email_domain": c["email"].split("@")[-1], "phone_hash": _sha256(_digits(c["phone"])),
            "birth_year": c["birth_date"].year, "gender_cd": c["gender_cd"], "address": address,
            "enrollment_date": c["enrollment_date"], "loyalty_tier": c["loyalty_tier"],
            "marketing_opt_in": c["marketing_opt_in"], "preferred_store_id": c["preferred_store_id"],
            "cdc_op": op, "cdc_ts": cdc_ts,
            "record_hash": _sha256(customer_ref, c["first_name"], c["last_name"], c["email"].lower(),
                                   c["loyalty_tier"], c["marketing_opt_in"], c["preferred_store_id"], op),
            "load_ts": _stage_load_ts("2024-01-15"), "ingest_dt": "2024-01-15",
        })
    return rows


def _promotion(row):
    keys = ("promo_sk", "promo_id", "promo_name", "promo_type", "discount_value", "start_date", "end_date",
            "channels", "eligible_skus", "eligible_stores", "funding_supplier_id", "budget_amt", "terms", "ingest_dt")
    return dict(zip(keys, copy.deepcopy(row)))


def stg_promotions_rows():
    rows = []
    for row in _PROMOTIONS:
        p = _promotion(row)
        rows.append({
            "promo_id": p["promo_id"], "promo_name": p["promo_name"], "promo_type": p["promo_type"],
            "discount_value": Decimal(p["discount_value"]), "start_date": p["start_date"], "end_date": p["end_date"],
            "channels": p["channels"], "eligible_skus": p["eligible_skus"], "eligible_stores": p["eligible_stores"],
            "funding_supplier_id": p["funding_supplier_id"], "budget_amt": Decimal(p["budget_amt"]),
            "terms": p["terms"], "ingest_dt": p["ingest_dt"], "load_ts": _stage_load_ts(p["ingest_dt"]),
        })
    return rows


def dim_promotion_rows():
    """Chain-wide promotions list no stores (``eligible_store_count`` 0, ``is_chain_wide``)."""
    rows = []
    for row in _PROMOTIONS:
        p = _promotion(row)
        rows.append({
            "promo_sk": p["promo_sk"], "promo_id": p["promo_id"], "promo_name": p["promo_name"],
            "promo_type": p["promo_type"], "discount_value": Decimal(p["discount_value"]),
            "start_date": p["start_date"], "end_date": p["end_date"],
            "duration_days": (p["end_date"] - p["start_date"]).days + 1, "channels": p["channels"],
            "eligible_sku_count": len(p["eligible_skus"]), "eligible_store_count": len(p["eligible_stores"]),
            "is_chain_wide": not p["eligible_stores"], "funding_supplier_id": p["funding_supplier_id"],
            "budget_amt": Decimal(p["budget_amt"]), "terms": p["terms"], "load_ts": DIM_LOAD_TS,
        })
    return rows


# -------------------------------------------------------------------------------------------
# POS and e-commerce
# -------------------------------------------------------------------------------------------
def _pos_receipts():
    """POS headers with their lines and every derived amount (shared by stage and fact rows)."""
    receipts = []
    for (txn_id, store_id, register_id, txn_ts, cashier_id, loyalty_id, txn_type, tender_type, coupon,
         ingest_dt, dup_count) in _POS_TXNS:
        region_key = _tax_region(store_id)
        lines = []
        for l_txn, line_nbr, sku_id, qty, unit_price, line_disc, promo_id in _POS_LINES:
            if l_txn != txn_id:
                continue
            unit = Decimal(unit_price)
            ext = money(unit * qty)
            lines.append({"line_nbr": line_nbr, "sku_id": sku_id, "qty": qty, "unit_price": unit,
                          "ext_price": ext, "line_discount_amt": Decimal(line_disc), "promo_id": promo_id,
                          "tax_code": _product(sku_id)["tax_code"], "upc": _product(sku_id)["upc"]})
        shares = allocate_discount([l["ext_price"] - l["line_discount_amt"] for l in lines], coupon)
        for line, share in zip(lines, shares):
            line["allocated_txn_discount_amt"] = share
            line["net_amt"] = line["ext_price"] - line["line_discount_amt"] - share
            line["tax_amt"] = money(line["net_amt"] * tax_rate(line["tax_code"], region_key))
        subtotal = sum((l["ext_price"] for l in lines), Decimal("0.00"))
        discount = sum((l["line_discount_amt"] for l in lines), Decimal("0.00")) + money(coupon)
        tax = sum((l["tax_amt"] for l in lines), Decimal("0.00"))
        receipts.append({
            "txn_id": txn_id, "store_id": store_id, "register_id": register_id, "txn_ts": txn_ts,
            "cashier_id": cashier_id, "loyalty_id": loyalty_id, "txn_type": txn_type, "tender_type": tender_type,
            "coupon": money(coupon), "ingest_dt": ingest_dt, "dup_count": dup_count,
            "business_dt": _iso(txn_ts.date()), "currency_cd": _store(store_id)["currency_cd"],
            "item_count": sum(abs(l["qty"]) for l in lines), "subtotal_amt": subtotal, "discount_amt": discount,
            "tax_amt": tax, "total_amt": subtotal - discount + tax, "lines": lines,
        })
    return receipts


def _pos_record_hash(r):
    return _md5(r["txn_id"], r["store_id"], r["register_id"], _ts(r["txn_ts"]), r["cashier_id"], r["loyalty_id"],
                r["txn_type"], r["tender_type"], r["subtotal_amt"], r["discount_amt"], r["tax_amt"], r["total_amt"])


def stg_pos_transactions_rows():
    return [{
        "txn_id": r["txn_id"], "store_id": r["store_id"], "register_id": r["register_id"], "txn_ts": r["txn_ts"],
        "cashier_id": r["cashier_id"], "loyalty_id": r["loyalty_id"], "txn_type": r["txn_type"],
        "tender_type": r["tender_type"], "item_count": r["item_count"], "subtotal_amt": r["subtotal_amt"],
        "discount_amt": r["discount_amt"], "tax_amt": r["tax_amt"], "total_amt": r["total_amt"],
        "currency_cd": r["currency_cd"], "source_system": "POS_STORELINE", "record_hash": _pos_record_hash(r),
        "dup_count": r["dup_count"], "ingest_dt": r["ingest_dt"], "load_ts": _stage_load_ts(r["ingest_dt"]),
        "business_dt": r["business_dt"],
    } for r in _pos_receipts()]


def stg_pos_line_items_rows():
    rows = []
    for r in _pos_receipts():
        for line in r["lines"]:
            rows.append({
                "txn_id": r["txn_id"], "line_nbr": line["line_nbr"], "store_id": r["store_id"],
                "sku_id": line["sku_id"], "upc": line["upc"], "qty": line["qty"], "unit_price": line["unit_price"],
                "ext_price": line["ext_price"], "line_discount_amt": line["line_discount_amt"],
                "promo_id": line["promo_id"], "tax_code": line["tax_code"], "return_flag": line["qty"] < 0,
                "ingest_dt": r["ingest_dt"], "load_ts": _stage_load_ts(r["ingest_dt"]),
                "business_dt": r["business_dt"],
            })
    return rows


def _ecom_orders():
    orders = []
    for order_id, order_ts, customer_ref, loyalty_id, channel, ship, method, status, device in _ECOM_ORDERS:
        region_key = "CA" if ship[3] == "CA" else ship[1]
        items = []
        for sku_id, qty, unit_price, discount, promo_id in _ECOM_ITEMS[order_id]:
            unit = Decimal(unit_price)
            net = money(unit * qty) - Decimal(discount)
            items.append({"sku_id": sku_id, "qty": qty, "unit_price": unit, "discount_amt": Decimal(discount),
                          "promo_id": promo_id, "net_amt": net,
                          "tax_amt": money(net * tax_rate(_product(sku_id)["tax_code"], region_key))})
        merchandise = sum((i["net_amt"] for i in items), Decimal("0.00"))
        tax = sum((i["tax_amt"] for i in items), Decimal("0.00"))
        orders.append({
            "order_id": order_id, "order_ts": order_ts, "customer_ref": customer_ref, "loyalty_id": loyalty_id,
            "channel": channel, "ship_to": {"city": ship[0], "region_cd": ship[1], "postal_cd": ship[2],
                                            "country_cd": ship[3]},
            "payment_method": method, "payment_amt": merchandise + tax, "merchandise_amt": merchandise,
            "currency_cd": "USD", "order_status": status, "device_info": dict(device), "items": items,
            "ingest_dt": _iso(order_ts.date()), "order_dt": _iso(order_ts.date()),
        })
    return orders


def stg_ecom_orders_rows():
    rows = []
    for o in _ecom_orders():
        rows.append({
            "order_id": o["order_id"], "order_ts": o["order_ts"], "customer_ref": o["customer_ref"],
            "loyalty_id": o["loyalty_id"], "channel": o["channel"], "ship_to": o["ship_to"],
            "items": [{"sku_id": i["sku_id"], "qty": i["qty"], "unit_price": i["unit_price"],
                       "discount_amt": i["discount_amt"], "promo_id": i["promo_id"]} for i in o["items"]],
            "item_count": sum(i["qty"] for i in o["items"]), "payment_method": o["payment_method"],
            "payment_amt": o["payment_amt"], "currency_cd": o["currency_cd"], "order_status": o["order_status"],
            "fulfillment_store_id": _ONLINE_STORE_ID, "device_type": o["device_info"].get("device_type"),
            "app_version": o["device_info"].get("app_version") or None, "ingest_dt": o["ingest_dt"],
            "load_ts": _stage_load_ts(o["ingest_dt"]), "order_dt": o["order_dt"],
        })
    return rows


# -------------------------------------------------------------------------------------------
# core facts
# -------------------------------------------------------------------------------------------
def _fact_line(txn_id, line_nbr, channel, store_id, sku_id, loyalty_id, sale_ts, qty, unit_price, line_disc,
               allocated, net, tax, promo_id, currency, is_late, source_system):
    rate = fx_rate_to_usd(currency, _iso(sale_ts.date()))
    unit_cost_usd = _product(sku_id)["unit_cost"]
    for version in _product_versions():
        if version["product_sk"] == product_sk_for(sku_id, sale_ts):
            unit_cost_usd = version["unit_cost"]
    unit_cost = (Decimal(unit_cost_usd) / rate).quantize(_QTY4, rounding=ROUND_HALF_UP)
    cost = money(unit_cost * qty)
    return {
        "sales_line_id": "%s-%03d" % (txn_id, line_nbr), "txn_id": txn_id, "line_nbr": line_nbr,
        "channel": channel, "store_sk": store_sk_for(store_id), "store_id": store_id,
        "product_sk": product_sk_for(sku_id, sale_ts), "sku_id": sku_id,
        "customer_sk": customer_sk_for(loyalty_id, sale_ts), "loyalty_id": loyalty_id,
        "date_sk": int(sale_ts.strftime("%Y%m%d")), "sale_ts": sale_ts, "qty": qty, "unit_price": unit_price,
        "gross_amt": money(unit_price * qty), "line_discount_amt": line_disc, "allocated_txn_discount_amt": allocated,
        "net_amt": net, "tax_amt": tax, "unit_cost": unit_cost, "cost_amt": cost, "margin_amt": net - cost,
        "promo_id": promo_id, "promo_sk": _promo_sk(promo_id) if promo_id else None, "currency_cd": currency,
        "fx_rate_to_usd": rate.quantize(_RATE8), "net_amt_usd": money(net * rate), "is_return": qty < 0,
        "is_late_arrival": is_late, "source_system": source_system, "load_ts": FACT_LOAD_TS,
        "sale_dt": _iso(sale_ts.date()),
    }


def fact_sales_line_rows():
    """POS SALE/RETURN lines and shipped e-commerce items (VOID and cancelled orders excluded)."""
    rows = []
    for r in _pos_receipts():
        if r["txn_type"] not in ("SALE", "RETURN"):
            continue
        late = r["ingest_dt"] != r["business_dt"]
        for line in r["lines"]:
            rows.append(_fact_line(r["txn_id"], line["line_nbr"], "STORE", r["store_id"], line["sku_id"],
                                   r["loyalty_id"], r["txn_ts"], line["qty"], line["unit_price"],
                                   line["line_discount_amt"], line["allocated_txn_discount_amt"], line["net_amt"],
                                   line["tax_amt"], line["promo_id"], r["currency_cd"], late, "POS_STORELINE"))
    for o in _ecom_orders():
        if o["order_status"] == "CANCELLED":
            continue
        for index, item in enumerate(o["items"], start=1):
            rows.append(_fact_line(o["order_id"], index, o["channel"], _ONLINE_STORE_ID, item["sku_id"],
                                   o["loyalty_id"], o["order_ts"], item["qty"], item["unit_price"],
                                   item["discount_amt"], Decimal("0.00"), item["net_amt"], item["tax_amt"],
                                   item["promo_id"], o["currency_cd"], False, _SOURCE_SYSTEMS[o["channel"]]))
    return rows


def fact_sales_txn_rows():
    tenders = dict((r["txn_id"], r["tender_type"]) for r in _pos_receipts())
    tenders.update((o["order_id"], o["payment_method"]) for o in _ecom_orders())
    grouped = OrderedDict()
    for line in fact_sales_line_rows():
        grouped.setdefault(line["txn_id"], []).append(line)
    rows = []
    for txn_id, lines in grouped.items():
        first = lines[0]
        total = lambda col: sum((l[col] for l in lines), Decimal("0.00"))  # noqa: E731
        rows.append({
            "txn_id": txn_id, "channel": first["channel"], "store_sk": first["store_sk"],
            "store_id": first["store_id"], "customer_sk": first["customer_sk"], "loyalty_id": first["loyalty_id"],
            "date_sk": first["date_sk"], "sale_ts": first["sale_ts"], "line_count": len(lines),
            "unit_count": sum(l["qty"] for l in lines), "gross_amt": total("gross_amt"),
            "discount_amt": total("line_discount_amt") + total("allocated_txn_discount_amt"),
            "net_amt": total("net_amt"), "tax_amt": total("tax_amt"), "cost_amt": total("cost_amt"),
            "margin_amt": total("margin_amt"), "net_amt_usd": total("net_amt_usd"),
            "tender_type": tenders[txn_id], "has_promo": any(l["promo_id"] for l in lines),
            "distinct_category_cnt": len(set(_product(l["sku_id"])["category_cd"] for l in lines)),
            "is_return_txn": all(l["is_return"] for l in lines), "load_ts": FACT_LOAD_TS,
            "sale_dt": first["sale_dt"],
        })
    return rows


def stg_returns_rows():
    return [{
        "return_id": rid, "original_txn_id": txn, "original_order_id": order, "store_id": store, "sku_id": sku,
        "return_qty": qty, "refund_amt": Decimal(refund), "return_reason_cd": reason, "return_ts": ts,
        "channel": channel, "condition_cd": condition, "restock_flag": restock, "ingest_dt": _iso(ts.date()),
        "load_ts": _stage_load_ts(_iso(ts.date())), "return_dt": _iso(ts.date()),
    } for rid, txn, order, store, sku, qty, refund, reason, ts, channel, condition, restock in _RETURNS]


def fact_returns_rows():
    receipts = dict((r["txn_id"], r) for r in _pos_receipts())
    rows = []
    for rid, txn, order, store, sku, qty, refund, reason, ts, channel, condition, restock in _RETURNS:
        original = receipts.get(txn)
        loyalty_id = original["loyalty_id"] if original else None
        refund_amt = Decimal(refund)
        currency = _store(store)["currency_cd"]
        rows.append({
            "return_id": rid, "original_txn_id": txn or order,
            "original_sale_dt": original["business_dt"] if original else None, "channel": channel,
            "store_sk": store_sk_for(store), "store_id": store, "product_sk": product_sk_for(sku, ts),
            "sku_id": sku, "customer_sk": customer_sk_for(loyalty_id, ts), "loyalty_id": loyalty_id,
            "return_qty": qty, "refund_amt": refund_amt,
            "refund_amt_usd": money(refund_amt * fx_rate_to_usd(currency, _iso(ts.date()))),
            "return_reason_cd": reason, "return_reason_group": RETURN_REASON_GROUPS.get(reason, "OTHER"),
            "condition_cd": condition, "restock_flag": restock,
            "days_since_purchase": (ts.date() - original["txn_ts"].date()).days if original else None,
            "is_fraud_suspect": reason == "NO_RECEIPT" and refund_amt > _FRAUD_REFUND_THRESHOLD,
            "load_ts": FACT_LOAD_TS, "return_dt": _iso(ts.date()),
        })
    return rows


def stg_fx_rates_rows():
    return [{
        "from_currency_cd": src, "to_currency_cd": dst, "rate": Decimal(rate), "rate_type": "DAILY_CLOSE",
        "source_ts": dt.strptime(source_day, "%Y-%m-%d").replace(hour=21), "is_carried_forward": carried,
        "load_ts": _stage_load_ts(rate_dt), "rate_dt": rate_dt,
    } for rate_dt, src, dst, rate, carried, source_day in _FX_RATES]


def _tier_at(loyalty_id, ts):
    sk = customer_sk_for(loyalty_id, ts)
    for version in _customer_versions():
        if version["customer_sk"] == sk:
            return version["loyalty_tier"]
    return "BASIC"


def _loyalty_events():
    events = []
    for r in _pos_receipts():
        if not r["loyalty_id"] or r["txn_type"] not in ("SALE", "RETURN"):
            continue
        tier = _tier_at(r["loyalty_id"], r["txn_ts"])
        net = r["subtotal_amt"] - r["discount_amt"]
        if r["coupon"] > 0:
            events.append((r["loyalty_id"], "REDEEM", -int(r["coupon"] * 100), r["txn_ts"] + datetime.timedelta(minutes=1),
                           r["txn_id"], r["store_id"], "STORE", "REWARD_COUPON", tier))
        if r["txn_type"] == "SALE":
            events.append((r["loyalty_id"], "EARN", loyalty_points(net, tier),
                           r["txn_ts"] + datetime.timedelta(minutes=2), r["txn_id"], r["store_id"], "STORE",
                           "PURCHASE", tier))
        else:
            events.append((r["loyalty_id"], "ADJUST", -loyalty_points(abs(net), tier),
                           r["txn_ts"] + datetime.timedelta(minutes=2), r["txn_id"], r["store_id"], "STORE",
                           "RETURN_REVERSAL", tier))
    for o in _ecom_orders():
        if o["loyalty_id"] and o["order_status"] != "CANCELLED":
            tier = _tier_at(o["loyalty_id"], o["order_ts"])
            events.append((o["loyalty_id"], "EARN", loyalty_points(o["merchandise_amt"], tier),
                           o["order_ts"] + datetime.timedelta(minutes=2), o["order_id"], _ONLINE_STORE_ID,
                           o["channel"], "PURCHASE", tier))
    events.append(("L000100200", "EXPIRE", -150, dt(2024, 1, 15, 0, 0, 5), None, None, "STORE", "POINTS_EXPIRY",
                   "BASIC"))
    events.sort(key=lambda e: (e[3], e[0]))
    return [{
        "event_id": stable_id("loyalty", loyalty_id, event_type, ts.isoformat()), "loyalty_id": loyalty_id,
        "event_type": event_type, "points": points, "event_ts": ts, "txn_id": txn_id, "store_id": store_id,
        "channel": channel, "reason_cd": reason, "tier_before": tier, "tier_after": tier,
    } for loyalty_id, event_type, points, ts, txn_id, store_id, channel, reason, tier in events]


def stg_loyalty_events_rows():
    rows = []
    for event in _loyalty_events():
        day = _iso(event["event_ts"].date())
        event.update({"ingest_dt": day, "load_ts": _stage_load_ts(day), "event_dt": day})
        rows.append(event)
    return rows


def fact_loyalty_ledger_rows():
    balances = dict(_OPENING_POINTS)
    rows = []
    for event in _loyalty_events():
        balances[event["loyalty_id"]] = balances.get(event["loyalty_id"], 0) + event["points"]
        rows.append({
            "event_id": event["event_id"], "customer_sk": customer_sk_for(event["loyalty_id"], event["event_ts"]),
            "loyalty_id": event["loyalty_id"], "event_type": event["event_type"], "points": event["points"],
            "running_points_balance": balances[event["loyalty_id"]], "txn_id": event["txn_id"],
            "store_sk": store_sk_for(event["store_id"]), "channel": event["channel"],
            "reason_cd": event["reason_cd"], "tier_before": event["tier_before"], "tier_after": event["tier_after"],
            "event_ts": event["event_ts"], "load_ts": FACT_LOAD_TS, "event_dt": _iso(event["event_ts"].date()),
        })
    return rows


def opening_points_balance(loyalty_id):
    """Points balance before 2024-01-14 (the ledger state the builder starts from)."""
    return _OPENING_POINTS.get(loyalty_id, 0)


# -------------------------------------------------------------------------------------------
# digital, inventory, supply chain, prices
# -------------------------------------------------------------------------------------------
def _click_events():
    events = []
    for anon_id, loyalty_id, agent, device, browser, geo, entry_referrer, props, visits in _CLICK_VISITORS:
        previous_url = entry_referrer
        for ts, event_type, path, sku_id, term, order_id in visits:
            url = _SITE + path
            events.append({
                "event_id": stable_id("click", anon_id, ts.isoformat()), "event_ts": ts, "anonymous_id": anon_id,
                "loyalty_id": loyalty_id, "event_type": event_type, "page_url": url,
                "page_type": page_type_for(path.split("?", 1)[0]), "referrer_url": previous_url,
                "referrer_domain": _domain(previous_url), "sku_id": sku_id, "search_term": term,
                "order_id": order_id, "user_agent": _USER_AGENTS[agent], "device_type": device, "browser": browser,
                "geo": {"country_cd": geo[0], "region_cd": geo[1], "city": geo[2]}, "properties": dict(props),
                "is_bot": device == "bot",
            })
            previous_url = url
    events.sort(key=lambda e: (e["event_ts"], e["anonymous_id"]))
    return events


def stg_clickstream_events_rows():
    rows = []
    for e in _click_events():
        day = _iso(e["event_ts"].date())
        rows.append({
            "event_id": e["event_id"], "event_ts": e["event_ts"], "anonymous_id": e["anonymous_id"],
            "loyalty_id": e["loyalty_id"], "event_type": e["event_type"], "page_url": e["page_url"],
            "page_type": e["page_type"], "referrer_domain": e["referrer_domain"], "sku_id": e["sku_id"],
            "search_term": e["search_term"], "order_id": e["order_id"], "device_type": e["device_type"],
            "browser": e["browser"], "geo_country_cd": e["geo"]["country_cd"], "geo_region_cd": e["geo"]["region_cd"],
            "properties": e["properties"], "is_bot": e["is_bot"], "ingest_dt": day,
            "ingest_hour": "%02d" % e["event_ts"].hour, "load_ts": _stage_load_ts(day), "event_dt": day,
        })
    return rows


def _units_sold(store_id, sku_id, business_dt):
    units = 0
    for r in _pos_receipts():
        if r["store_id"] == store_id and r["business_dt"] == business_dt and r["txn_type"] == "SALE":
            units += sum(l["qty"] for l in r["lines"] if l["sku_id"] == sku_id)
    if store_id == _ONLINE_STORE_ID:
        for o in _ecom_orders():
            if o["order_dt"] == business_dt and o["order_status"] != "CANCELLED":
                units += sum(i["qty"] for i in o["items"] if i["sku_id"] == sku_id)
    return units


def _inventory_positions():
    """Snapshots taken 04:00 on the snapshot date, i.e. closing stock of the previous day."""
    positions = []
    for snapshot_dt in ("2024-01-14", "2024-01-15"):
        for store_row in _STORES:
            store = dict(zip(_STORE_KEYS, store_row))
            factor = _FORMAT_FACTORS[store["store_format"]]
            for sku_id in sorted(_INVENTORY_BASE):
                base_on_hand, base_avg = _INVENTORY_BASE[sku_id]
                avg = (Decimal(base_avg) * factor).quantize(_QTY4)
                safety = int((avg * 3).to_integral_value(rounding=ROUND_CEILING))
                on_hand = int((Decimal(base_on_hand) * factor).to_integral_value(rounding=ROUND_HALF_UP))
                position = {"on_hand_qty": on_hand, "reserved_qty": 0, "in_transit_qty": 0,
                            "safety_stock_qty": safety, "avg_daily_units_28d": avg}
                position.update(_INVENTORY_OVERRIDES["2024-01-15"].get((store["store_id"], sku_id), {}))
                if snapshot_dt == "2024-01-14":
                    position["on_hand_qty"] += _units_sold(store["store_id"], sku_id, "2024-01-14")
                    position["in_transit_qty"] = 0
                    position["reserved_qty"] = 0
                    position.update(_INVENTORY_OVERRIDES["2024-01-14"].get((store["store_id"], sku_id), {}))
                if "on_order_qty" not in position:
                    low = position["on_hand_qty"] < 2 * safety
                    position["on_order_qty"] = int((avg * 14).to_integral_value(rounding=ROUND_CEILING)) if low else 0
                position.update({"store_id": store["store_id"], "sku_id": sku_id, "snapshot_dt": snapshot_dt,
                                 "snapshot_ts": dt.strptime(snapshot_dt, "%Y-%m-%d").replace(hour=_SNAPSHOT_HOUR),
                                 "location_type": "STORE"})
                positions.append(position)
    return positions


def stg_inventory_snapshot_rows():
    return [{
        "store_id": p["store_id"], "sku_id": p["sku_id"], "on_hand_qty": p["on_hand_qty"],
        "on_order_qty": p["on_order_qty"], "in_transit_qty": p["in_transit_qty"], "reserved_qty": p["reserved_qty"],
        "safety_stock_qty": p["safety_stock_qty"], "snapshot_ts": p["snapshot_ts"],
        "location_type": p["location_type"], "load_ts": _stage_load_ts(p["snapshot_dt"]),
        "snapshot_dt": p["snapshot_dt"],
    } for p in _inventory_positions()]


def fact_inventory_daily_rows():
    rows = []
    for p in _inventory_positions():
        available = max(p["on_hand_qty"] - p["reserved_qty"], 0)
        avg = p["avg_daily_units_28d"]
        days = None
        if avg > 0:
            days = min((Decimal(available) / avg).quantize(CENT, rounding=ROUND_HALF_UP), _DAYS_OF_SUPPLY_CAP)
        rows.append({
            "store_sk": store_sk_for(p["store_id"]), "store_id": p["store_id"], "product_sk": product_sk_for(p["sku_id"]),
            "sku_id": p["sku_id"], "on_hand_qty": p["on_hand_qty"], "on_order_qty": p["on_order_qty"],
            "in_transit_qty": p["in_transit_qty"], "reserved_qty": p["reserved_qty"], "available_qty": available,
            "safety_stock_qty": p["safety_stock_qty"], "is_stockout": available <= 0,
            "is_below_safety": available < p["safety_stock_qty"],
            "inventory_value_cost": money(Decimal(_product(p["sku_id"])["unit_cost"]) * p["on_hand_qty"]),
            "avg_daily_units_28d": avg, "days_of_supply": days, "load_ts": FACT_LOAD_TS,
            "snapshot_dt": p["snapshot_dt"],
        })
    return rows


def stg_shipments_rows():
    rows = []
    for (shipment_id, po, supplier, origin, dest, sku, shipped, received, ship_ts, expected, received_ts,
         carrier, status) in _SHIPMENTS:
        transit = (received_ts.date() - ship_ts.date()).days if received_ts else None
        arrived = received_ts.date() if received_ts else None
        late = (arrived > expected) if arrived else (status not in ("CANCELLED",) and RUN_DATE > expected)
        rows.append({
            "shipment_id": shipment_id, "po_number": po, "supplier_id": supplier, "origin_dc_id": origin,
            "dest_store_id": dest, "sku_id": sku, "shipped_qty": shipped, "received_qty": received,
            "ship_ts": ship_ts, "expected_arrival_date": expected, "received_ts": received_ts, "carrier_cd": carrier,
            "shipment_status": status, "transit_days": transit, "is_late": late, "ingest_dt": "2024-01-15",
            "load_ts": _stage_load_ts("2024-01-15"), "ship_dt": _iso(ship_ts.date()),
        })
    return rows


def _price_changes():
    changes = []
    for p in _PRODUCTS:
        if p[0] != "SKU0000124":
            changes.append((p[0], "ALL", "REGULAR", p[12], "2023-07-02", "9999-12-31", "ANNUAL_PRICE_REVIEW",
                            _ANNUAL_REVIEW_TS))
    for sku_id in sorted(CAD_SHELF_PRICES):
        changes.append((sku_id, "S0109", "REGULAR", CAD_SHELF_PRICES[sku_id], "2023-07-02", "9999-12-31",
                        "FX_ALIGNMENT", _ANNUAL_REVIEW_TS))
    changes.extend(_PRICE_CHANGES)
    return changes


def stg_price_history_rows():
    rows = []
    for sku_id, store_id, price_type, price, start, end, reason, change_ts in _price_changes():
        ingest_dt = _iso((change_ts + datetime.timedelta(hours=2)).date())
        rows.append({
            "sku_id": sku_id, "store_id": store_id, "price_type": price_type, "price": Decimal(price),
            "effective_start_date": _as_date(start), "effective_end_date": _as_date(end),
            "change_reason": reason, "change_ts": change_ts, "is_chain_wide": store_id == "ALL",
            "load_ts": _stage_load_ts(ingest_dt), "ingest_dt": ingest_dt,
        })
    return rows


# -------------------------------------------------------------------------------------------
# raw (landing) representation
# -------------------------------------------------------------------------------------------
def raw_pos_transactions_rows():
    """Headers as landed; the register re-send (dup_count 2) appears twice."""
    rows = []
    for r in _pos_receipts():
        record = {
            "txn_id": r["txn_id"], "store_id": r["store_id"], "register_id": r["register_id"],
            "txn_ts": _ts(r["txn_ts"]), "business_date": r["business_dt"], "cashier_id": r["cashier_id"],
            "loyalty_id": _blank(r["loyalty_id"]), "txn_type": r["txn_type"], "tender_type": r["tender_type"],
            "item_count": str(r["item_count"]), "subtotal_amt": str(r["subtotal_amt"]),
            "discount_amt": str(r["discount_amt"]), "tax_amt": str(r["tax_amt"]), "total_amt": str(r["total_amt"]),
            "currency_cd": r["currency_cd"], "source_system": "POS_STORELINE", "record_hash": _pos_record_hash(r),
            "ingest_dt": r["ingest_dt"],
        }
        rows.extend(copy.deepcopy(record) for _ in range(r["dup_count"]))
    return rows


def raw_pos_line_items_rows():
    rows = []
    for r in _pos_receipts():
        for line in r["lines"]:
            record = {
                "txn_id": r["txn_id"], "line_nbr": str(line["line_nbr"]), "store_id": r["store_id"],
                "business_date": r["business_dt"], "sku_id": line["sku_id"], "upc": line["upc"],
                "qty": str(line["qty"]), "unit_price": str(line["unit_price"]), "ext_price": str(line["ext_price"]),
                "line_discount_amt": str(line["line_discount_amt"]), "promo_id": _blank(line["promo_id"]),
                "tax_code": line["tax_code"], "return_flag": _flag(line["qty"] < 0), "ingest_dt": r["ingest_dt"],
            }
            rows.extend(copy.deepcopy(record) for _ in range(r["dup_count"]))
    return rows


def raw_ecom_orders_rows():
    return [{
        "order_id": o["order_id"], "order_ts": _iso_z(o["order_ts"]), "customer_ref": o["customer_ref"],
        "loyalty_id": o["loyalty_id"], "channel": o["channel"], "ship_to": o["ship_to"],
        "items": [{"sku_id": i["sku_id"], "qty": i["qty"], "unit_price": float(i["unit_price"]),
                   "discount_amt": float(i["discount_amt"]), "promo_id": i["promo_id"]} for i in o["items"]],
        "payment": {"method": o["payment_method"], "amount": float(o["payment_amt"]), "currency_cd": o["currency_cd"]},
        "order_status": o["order_status"], "fulfillment_store_id": _ONLINE_STORE_ID, "device_info": o["device_info"],
        "ingest_dt": o["ingest_dt"],
    } for o in _ecom_orders()]


def raw_clickstream_events_rows():
    return [{
        "event_id": e["event_id"], "event_ts": _iso_z(e["event_ts"]), "anonymous_id": e["anonymous_id"],
        "loyalty_id": e["loyalty_id"], "event_type": e["event_type"], "page_url": e["page_url"],
        "referrer_url": e["referrer_url"], "sku_id": e["sku_id"], "search_term": e["search_term"],
        "order_id": e["order_id"], "user_agent": e["user_agent"], "geo": e["geo"], "properties": e["properties"],
        "ingest_dt": _iso(e["event_ts"].date()), "ingest_hour": "%02d" % e["event_ts"].hour,
    } for e in _click_events()]


def raw_customer_master_rows():
    rows = []
    for customer_ref, op, cdc_ts, overrides in _CDC_RECORDS:
        c = _customer(customer_ref=customer_ref)
        c.update(overrides)
        rows.append({
            "customer_ref": customer_ref, "loyalty_id": c["loyalty_id"], "first_name": c["first_name"],
            "last_name": c["last_name"], "email": c["email"], "phone": c["phone"], "birth_date": _iso(c["birth_date"]),
            "gender_cd": c["gender_cd"], "address_line1": c["line1"], "city": c["city"], "region_cd": c["region_cd"],
            "postal_cd": c["postal_cd"], "country_cd": c["country_cd"], "enrollment_date": _iso(c["enrollment_date"]),
            "loyalty_tier": c["loyalty_tier"], "marketing_opt_in": _flag(c["marketing_opt_in"]),
            "preferred_store_id": c["preferred_store_id"], "cdc_op": op, "cdc_ts": _ts(cdc_ts),
            "ingest_dt": "2024-01-15",
        })
    return rows


def raw_loyalty_events_rows():
    return [{
        "event_id": e["event_id"], "loyalty_id": e["loyalty_id"], "event_type": e["event_type"], "points": e["points"],
        "event_ts": _iso_z(e["event_ts"], millis=False), "txn_id": e["txn_id"], "store_id": e["store_id"],
        "channel": e["channel"], "reason_cd": e["reason_cd"], "tier_before": e["tier_before"],
        "tier_after": e["tier_after"], "ingest_dt": _iso(e["event_ts"].date()),
    } for e in _loyalty_events()]


def raw_product_catalog_rows():
    rows = []
    for row in _PRODUCTS:
        p = dict(zip(_PRODUCT_KEYS, row))
        rows.append({
            "sku_id": p["sku_id"], "upc": p["upc"], "product_name": p["product_name"], "brand": p["brand"],
            "dept_cd": p["dept_cd"], "dept_name": p["dept_name"], "category_cd": p["category_cd"],
            "category_name": p["category_name"], "subcategory_cd": p["subcategory_cd"],
            "subcategory_name": p["subcategory_name"], "supplier_id": p["supplier_id"],
            "unit_cost": str(money(p["unit_cost"])), "list_price": p["list_price"], "uom": p["uom"],
            "pack_size": str(p["pack_size"]), "launch_date": _iso(p["launch_date"]), "discontinue_date": "",
            "private_label_flag": _flag(p["private_label_flag"]),
            "attributes_json": json.dumps(p["attributes"], sort_keys=True, separators=(",", ":")),
            "ingest_dt": "2024-01-15",
        })
    return rows


def raw_price_history_rows():
    return [{
        "sku_id": r["sku_id"], "store_id": r["store_id"], "price_type": r["price_type"], "price": str(r["price"]),
        "effective_start_date": _iso(r["effective_start_date"]), "effective_end_date": _iso(r["effective_end_date"]),
        "change_reason": r["change_reason"], "change_ts": _ts(r["change_ts"]), "ingest_dt": r["ingest_dt"],
    } for r in stg_price_history_rows()]


def raw_inventory_snapshot_rows():
    """RegexSerDe captures: zero padded quantities, location type padded to 5 characters."""
    return [{
        "store_id": p["store_id"], "sku_id": p["sku_id"], "on_hand_qty": "%07d" % p["on_hand_qty"],
        "on_order_qty": "%07d" % p["on_order_qty"], "in_transit_qty": "%07d" % p["in_transit_qty"],
        "reserved_qty": "%07d" % p["reserved_qty"], "safety_stock_qty": "%07d" % p["safety_stock_qty"],
        "snapshot_ts": _ts(p["snapshot_ts"]), "location_type": p["location_type"].ljust(5),
        "snapshot_dt": p["snapshot_dt"],
    } for p in _inventory_positions()]


def raw_shipments_rows():
    return [{
        "shipment_id": s["shipment_id"], "po_number": s["po_number"], "supplier_id": s["supplier_id"],
        "origin_dc_id": s["origin_dc_id"], "dest_store_id": s["dest_store_id"], "sku_id": s["sku_id"],
        "shipped_qty": str(s["shipped_qty"]), "received_qty": _blank(s["received_qty"]), "ship_ts": _ts(s["ship_ts"]),
        "expected_arrival_date": _iso(s["expected_arrival_date"]),
        "received_ts": _ts(s["received_ts"]) if s["received_ts"] else "", "carrier_cd": s["carrier_cd"],
        "shipment_status": s["shipment_status"], "ingest_dt": s["ingest_dt"],
    } for s in stg_shipments_rows()]


def raw_promotions_rows():
    return [{
        "promo_id": p["promo_id"], "promo_name": p["promo_name"], "promo_type": p["promo_type"],
        "discount_value": float(p["discount_value"]), "start_date": _iso(p["start_date"]),
        "end_date": _iso(p["end_date"]), "channels": p["channels"], "eligible_skus": p["eligible_skus"],
        "eligible_stores": p["eligible_stores"], "funding_supplier_id": p["funding_supplier_id"],
        "budget_amt": float(p["budget_amt"]), "terms": p["terms"], "ingest_dt": p["ingest_dt"],
    } for p in stg_promotions_rows()]


def raw_returns_rows():
    return [{
        "return_id": r["return_id"], "original_txn_id": _blank(r["original_txn_id"]),
        "original_order_id": _blank(r["original_order_id"]), "store_id": r["store_id"], "sku_id": r["sku_id"],
        "return_qty": str(r["return_qty"]), "refund_amt": str(r["refund_amt"]),
        "return_reason_cd": r["return_reason_cd"], "return_ts": _ts(r["return_ts"]), "channel": r["channel"],
        "condition_cd": r["condition_cd"], "restock_flag": _flag(r["restock_flag"]), "ingest_dt": r["ingest_dt"],
    } for r in stg_returns_rows()]


# -------------------------------------------------------------------------------------------
# landing files (ingestion tests write these into FakeHdfs / tmp landing directories)
# -------------------------------------------------------------------------------------------
_LANDING_FORMATS = {
    # feed: (raw rows function, format, delimiter, feed code, file name template, per-store files)
    "pos_transactions": (raw_pos_transactions_rows, "delimited", "|", "POS_TXN", "POS_TXN_{store}_{ymd}.csv", True),
    "pos_line_items": (raw_pos_line_items_rows, "delimited", "|", "POS_LINE", "POS_LINE_{store}_{ymd}.csv", True),
    "ecom_orders": (raw_ecom_orders_rows, "json", None, "ECOM_ORDERS", "ECOM_ORDERS_{ymd}.json", False),
    "clickstream": (raw_clickstream_events_rows, "json", None, "CLICKSTREAM", "CLICKSTREAM_{ymd}_{hour}.json", False),
    "customer_master": (raw_customer_master_rows, "delimited", "|", "CUST_CDC", "CUST_CDC_{ymd}.dat", False),
    "loyalty_events": (raw_loyalty_events_rows, "json", None, "LOYALTY_EVENTS", "LOYALTY_EVENTS_{ymd}.json", False),
    "product_catalog": (raw_product_catalog_rows, "csv_quoted", ",", "PRODUCT_CATALOG", "PRODUCT_CATALOG_{ymd}.csv",
                        False),
    "price_history": (raw_price_history_rows, "delimited", ",", "PRICE_CHANGES", "PRICE_CHANGES_{ymd}.csv", False),
    "inventory_snapshot": (raw_inventory_snapshot_rows, "fixed_width", None, "WMS_INV_SNAP", "WMS_INV_SNAP_{ymd}.txt",
                           False),
    "shipments": (raw_shipments_rows, "delimited", ",", "SHIPMENTS", "SHIPMENTS_{ymd}.csv", False),
    "promotions": (raw_promotions_rows, "json", None, "PROMOTIONS", "PROMOTIONS_{ymd}.json", False),
    "returns": (raw_returns_rows, "delimited", "|", "RETURNS", "RETURNS_{ymd}.dat", False),
}
_PARTITION_KEYS = ("ingest_dt", "ingest_hour", "snapshot_dt")


def _render_record(record, fmt, delimiter):
    values = [(k, v) for k, v in record.items() if k not in _PARTITION_KEYS]
    if fmt == "json":
        return json.dumps(OrderedDict(values), separators=(",", ":"))
    if fmt == "fixed_width":
        return "".join(str(v) for _, v in values)
    if fmt == "csv_quoted":
        return delimiter.join('"%s"' % str(v).replace('"', '""') for _, v in values)
    return delimiter.join(str(v) for _, v in values)


def landing_files(feed, ingest_date=RUN_DATE):
    """``OrderedDict{file_name: text}`` of a feed's landing files for one ingest date.

    Files hold the raw rows of that ingest date in landing format: delimited feeds with a
    header row, quoted CSV for the catalog, JSON lines, 74-character fixed-width lines for
    the WMS snapshot.  POS feeds produce one file per store, clickstream one per hour.
    """
    rows_fn, fmt, delimiter, _, template, per_store = _LANDING_FORMATS[feed]
    ymd = _as_date(ingest_date).strftime("%Y%m%d")
    wanted = _iso(_as_date(ingest_date))
    groups = OrderedDict()
    for record in rows_fn():
        if record.get("ingest_dt", record.get("snapshot_dt")) != wanted:
            continue
        name = template.format(store=record.get("store_id"), ymd=ymd, hour=record.get("ingest_hour"))
        groups.setdefault(name, []).append(record)
    files = OrderedDict()
    for name in sorted(groups):
        records = groups[name]
        lines = []
        if fmt in ("delimited", "csv_quoted"):
            columns = [k for k in records[0] if k not in _PARTITION_KEYS]
            lines.append(_render_record(OrderedDict((c, c) for c in columns), fmt, delimiter))
        lines.extend(_render_record(r, fmt, delimiter) for r in records)
        files[name] = "\n".join(lines) + "\n"
    return files


def control_file_content(feed, ingest_date=RUN_DATE, generated_ts=dt(2024, 1, 16, 1, 12, 44)):
    """``FEED_CODE|BUSINESS_DATE|RECORD_COUNT|MD5|GENERATED_TS`` for the feed's landing files."""
    _, fmt, _, feed_code, _, _ = _LANDING_FORMATS[feed]
    files = landing_files(feed, ingest_date)
    digest = hashlib.md5()
    count = 0
    for name in sorted(files):
        text = files[name]
        digest.update(text.encode("utf-8"))
        lines = [line for line in text.splitlines() if line]
        count += len(lines) - (1 if fmt in ("delimited", "csv_quoted") else 0)
    return "%s|%s|%d|%s|%s\n" % (feed_code, _iso(_as_date(ingest_date)), count, digest.hexdigest(), _ts(generated_ts))


def control_file_name(feed, ingest_date=RUN_DATE):
    return "%s_%s.ctl" % (_LANDING_FORMATS[feed][3], _as_date(ingest_date).strftime("%Y%m%d"))


# -------------------------------------------------------------------------------------------
# registry and row helpers
# -------------------------------------------------------------------------------------------
ROWS_BY_TABLE = OrderedDict([
    (Tables.RAW_POS_TRANSACTIONS, raw_pos_transactions_rows),
    (Tables.RAW_POS_LINE_ITEMS, raw_pos_line_items_rows),
    (Tables.RAW_ECOM_ORDERS, raw_ecom_orders_rows),
    (Tables.RAW_CLICKSTREAM_EVENTS, raw_clickstream_events_rows),
    (Tables.RAW_CUSTOMER_MASTER, raw_customer_master_rows),
    (Tables.RAW_LOYALTY_EVENTS, raw_loyalty_events_rows),
    (Tables.RAW_PRODUCT_CATALOG, raw_product_catalog_rows),
    (Tables.RAW_PRICE_HISTORY, raw_price_history_rows),
    (Tables.RAW_INVENTORY_SNAPSHOT, raw_inventory_snapshot_rows),
    (Tables.RAW_SHIPMENTS, raw_shipments_rows),
    (Tables.RAW_PROMOTIONS, raw_promotions_rows),
    (Tables.RAW_RETURNS, raw_returns_rows),
    (Tables.STG_POS_TRANSACTIONS, stg_pos_transactions_rows),
    (Tables.STG_POS_LINE_ITEMS, stg_pos_line_items_rows),
    (Tables.STG_ECOM_ORDERS, stg_ecom_orders_rows),
    (Tables.STG_CLICKSTREAM_EVENTS, stg_clickstream_events_rows),
    (Tables.STG_CUSTOMER_CDC, stg_customer_cdc_rows),
    (Tables.STG_LOYALTY_EVENTS, stg_loyalty_events_rows),
    (Tables.STG_PRODUCT, stg_product_rows),
    (Tables.STG_PRICE_HISTORY, stg_price_history_rows),
    (Tables.STG_INVENTORY_SNAPSHOT, stg_inventory_snapshot_rows),
    (Tables.STG_SHIPMENTS, stg_shipments_rows),
    (Tables.STG_PROMOTIONS, stg_promotions_rows),
    (Tables.STG_RETURNS, stg_returns_rows),
    (Tables.STG_STORE, stg_store_rows),
    (Tables.STG_FX_RATES, stg_fx_rates_rows),
    (Tables.DIM_DATE, dim_date_rows),
    (Tables.DIM_STORE, dim_store_rows),
    (Tables.DIM_PRODUCT, dim_product_rows),
    (Tables.DIM_CUSTOMER, dim_customer_rows),
    (Tables.DIM_SUPPLIER, dim_supplier_rows),
    (Tables.DIM_PROMOTION, dim_promotion_rows),
    (Tables.FACT_SALES_LINE, fact_sales_line_rows),
    (Tables.FACT_SALES_TXN, fact_sales_txn_rows),
    (Tables.FACT_RETURNS, fact_returns_rows),
    (Tables.FACT_INVENTORY_DAILY, fact_inventory_daily_rows),
    (Tables.FACT_LOYALTY_LEDGER, fact_loyalty_ledger_rows),
    (Tables.V_CUSTOMER_CURRENT, v_customer_current_rows),
    (Tables.V_PRODUCT_CURRENT, v_product_current_rows),
])


def rows_for(table_name):
    """Sample rows of a table (new objects on every call)."""
    try:
        return ROWS_BY_TABLE[str(table_name).strip().lower()]()
    except KeyError:
        raise KeyError("sa_testkit has no sample rows for %s (available: %s)"
                       % (table_name, ", ".join(ROWS_BY_TABLE)))


def _matches(row, criteria):
    return all(row.get(key) == value for key, value in criteria.items())


def rows_where(rows, **criteria):
    """Rows whose columns equal all ``criteria``: ``rows_where(rows, store_id="S0101")``."""
    return [row for row in rows if _matches(row, criteria)]


def patch_rows(rows, match=None, **changes):
    """Copy of ``rows`` with ``changes`` applied to rows matching ``match`` (all rows if None)."""
    patched = []
    for row in rows:
        new_row = copy.deepcopy(row)
        if match is None or _matches(row, match):
            new_row.update(changes)
        patched.append(new_row)
    return patched
