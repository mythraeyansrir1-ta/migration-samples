"""
Project-wide constants: environments, formats, business code lists and status values.

Everything in here is plain Python data so the module can be imported on the driver,
inside UDFs on the executors and by the unit tests without Spark.  The code lists mirror
the upstream source-system code tables (POS StoreLine, the web store, CRM, WMS); staging
jobs use them to route unknown codes to the reject directory instead of loading them.
Keep them in sync with data_dictionary/business_glossary.md when a source adds a value.
"""

# ---------------------------------------------------------------------------------------
# Environments, formats, exit codes
# ---------------------------------------------------------------------------------------
DEFAULT_ENV = "dev"
VALID_ENVS = ("dev", "qa", "prod")

DATE_FMT = "%Y-%m-%d"
COMPACT_DATE_FMT = "%Y%m%d"
TS_FMT = "%Y-%m-%d %H:%M:%S"
MONTH_ID_FMT = "%Y-%m"
SPARK_DATE_FMT = "yyyy-MM-dd"
SPARK_TS_FMT = "yyyy-MM-dd HH:mm:ss"
SPARK_COMPACT_DATE_FMT = "yyyyMMdd"
DEFAULT_TIMEZONE = "UTC"

# process exit codes used by SparkJob.main() and the jobs/run_*.py runners (Oozie treats
# anything non-zero as a failed action)
EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_USAGE = 2
EXIT_CONFIG_ERROR = 2

# ---------------------------------------------------------------------------------------
# Organisation: regions, stores, currencies, channels
# ---------------------------------------------------------------------------------------
BASE_CURRENCY = "USD"
SUPPORTED_CURRENCIES = ("USD", "CAD")

REGIONS = {
    "R01": "Harbor",
    "R02": "Prairie",
    "R03": "Summit",
    "R04": "Coastal",
    "ONL": "Online",
}
# R04 contains the Canadian stores; currency is still carried per store (dim_store.currency_cd)
CANADIAN_REGION = "R04"

STORE_FORMATS = ("HYPER", "SUPER", "EXPRESS", "ONLINE_DC")
ONLINE_DC_STORE_ID = "S0900"
CHAIN_WIDE_STORE_ID = "ALL"
DISTRIBUTION_CENTERS = ("DC01", "DC02", "DC03", "DC04")
LOCATION_TYPES = ("STORE", "DC")

CHANNELS = ("STORE", "WEB", "APP")
SOURCE_SYSTEMS = ("POS_STORELINE", "ECOM_WEBSTORE", "ECOM_APP")
SOURCE_SYSTEM_CHANNEL = {
    "POS_STORELINE": "STORE",
    "ECOM_WEBSTORE": "WEB",
    "ECOM_APP": "APP",
}

# ---------------------------------------------------------------------------------------
# Product hierarchy
# ---------------------------------------------------------------------------------------
DEPARTMENTS = {
    "D10": "GROCERY",
    "D20": "HOME",
    "D30": "APPAREL",
    "D40": "ELECTRONICS",
    "D50": "BEAUTY",
    "D60": "TOYS",
    "D70": "OUTDOOR",
    "D80": "PHARMACY",
}

CATEGORIES = {
    "C1010": ("D10", "Fresh Produce"),
    "C1020": ("D10", "Dairy"),
    "C1030": ("D10", "Bakery"),
    "C1040": ("D10", "Pantry"),
    "C1050": ("D10", "Beverages"),
    "C2010": ("D20", "Kitchen"),
    "C2020": ("D20", "Bedding"),
    "C3010": ("D30", "Womens"),
    "C3020": ("D30", "Mens"),
    "C3030": ("D30", "Kids"),
    "C4010": ("D40", "Audio"),
    "C4020": ("D40", "Mobile Accessories"),
    "C5010": ("D50", "Skincare"),
    "C5020": ("D50", "Haircare"),
    "C6010": ("D60", "Games"),
    "C6020": ("D60", "Plush"),
    "C7010": ("D70", "Garden"),
    "C7020": ("D70", "Camping"),
    "C8010": ("D80", "OTC Health"),
    "C8020": ("D80", "Vitamins"),
}

TAX_CODES = ("STD", "FOOD", "EXEMPT", "RX")
UOMS = ("EA", "KG", "LB", "PK")

# ---------------------------------------------------------------------------------------
# Transactions, loyalty, promotions, pricing
# ---------------------------------------------------------------------------------------
TXN_TYPES = ("SALE", "RETURN", "VOID", "NO_SALE")
TENDER_TYPES = ("CASH", "CREDIT", "DEBIT", "GIFT_CARD", "MOBILE_WALLET", "STORE_CREDIT")
LOYALTY_TIERS = ("BASIC", "SILVER", "GOLD", "PLATINUM")
LOYALTY_EVENT_TYPES = ("EARN", "REDEEM", "EXPIRE", "ADJUST", "TIER_CHANGE")
PROMO_TYPES = ("PCT_OFF", "AMT_OFF", "BOGO", "BUNDLE", "LOYALTY_MULTIPLIER")
PRICE_TYPES = ("REGULAR", "MARKDOWN", "CLEARANCE")
GENDER_CODES = ("F", "M", "X", "U")
CDC_OPS = ("I", "U", "D")

# ---------------------------------------------------------------------------------------
# Returns and supply chain
# ---------------------------------------------------------------------------------------
RETURN_REASON_GROUPS = {
    "DAMAGED": "QUALITY",
    "DEFECTIVE": "QUALITY",
    "NOT_AS_DESCRIBED": "QUALITY",
    "WRONG_SIZE": "FIT",
    "WRONG_ITEM": "FULFILLMENT",
    "LATE_DELIVERY": "FULFILLMENT",
    "CHANGED_MIND": "PREFERENCE",
    "NO_RECEIPT": "POLICY",
    "OTHER": "OTHER",
}
RETURN_REASON_CODES = tuple(RETURN_REASON_GROUPS)
RETURN_CONDITION_CODES = ("NEW", "OPENED", "DAMAGED")
SHIPMENT_STATUSES = ("IN_TRANSIT", "RECEIVED", "PARTIAL", "CANCELLED", "DELAYED")
CARRIERS = ("CRR01", "CRR02", "CRR03", "CRR04", "CRR05")

# ---------------------------------------------------------------------------------------
# Digital
# ---------------------------------------------------------------------------------------
CLICK_EVENT_TYPES = (
    "page_view",
    "product_view",
    "search",
    "add_to_cart",
    "remove_from_cart",
    "checkout_start",
    "purchase",
    "login",
)
PAGE_TYPES = ("HOME", "CATEGORY", "PRODUCT", "SEARCH", "CART", "CHECKOUT", "CONFIRMATION", "ACCOUNT", "OTHER")
DEVICE_TYPES = ("desktop", "mobile", "tablet", "bot")

# ---------------------------------------------------------------------------------------
# Analytics output bands
# ---------------------------------------------------------------------------------------
RFM_SEGMENTS = (
    "CHAMPIONS",
    "LOYAL",
    "POTENTIAL_LOYALIST",
    "NEW",
    "PROMISING",
    "NEED_ATTENTION",
    "AT_RISK",
    "HIBERNATING",
    "LOST",
)
RISK_BANDS = ("LOW", "MEDIUM", "HIGH", "CRITICAL")
ELASTICITY_BANDS = ("INELASTIC", "UNIT_ELASTIC", "ELASTIC", "HIGHLY_ELASTIC", "INVALID")
RAG_STATUSES = ("GREEN", "AMBER", "RED")
ABC_CLASSES = ("A", "B", "C")
XYZ_CLASSES = ("X", "Y", "Z")

# ---------------------------------------------------------------------------------------
# Job and DQ status values (written to synth_audit.*)
# ---------------------------------------------------------------------------------------
STATUS_SUCCESS = "SUCCESS"
STATUS_FAILED = "FAILED"
STATUS_SKIPPED = "SKIPPED"
STATUS_PARTIAL = "PARTIAL"
STATUS_RUNNING = "RUNNING"
JOB_STATUSES = (STATUS_RUNNING, STATUS_SUCCESS, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_FAILED)
TERMINAL_STATUSES = (STATUS_SUCCESS, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_FAILED)

DQ_PASS = "PASS"
DQ_WARN = "WARN"
DQ_FAIL = "FAIL"
DQ_ERROR = "ERROR"
DQ_STATUSES = (DQ_PASS, DQ_WARN, DQ_FAIL, DQ_ERROR)

SEVERITIES = ("INFO", "WARN", "CRITICAL")
SEVERITY_RANK = {"INFO": 0, "WARN": 1, "CRITICAL": 2}

# ---------------------------------------------------------------------------------------
# Modelling conventions
# ---------------------------------------------------------------------------------------
UNKNOWN_SK = -1
HIGH_DATE = "9999-12-31"
HIGH_TS = "9999-12-31 23:59:59"
LOW_DATE = "1900-01-01"
COMPARABLE_DAY_OFFSET = 364

# 4-5-4 retail calendar; quarter split in weeks, repeated four times per fiscal year
FISCAL_PATTERN_WEEKS = {
    "4-5-4": (4, 5, 4),
    "4-4-5": (4, 4, 5),
    "5-4-4": (5, 4, 4),
}
DEFAULT_FISCAL_PATTERN = "4-5-4"
FISCAL_PERIODS_PER_YEAR = 12
WEEKS_PER_FISCAL_QUARTER = 13

# ---------------------------------------------------------------------------------------
# Pipelines, layers, feeds, queues
# ---------------------------------------------------------------------------------------
PIPELINES = (
    "reference_data",
    "daily_sales",
    "customer_360",
    "customer_ltv",
    "inventory_replenishment",
    "promo_pricing",
    "market_basket",
    "web_analytics",
    "finance_margin",
    "exec_kpi",
    "data_quality",
    "maintenance",
)

DATABASE_LAYERS = ("raw", "stage", "core", "features", "mart", "audit")

FEED_NAMES = (
    "pos_transactions",
    "pos_line_items",
    "ecom_orders",
    "clickstream",
    "customer_master",
    "loyalty_events",
    "product_catalog",
    "price_history",
    "inventory_snapshot",
    "shipments",
    "promotions",
    "returns",
)
JDBC_EXTRACTS = ("store_master", "supplier_master", "fx_rates", "crm_customer_full")

YARN_QUEUES = {
    "etl": "root.synthmart.etl",
    "heavy": "root.synthmart.heavy",
    "reporting": "root.synthmart.reporting",
}

# identifier formats agreed with the source teams (used by ingestion/staging validations)
ID_PATTERNS = {
    "store_id": r"^S\d{4}$",
    "dc_id": r"^DC0[1-4]$",
    "sku_id": r"^SKU\d{7}$",
    "upc": r"^\d{12}$",
    "loyalty_id": r"^L\d{9}$",
    "customer_ref": r"^CRM\d{8}$",
    "txn_id": r"^TS\d{4}\d{8}\d{5}$",
    "order_id": r"^W\d{10}$",
    "promo_id": r"^PRM\d{6}$",
    "supplier_id": r"^SUP\d{5}$",
    "shipment_id": r"^SHP\d{9}$",
    "po_number": r"^PO\d{8}$",
    "return_id": r"^RTN\d{9}$",
    "register_id": r"^R\d{2}$",
    "cashier_id": r"^E\d{6}$",
    "event_id": r"^[0-9a-f]{32}$",
    "anonymous_id": r"^anon-[0-9a-f]{12}$",
    "district_cd": r"^DS\d{3}$",
}
