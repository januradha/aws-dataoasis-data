# =============================================================================
# RDH Currency Data Load — Centralized Configuration
# =============================================================================

# --- Catalog & Schema ---
CATALOG = "new_mobilities_and_marketing"
SOURCE_SCHEMA = "ba_retaildatahub__a__silver"
TARGET_SCHEMA = "ba_retaildatahub__d__silver"

# --- Target Table Names ---
TXN_TARGET_TABLE = "transaction_update_usd_eur"
TXH_TARGET_TABLE = "transactionheader_update_usd_eur"

# --- FX Rate Table ---
FX_RATE_TABLE = "rdh_currency_exchange_rates"
CC_TABLE = "country_currency"

# --- Filters ---
COUNTRIES = ["KE", "JM"]
MONTHS_BACK = 4

# --- Derived fully-qualified names ---
SOURCE_TXN = f"{CATALOG}.{SOURCE_SCHEMA}.transactions"
SOURCE_TXH = f"{CATALOG}.{SOURCE_SCHEMA}.transactionheader"
TARGET_TXN_FULL = f"{CATALOG}.{TARGET_SCHEMA}.{TXN_TARGET_TABLE}"
TARGET_TXH_FULL = f"{CATALOG}.{TARGET_SCHEMA}.{TXH_TARGET_TABLE}"
FX_TABLE_FULL = f"{CATALOG}.{TARGET_SCHEMA}.{FX_RATE_TABLE}"
CC_TABLE_FULL = f"{CATALOG}.{SOURCE_SCHEMA}.{CC_TABLE}"
