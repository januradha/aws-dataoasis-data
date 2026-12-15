# =============================================================================
# RDH Currency Bronze — Centralized Configuration
# =============================================================================
# All configurable values maintained here. Import in the notebook:
#   from rdh_currency_config import *
# =============================================================================

# --- Databricks Secret Scope ---
SECRET_SCOPE = "currency_api"
SECRET_KEY_API_KEY = "dataportal-api-key"

# --- Table Configuration ---
BRONZE_CATALOG = "new_mobilities_and_marketing"
BRONZE_SCHEMA = "ba_retaildatahub__d__bronze"
BRONZE_TABLE = "rdh_currency_exchange_rates"
BRONZE_TABLE_FULL = f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{BRONZE_TABLE}"

SILVER_CATALOG = "new_mobilities_and_marketing"
SILVER_SCHEMA = "ba_retaildatahub__d__silver"
SILVER_TABLE = "rdh_currency_exchange_rates"
SILVER_TABLE_FULL = f"{SILVER_CATALOG}.{SILVER_SCHEMA}.{SILVER_TABLE}"

# --- API Configuration ---
API_BASE_URL = (
    "https://dataportal.totalenergies.com/api/explore/v2.1/catalog/datasets/"
    "referentiel-taux-de-change/records"
)

# --- CSV Export ---
CSV_TARGET = (
    "s3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/OASIS/RDH_currency/RDH_Curency.csv"
)

# --- Retry Configuration ---
MAX_RETRIES = 3
RETRY_DELAY_SECONDS = 5
