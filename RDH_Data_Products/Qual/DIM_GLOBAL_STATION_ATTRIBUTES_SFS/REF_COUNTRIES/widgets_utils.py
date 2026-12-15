# Databricks notebook source
# =============================================================================
# RDH Countries API — Centralized Configuration
# =============================================================================
# Call from the main notebook using: %run ./rdh_countries_widgets
# All variables defined here are available in the calling notebook.
# =============================================================================

# --- Databricks Secret Scope ---
SECRET_SCOPE = "currency_api"
SECRET_KEY_API_KEY = "dataportal-api-key"

# --- Table Configuration ---
CATALOG = "new_mobilities_and_marketing"
SCHEMA = "ba_retaildatahub__a__silver"
TABLE_NAME = "rdh_iso_countries"
TABLE_NAME_FULL = f"{CATALOG}.{SCHEMA}.{TABLE_NAME}"

# --- API Configuration ---
API_URL = (
    "https://dataportal.totalenergies.com/api/explore/v2.1/catalog/datasets/"
    "ref_pays_iso-ne0/records"
)

# --- Pagination ---
LIMIT = 100

# --- Retry Configuration ---
MAX_RETRIES = 3
RETRY_DELAY_SECONDS = 5

print(f"Configuration loaded: {TABLE_NAME_FULL}")