# Databricks notebook source
import requests
from urllib.parse import urlparse, quote
import pandas as pd

GRAPH_BASE_URL = "https://graph.microsoft.com/v1.0"
GRAPH_SCOPE = "https://graph.microsoft.com/.default"


class SharePointGraphClient:
    """SharePoint client using Microsoft Graph API (Sites.Selected permission)."""

    def __init__(self, site_url, tenant_id, client_id, client_secret):
        self.token = self._acquire_token(tenant_id, client_id, client_secret)
        self.headers = {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json"
        }
        self.site_id = self._resolve_site_id(site_url)
        print(f"INFO: Connected to Graph API - site_id={self.site_id}")

    def _acquire_token(self, tenant_id, client_id, client_secret):
        """Acquire OAuth2 token using client credentials flow."""
        token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
        payload = {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": GRAPH_SCOPE
        }
        response = requests.post(token_url, data=payload)
        response.raise_for_status()
        token_data = response.json()
        if "access_token" not in token_data:
            raise Exception(
                f"Token acquisition failed: {token_data.get('error_description', 'Unknown')}"
            )
        return token_data["access_token"]

    def _resolve_site_id(self, site_url):
        """Resolve SharePoint site ID from a site URL via Graph API."""
        parsed = urlparse(site_url)
        hostname = parsed.hostname
        path = parsed.path.rstrip("/")
        url = f"{GRAPH_BASE_URL}/sites/{hostname}:{path}"
        response = requests.get(url, headers=self.headers)
        response.raise_for_status()
        site_data = response.json()
        print(f"INFO: Site display name: {site_data.get('displayName', 'N/A')}")
        return site_data["id"]

    def get_list_items(self, list_title):
        """Retrieve all items from a SharePoint list by title.
        Handles OData pagination automatically.

        Returns:
            List of dicts, each representing one list item's fields.
        """
        encoded_title = quote(list_title)
        url = f"{GRAPH_BASE_URL}/sites/{self.site_id}/lists/{encoded_title}/items?expand=fields&$top=5000"
        all_items = []
        while url:
            response = requests.get(url, headers=self.headers)
            response.raise_for_status()
            data = response.json()
            all_items.extend(data.get("value", []))
            url = data.get("@odata.nextLink")
        print(f"INFO: Retrieved {len(all_items)} items from list '{list_title}'")
        return [item["fields"] for item in all_items]


def build_dataframe(items):
    """Convert a list of SharePoint item field dicts to a pandas DataFrame.

    Args:
        items: List of dicts returned by SharePointGraphClient.get_list_items()

    Returns:
        pandas DataFrame. Returns empty DataFrame if items is empty.
        Missing fields across items become NaN.
    """
    return pd.DataFrame(items)


def truncate_and_load(spark, df, target_table):
    """Truncate the target Unity Catalog table then append a Spark DataFrame.

    Args:
        spark: Active SparkSession.
        df: Spark DataFrame to load.
        target_table: Fully qualified table name (catalog.schema.table).

    Returns:
        Row count of the table after load.
    """
    spark.sql(f"TRUNCATE TABLE {target_table}")
    df.write.mode("append").saveAsTable(target_table)
    return spark.table(target_table).count()
