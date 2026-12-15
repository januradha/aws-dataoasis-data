# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

# DBTITLE 1,Install dependencies
# Run this cell first after every cluster restart
%pip install paramiko

# COMMAND ----------

# DBTITLE 1,RDH Missing Files - Main Process
# Databricks Notebook

import paramiko
import json
import logging
import re
import time
import base64
import os
import requests
import urllib3

from collections import defaultdict
from datetime import datetime, timedelta, timezone

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# ==========================================================
# CONFIGURATION
# ==========================================================
SENDER_EMAIL = rdh_reporting_SENDER_EMAIL
RECIPIENT_EMAILS = rdh_reporting_RECIPIENT_EMAILS

# ==========================================================
# EXCLUDED AFFILIATES
# ==========================================================

AFFILIATES_LIST = [
    # Add excluded country codes here, e.g. "XX", "YY"
]

# ==========================================================
# LOGGING
# ==========================================================

logger = logging.getLogger("RDH_MISSING_FILES")
logger.setLevel(logging.INFO)



SECRET_SCOPE = "sftp-prod-secrets"


def get_sftp_credentials():
    """Reads SFTP credentials from Databricks secret scope."""
    return {
        "host":     dbutils.secrets.get(scope=SECRET_SCOPE, key="host"),
        "username": dbutils.secrets.get(scope=SECRET_SCOPE, key="username"),
        "password": dbutils.secrets.get(scope=SECRET_SCOPE, key="password"),
        "port":     dbutils.secrets.get(scope=SECRET_SCOPE, key="port"),
    }


def get_mailjet_credentials():
    """Reads Mailjet SMTP credentials from Databricks secret scope."""
    return {
        "api_key":    dbutils.secrets.get(scope=SECRET_SCOPE, key="mailjet_api_key"),
        "api_secret": dbutils.secrets.get(scope=SECRET_SCOPE, key="mailjet_api_secret"),
    }


# ==========================================================
# FUNCTIONS
# ==========================================================

def extract_country_and_date(filename):

    match = re.search(
        r'_(\w+)_([0-9]{8})',
        filename
    )

    if match:

        country = match.group(1)

        if country not in AFFILIATES_LIST:

            date_str = match.group(2)

            try:

                file_date = datetime.strptime(
                    date_str,
                    "%Y%m%d"
                )

                return country, file_date

            except Exception:

                logger.warning(
                    f"Invalid date found in {filename}"
                )

    return None, None


def generate_expected_dates():
    """Returns last 100 days up to and including today."""
    today      = datetime.now(timezone.utc).date()
    start_date = today - timedelta(days=100)
    end_date   = today

    dates = [
        start_date + timedelta(days=i)
        for i in range((end_date - start_date).days + 1)
    ]

    return start_date, end_date, dates


def find_missing_record_by_affiliate(transactionheader_data):
    """
    For each file type and country, finds missing dates in the
    last 100 days and returns the expected missing file names.
    Output structure per entry:
      {
        "file_type": {
          "country": {
            "missing_count": N,
            "missing_files": ["file_type_country_YYYYMMDD", ...]
          }
        }
      }
    """
    start_date, end_date, expected_dates = generate_expected_dates()

    expected_set = set(
        d.strftime("%Y%m%d") for d in expected_dates
    )

    missing_record = {}

    for key, filenames in transactionheader_data.items():

        logger.info(f"Processing {key}")

        country_dates = defaultdict(list)

        for filename in filenames:
            country, file_date = extract_country_and_date(filename)

            if country and file_date:
                date_only = file_date.date()
                if start_date <= date_only <= end_date:
                    country_dates[country].append(date_only)

        missing_by_country = {}

        for country, dates in country_dates.items():
            present_set   = set(d.strftime("%Y%m%d") for d in dates)
            missing_dates = sorted(list(expected_set - present_set))

            missing_by_country[country] = {
                "missing_count": len(missing_dates),
                "missing_files": [
                    f"{key}_{country}_{d}" for d in missing_dates
                ]
            }

            logger.info(
                f"{key} | {country} | {len(missing_dates)} missing dates"
            )

        missing_record[key] = missing_by_country
        logger.info(f"Completed {key}")

    return json.dumps(missing_record, indent=2)


def send_email_with_attachment(local_file_path):
    """
    Sends JSON report via Mailjet REST API.
    SSL verification disabled to work through corporate proxy.
    """
    mailjet_creds   = get_mailjet_credentials()
    file_name       = os.path.basename(local_file_path)

    with open(local_file_path, "rb") as f:
        encoded_content = base64.b64encode(f.read()).decode("utf-8")

    payload = {
        "Messages": [{
            "From": {
                "Email": SENDER_EMAIL,
                "Name":  "RDH REPORTING NOTIFICATION - Missing Files"
            },
            "To":      [{"Email": email} for email in RECIPIENT_EMAILS],
            "Subject": "RDH PROD REPORTING NOTIFICATION - Missing Files",
            "TextPart": "Attached is the list of missing files for the last 100 days.",
            "Attachments": [{
                "ContentType":    "application/json",
                "Filename":       file_name,
                "Base64Content":  encoded_content
            }]
        }]
    }

    session = requests.Session()
    session.verify = False

    adapter = requests.adapters.HTTPAdapter(
        max_retries=requests.adapters.Retry(
            total=3,
            backoff_factor=2,
            status_forcelist=[429, 500, 502, 503, 504]
        )
    )
    session.mount("https://", adapter)

    response = session.post(
        "https://api.mailjet.com/v3.1/send",
        auth=(
            mailjet_creds["api_key"],
            mailjet_creds["api_secret"]
        ),
        json=payload,
        timeout=(10, 120)  # (connect timeout, read timeout)
    )

    if response.status_code == 200:
        logger.info("Email sent successfully via Mailjet REST API")
    else:
        raise Exception(
            f"Mailjet error {response.status_code}: {response.text}"
        )


def get_sftp_connection(sftp_host, sftp_port, sftp_username, sftp_password):

    transport = paramiko.Transport(
        (sftp_host, sftp_port)
    )

    transport.banner_timeout = 30
    transport.auth_timeout = 30

    transport.connect(
        username=sftp_username,
        password=sftp_password
    )

    sftp = paramiko.SFTPClient.from_transport(
        transport
    )

    return transport, sftp


# ==========================================================
# MAIN PROCESS
# ==========================================================

try:

    logger.info("Starting process")

    # --- Retrieve SFTP credentials from Databricks secret scope ---
    sftp_secrets  = get_sftp_credentials()
    sftp_host     = sftp_secrets["host"]
    sftp_username = sftp_secrets["username"]
    sftp_password = sftp_secrets["password"]
    sftp_port     = int(sftp_secrets["port"])

    current_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    local_file   = f"/tmp/rdh_missing_data_report_{current_date}.json"

    transport = None
    sftp      = None

    max_attempts = 3
    attempt      = 0

    while attempt < max_attempts:

        try:

            transport, sftp = get_sftp_connection(
                sftp_host,
                sftp_port,
                sftp_username,
                sftp_password
            )

            logger.info("Connected to SFTP successfully")

            files = [
                f
                for f in sftp.listdir(REMOTE_DIR)
                if re.search(r"\d{8}", f)
            ]

            logger.info(f"Files found: {len(files)}")

            transactionheader_data = {
                "Transactions": [],
                "TransactionPayment": [],
                "TransactionHeader": [],
                "PoiReferentiel": [],
                "Article": []
            }

            for filename in files:

                key = filename.split("_")[0]

                if key in transactionheader_data:

                    transactionheader_data[key].append(
                        filename
                    )

            json_data = find_missing_record_by_affiliate(
                transactionheader_data
            )

            # --- Save JSON report to /tmp ---
            with open(local_file, "w") as f:
                f.write(json_data)

            logger.info(f"Report saved to: {local_file}")

            sftp.close()
            transport.close()

            break  # SFTP done — exit retry loop

        except Exception as e:

            attempt += 1

            logger.error(
                f"SFTP attempt {attempt} failed: {str(e)}"
            )

            try:
                if sftp:
                    sftp.close()
            except Exception:
                pass

            try:
                if transport:
                    transport.close()
            except Exception:
                pass

            time.sleep(2 ** attempt)

    if attempt == max_attempts:
        raise Exception("SFTP failed after maximum retries")

    # --- Attempt email via Mailjet SMTP (port 465) ---
    try:
        send_email_with_attachment(local_file)
        logger.info("Email sent successfully")
    except Exception as mail_err:
        logger.warning(
            f"Email could not be sent: {mail_err}. "
            f"Report is saved at: {local_file}"
        )

    logger.info("Process completed successfully")

except Exception as e:

    logger.error(f"Job failed: {str(e)}")

    raise