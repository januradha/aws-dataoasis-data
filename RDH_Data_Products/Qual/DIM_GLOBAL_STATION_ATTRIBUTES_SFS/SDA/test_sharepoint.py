# Databricks notebook source
# Install if needed
%pip install Office365-REST-Python-Client
dbutils.library.restartPython()

# COMMAND ----------

from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential

site_url = "https://totalworkplace.sharepoint.com/sites/SuiviSIS"

# Authenticate
ctx = ClientContext(site_url).with_credentials(
    ClientCredential(client_id, client_secret)  # Ensure client_id and client_secret are correct and the app is registered in Azure AD
)

web = ctx.web
ctx.load(web)
ctx.execute_query()

print(f"Connected to SharePoint site: {web.properties['Title']}")

# COMMAND ----------

# Read SharePoint List

list_title = "SuiviSISData"

sp_list = ctx.web.lists.get_by_title(list_title)

list_items = sp_list.items.get().execute_query()

data_list = [item.properties for item in list_items]

pdf = pd.DataFrame(data_list)

print(f"Rows read: {len(pdf)}")
display(pdf.head())

# COMMAND ----------

# Convert to Spark DataFrame
df = spark.createDataFrame(pdf)

display(df)

# COMMAND ----------

#Save as Delta Table

output_path = "dbfs:/tmp/sharepoint/SuiviSIS.csv"

(
    df.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(output_path)
)