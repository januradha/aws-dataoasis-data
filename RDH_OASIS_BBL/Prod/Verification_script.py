# Databricks notebook source
# Define the base path
base_path='s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/BBL/'
# Define the full path to the base directory
full_path = f'{base_path}/BBL_IN/'
print(full_path)
dbutils.fs.ls(f'{full_path}')
