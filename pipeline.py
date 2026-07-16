import sqlite3
import pandas as pd
from prefect import flow, task, get_run_logger
import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SOURCE_DB = os.path.join(BASE_DIR, "data", "shopdata.db")
TARGET_DB = os.path.join(BASE_DIR, "data", "analytics.db")

@task
def extract_raw_data() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Reads raw tables from the legacy SQLite database."""
    conn = sqlite3.connect(SOURCE_DB)
    df_customers = pd.read_sql_query("SELECT * FROM vw_raw_customers", conn)
    df_orders = pd.read_sql_query("SELECT * FROM vw_raw_orders", conn)
    df_rates = pd.read_sql_query("SELECT * FROM vw_exchange_rates", conn)
    conn.close()
    return df_customers, df_orders, df_rates

@task
def transform_customers(df: pd.DataFrame) -> pd.DataFrame:
    """Cleans and deduplicates customer data."""
    df_clean = df.copy()
    df_clean['phone'] = df_clean['phone'].astype(str).str.replace(r'\D', '', regex=True)
    df_clean['phone'] = df_clean['phone'].replace('nan', None)
    df_clean['email'] = df_clean['email'].fillna('unknown@domain.com')
    df_clean['signup_date'] = pd.to_datetime(df_clean['signup_date'])
    df_clean = df_clean.sort_values('signup_date').drop_duplicates(subset=['customer_id'], keep='last')
    df_clean['signup_date'] = df_clean['signup_date'].dt.strftime('%Y-%m-%d')
    return df_clean

@task
def transform_orders(df_orders: pd.DataFrame, df_rates: pd.DataFrame) -> pd.DataFrame:
    """Filters invalid orders and converts amounts to USD."""
    df_clean = df_orders[df_orders['total_amount'] > 0].copy()
    df_clean['currency'] = df_clean['currency'].fillna('USD')
    merged = df_clean.merge(df_rates, how='left', left_on=['order_date', 'currency'], right_on=['date', 'currency'])
    merged['rate_to_usd'] = merged['rate_to_usd'].fillna(1.0)
    merged['usd_amount'] = merged['total_amount'] * merged['rate_to_usd']
    merged = merged.drop(columns=['date', 'rate_to_usd', 'total_amount'])
    return merged

@task
def load_to_analytics(df_customers: pd.DataFrame, df_orders: pd.DataFrame):
    """Saves the cleaned data to the target database."""
    conn = sqlite3.connect(TARGET_DB)
    df_customers.to_sql("dim_customers", conn, if_exists="replace", index=False)
    df_orders.to_sql("fct_orders", conn, if_exists="replace", index=False)
    conn.close()

@flow(name="ShopData_ETL")
def run_pipeline():
    logger = get_run_logger()
    logger.info(f"Connecting to source DB at: {SOURCE_DB}")
    raw_cust, raw_ord, rates = extract_raw_data()
    clean_cust = transform_customers(raw_cust)
    clean_ord = transform_orders(raw_ord, rates)
    load_to_analytics(clean_cust, clean_ord)
    logger.info("Pipeline Complete. Data saved to analytics.db")

if __name__ == "__main__":
    run_pipeline()