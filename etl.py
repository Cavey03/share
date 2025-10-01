# etl_clearvue.py
import os
import pandas as pd
from pymongo import MongoClient
from datetime import datetime
from dateutil import parser

from finance_period import financial_period_for_date

DATA_FILE = "./data/Age Analysis.xlsx"  # master workbook
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = os.environ.get("DB_NAME", "clearvue_bi")

client = MongoClient(MONGO_URI)
db = client[DB_NAME]

def safe_str(x):
    if pd.isna(x): return None
    return str(x).strip()

def parse_date_safe(x):
    if pd.isna(x) or x == "": return None
    try: return parser.parse(str(x)).date()
    except: return None

def load_age_analysis():
    df = pd.read_excel(DATA_FILE, sheet_name="Age_Analysis")
    for _, r in df.iterrows():
        cust = safe_str(r["CUSTOMER_NUMBER"])
        if not cust: continue
        rec = {
            "fin_period": str(r["FIN_PERIOD"]),
            "total_due": r["TOTAL_DUE"],
            "amt_current": r["AMT_CURRENT"],
            "amt_30": r["AMT_30_DAYS"],
            "amt_60": r["AMT_60_DAYS"],
            "amt_90": r["AMT_90_DAYS"],
            "amt_120": r["AMT_120_DAYS"],
            "amt_150": r["AMT_150_DAYS"],
            "amt_180": r["AMT_180_DAYS"],
            "amt_210": r["AMT_210_DAYS"],
            "amt_240": r["AMT_240_DAYS"],
            "amt_270": r["AMT_270_DAYS"],
            "amt_300": r["AMT_300_DAYS"],
            "amt_330": r["AMT_330_DAYS"],
            "amt_360": r["AMT_360_DAYS"],
        }
        db.customers.update_one({"_id": cust}, {"$push": {"age_analysis": rec}}, upsert=True)
    print("Age Analysis loaded.")

def load_customer_account_parameters():
    df = pd.read_excel(DATA_FILE, sheet_name="Customer_Account_Parameters")
    for _, r in df.iterrows():
        cust = safe_str(r["CUSTOMER_NUMBER"])
        param = safe_str(r["PARAMETER"])
        if cust and param:
            db.customers.update_one({"_id": cust}, {"$push": {"account_parameters": param}}, upsert=True)
    print("Customer Account Parameters loaded.")

def load_customer_categories():
    df = pd.read_excel(DATA_FILE, sheet_name="Customer_Categories")
    for _, r in df.iterrows():
        code = str(r["CCAT_CODE"])
        doc = {"_id": code, "desc": r["CCAT_DESC"]}
        db.customer_categories.replace_one({"_id": code}, doc, upsert=True)
    print("Customer Categories loaded.")

def load_customers():
    df = pd.read_excel(DATA_FILE, sheet_name="Customer")
    for _, r in df.iterrows():
        cust = safe_str(r["CUSTOMER_NUMBER"])
        if not cust: continue
        doc = {
            "_id": cust,
            "customer_number": cust,
            "name": safe_str(r.get("CUSTOMER_NAME")),
            "region": {"code": safe_str(r.get("REGION_CODE")), "desc": safe_str(r.get("REGION_DESC"))},
            "rep_code": safe_str(r.get("REP_CODE"))
        }
        db.customers.replace_one({"_id": cust}, doc, upsert=True)
    print("Customers loaded.")

def load_products():
    df = pd.read_excel(DATA_FILE, sheet_name="Products")
    for _, r in df.iterrows():
        code = safe_str(r["INVENTORY_CODE"])
        if not code: continue
        doc = {
            "_id": code,
            "inventory_code": code,
            "desc": safe_str(r.get("DESCRIPTION")),
            "brand_code": safe_str(r.get("BRAND_CODE")),
            "category_code": safe_str(r.get("CATEGORY_CODE")),
            "range_code": safe_str(r.get("RANGE_CODE")),
            "last_cost": r.get("LAST_COST"),
            "stock_ind": safe_str(r.get("STOCK_IND"))
        }
        db.products.replace_one({"_id": code}, doc, upsert=True)
    print("Products loaded.")

def load_sales():
    header = pd.read_excel(DATA_FILE, sheet_name="Sales_Header")
    lines = pd.read_excel(DATA_FILE, sheet_name="Sales_Line")
    for _, h in header.iterrows():
        doc_no = safe_str(h["DOC_NUMBER"])
        if not doc_no: continue
        trans_date = parse_date_safe(h["TRANS_DATE"])
        fin_period = financial_period_for_date(trans_date) if trans_date else None
        sale_doc = {
            "_id": doc_no,
            "doc_number": doc_no,
            "customer_number": safe_str(h["CUSTOMER_NUMBER"]),
            "rep_code": safe_str(h["REP_CODE"]),
            "trans_date": trans_date.isoformat() if trans_date else None,
            "fin_period": fin_period,
            "lines": [],
            "totals": {"invoice_total": h.get("INVOICE_TOTAL")}
        }
        sale_doc["lines"] = [
            {
                "inventory_code": safe_str(r["INVENTORY_CODE"]),
                "qty": r["QTY"],
                "unit_price": r["UNIT_PRICE"],
                "line_total": r["LINE_TOTAL"]
            }
            for _, r in lines[lines["DOC_NUMBER"] == h["DOC_NUMBER"]].iterrows()
        ]
        db.sales.replace_one({"_id": doc_no}, sale_doc, upsert=True)
    print("Sales loaded.")

def load_payments():
    header = pd.read_excel(DATA_FILE, sheet_name="Payment_Header")
    lines = pd.read_excel(DATA_FILE, sheet_name="Payment_Lines")
    for _, h in header.iterrows():
        key = f"{h['CUSTOMER_NUMBER']}:{h['DEPOSIT_REF']}"
        doc = {
            "_id": key,
            "customer_number": safe_str(h["CUSTOMER_NUMBER"]),
            "deposit_ref": safe_str(h["DEPOSIT_REF"]),
            "lines": []
        }
        doc["lines"] = [
            {
                "fin_period": str(r["FIN_PERIOD"]),
                "deposit_date": parse_date_safe(r["DEPOSIT_DATE"]).isoformat() if not pd.isna(r["DEPOSIT_DATE"]) else None,
                "bank_amt": r["BANK_AMT"],
                "discount": r.get("DISCOUNT",0),
                "tot_payment": r["TOT_PAYMENT"]
            }
            for _, r in lines[lines["DEPOSIT_REF"] == h["DEPOSIT_REF"]].iterrows()
        ]
        db.payments.replace_one({"_id": key}, doc, upsert=True)
    print("Payments loaded.")

def main():
    load_customers()
    load_customer_account_parameters()
    load_customer_categories()
    load_products()
    load_sales()
    load_payments()
    load_age_analysis()
    print("ETL complete.")

if __name__ == "__main__":
    main()
