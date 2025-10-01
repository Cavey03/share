# export_aggregates.py
import os
import csv
from pymongo import MongoClient
from datetime import datetime, timedelta

MONGO_URI = os.environ.get("MONGO_URI","mongodb://localhost:27017")
DB_NAME = os.environ.get("DB_NAME","clearvue_bi")
EXPORT_DIR = os.environ.get("EXPORT_DIR","./exports")

os.makedirs(EXPORT_DIR, exist_ok=True)
client = MongoClient(MONGO_URI)
db = client[DB_NAME]

def export_sales_monthly():
    pipeline = [
        {"$unwind":"$lines"},
        {"$group": {"_id":"$fin_period", "total_sales":{"$sum":"$lines.total_line_price"}, "invoices":{"$sum":1}}},
        {"$sort":{"_id":1}}
    ]
    res = list(db.sales.aggregate(pipeline))
    out_file = os.path.join(EXPORT_DIR,"sales_monthly.csv")
    with open(out_file,"w",newline='') as f:
        w = csv.writer(f)
        w.writerow(["fin_period","total_sales","invoices"])
        for r in res:
            w.writerow([r["_id"], r.get("total_sales",0), r.get("invoices",0)])
    print("exported", out_file)

def export_recent_payments(days=7):
    cutoff = datetime.utcnow() - timedelta(days=days)
    res = list(db.payments.find({"last_seen": {"$gte": cutoff.isoformat()}}))
    out_file = os.path.join(EXPORT_DIR,"recent_payments.csv")
    with open(out_file,"w",newline='') as f:
        w = csv.writer(f)
        w.writerow(["_id","customer_number","deposit_ref","deposit_date","tot_payment","last_seen"])
        for r in res:
            line = r.get("lines",[{}])[0]
            w.writerow([r.get("_id"), r.get("customer_number"), r.get("deposit_ref"), line.get("deposit_date"), line.get("tot_payment"), r.get("last_seen")])
    print("exported", out_file)

if __name__ == "__main__":
    export_sales_monthly()
    export_recent_payments()
