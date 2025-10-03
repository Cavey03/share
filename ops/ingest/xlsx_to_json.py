import argparse, re
import pandas as pd
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("--file", required=True)
a = p.parse_args()

out = Path("ops/mongo/init/data")
out.mkdir(parents=True, exist_ok=True)

xlsx = pd.ExcelFile(a.file, engine="openpyxl")
for sheet in xlsx.sheet_names:
    df = xlsx.parse(sheet)
    df = df.convert_dtypes()
    df = df.where(pd.notnull(df), None)
    coll = re.sub(r"\W+", "_", sheet.strip()).lower()
    out_file = out / f"{coll}.json"
    df.to_json(out_file, orient="records", indent=2, date_format="iso")
    print(f"Wrote {out_file} ({len(df)} rows)")
print("Done.")
