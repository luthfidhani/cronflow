import os
import random

import cronflow

rows = [{"product": p, "amount": random.randint(10, 500)} for p in ("tea", "coffee", "bread", "honey")]
print(f"Extracted {len(rows)} rows for {os.environ['REPORT_NAME']} on {os.environ['CRONFLOW_DS']}")
cronflow.xcom_push("rows", rows)
