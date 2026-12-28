import cronflow

rows = cronflow.xcom_pull("rows", task="extract", as_json=True)
total = sum(r["amount"] for r in rows)
print("Total:", total)
cronflow.xcom_push("total", total)
