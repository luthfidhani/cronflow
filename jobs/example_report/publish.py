import cronflow

total = cronflow.xcom_pull("total", task="total")
top = cronflow.xcom_pull("top", task="top_product")
note = cronflow.xcom_pull("note", task="weekend_note", default="")
summary = f"Total {total}, top product {top}. {note}".strip()
print(summary)
cronflow.xcom_push("summary", summary)
