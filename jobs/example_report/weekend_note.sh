day=$(python3 -c "import datetime, os; print(datetime.date.fromisoformat(os.environ['CRONFLOW_DS']).isoweekday())")
if [ "$day" -lt 6 ]; then
  echo "Weekday, nothing to add"
  exit 99
fi
cronflow xcom push note "Weekend numbers are usually lower."
