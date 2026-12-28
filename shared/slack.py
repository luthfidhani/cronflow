#!/usr/bin/env python3
"""Slack notification. Use it as an `on:` hook, or `from slack import send` in a Python task.

Needs a variable called slack_webhook_url (store it encrypted).
"""
import json
import os
import urllib.request

import cronflow


def send(text):
    url = cronflow.var("slack_webhook_url", default="")
    if not url:
        print("Not sent: variable slack_webhook_url is not set")
        return
    req = urllib.request.Request(url, json.dumps({"text": text}).encode(), {"Content-Type": "application/json"})
    urllib.request.urlopen(req, timeout=15).read()
    print("Sent to Slack")


if __name__ == "__main__":
    e = os.environ
    name = e["CRONFLOW_JOB"] + ("." + e["CRONFLOW_TASK"] if e["CRONFLOW_TASK"] else "")
    icon = ":white_check_mark:" if e["CRONFLOW_STATE"] == "success" else ":red_circle:"
    lines = [f"{icon} *{name}* {e['CRONFLOW_STATE']}", f"Run: {e['CRONFLOW_LOGICAL_DATE']}"]
    if e["CRONFLOW_ERROR"]:
        lines.append(f"Error: {e['CRONFLOW_ERROR']}")
    send("\n".join(lines + [f"<{e['CRONFLOW_URL']}|Open in cronflow>"]))
