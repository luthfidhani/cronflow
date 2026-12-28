"""Helpers for Python tasks. `shared/` is on PYTHONPATH, so `import cronflow` just works."""
import json
import os
import subprocess


def _run(*args, stdin=None):
    r = subprocess.run(["cronflow", *args], input=stdin, stdout=subprocess.PIPE, universal_newlines=True, check=True)
    return r.stdout[:-1]


def xcom_push(key, value):
    """Strings are stored as they are, everything else as JSON."""
    _run("xcom", "push", key, stdin=value if isinstance(value, str) else json.dumps(value))


def xcom_pull(key, task=None, job=None, default=None, as_json=False):
    args = ["xcom", "pull", key]
    for name, v in (("--task", task), ("--job", job), ("--default", default)):
        if v is not None:
            args += [name, v]
    out = _run(*args)
    return json.loads(out) if as_json else out


def var(key, default=None):
    return _run("var", "get", key, *([] if default is None else ["--default", default]))


def conf():
    """The JSON given in "Trigger with config"."""
    return json.loads(os.environ.get("CRONFLOW_CONF", "{}"))
