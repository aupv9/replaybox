"""R01: chạy cùng một kịch bản transaction qua cả bốn adapter.

Mỗi client nhận DATABASE_URL và PAYLOAD (JSON), rồi thực hiện ba transaction, mỗi
transaction ghi một dòng `business` và enqueue một event có key trùng với tên dòng:

  <lang>-commit    commit, in UUID của event ra stdout
  <lang>-rollback  rollback sau khi enqueue thành công
  <lang>-invalid   payload không hợp lệ, enqueue phải lỗi, rồi rollback

Chỉ `<lang>-commit` được phép để lại dữ liệu.
"""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from testdb import ROOT, temporary_database

PAYLOAD = {"orderId": "O81", "amountMinor": 120000, "currency": "VND", "note": "Đã duyệt <&> \"x\""}
HERE = ROOT / "tests/clients"
CLIENTS = {
    "python": [[sys.executable, "client.py"]],
    "node": [["npm", "ci", "--silent"], ["node", "client.js"]],
    "go": [["go", "run", "."]],
    "java": [
        ["mvn", "-q", "-B", "-f", str(ROOT / "adapters/java/pom.xml"), "install"],
        ["mvn", "-q", "-B", "compile", "exec:java"],
    ],
}


def run(lang, url):
    env = {**os.environ, "DATABASE_URL": url, "PAYLOAD": json.dumps(PAYLOAD)}
    cwd = HERE if lang == "python" else HERE / lang
    for command in CLIENTS[lang]:
        result = subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True)
        if result.returncode:
            return f"{command} exited with {result.returncode}\n{result.stdout}{result.stderr}"

    with psycopg.connect(url) as db:
        business = db.execute(
            "SELECT name FROM business WHERE starts_with(name, %s)", (f"{lang}-",)
        ).fetchall()
        events = db.execute(
            "SELECT stream, kind, id::text, payload FROM relaybox.event WHERE starts_with(stream, %s)",
            (f"{lang}-",),
        ).fetchall()
    if business != [(f"{lang}-commit",)]:
        return f"unexpected business rows: {business}"
    if events != [(f"{lang}-commit", "order.created.v1", result.stdout.strip(), PAYLOAD)]:
        return f"unexpected events: {events}, client printed {result.stdout!r}"
    return None


def main():
    langs = sys.argv[1:] or list(CLIENTS)
    with temporary_database() as url:
        with psycopg.connect(url) as db:
            db.execute("CREATE TABLE business (name text PRIMARY KEY)")
        with ThreadPoolExecutor(len(langs)) as pool:
            errors = list(pool.map(lambda lang: run(lang, url), langs))
    for lang, error in zip(langs, errors):
        print(f"FAIL {lang}: {error}" if error else f"ok   {lang}")
    sys.exit(any(errors))


if __name__ == "__main__":
    main()
