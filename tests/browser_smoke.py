"""Optional end-to-end demo test: python tests/browser_smoke.py"""
import os
import re
import subprocess
from pathlib import Path
import sys
import tempfile

from playwright.sync_api import expect, sync_playwright


with tempfile.TemporaryDirectory() as tmp:
    root = Path(__file__).resolve().parents[1]
    hosted = bool(os.environ.get("QUEUEMETER_HOSTED_SMOKE"))
    if hosted:
        command = [sys.executable, "-m", "uvicorn", "app:app", "--port", "0"]
    else:
        command = [sys.executable, str(root / "queue_meter.py"), "--port", "0", "--db", str(Path(tmp) / "smoke.db")]
    with subprocess.Popen(command, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as server:
        try:
            for line in server.stdout:
                found = re.search(r"http://127\.0\.0\.1:[0-9]+", line)
                if found:
                    url = found.group()
                    break
            else:
                raise RuntimeError("The demo server did not start.")
            with sync_playwright() as browser_driver:
                browser = browser_driver.chromium.launch(executable_path=os.environ.get("CHROMIUM_PATH"))
                page = browser.new_page(viewport={"width": 414, "height": 896})
                errors = []
                page.on("pageerror", lambda exc: errors.append(str(exc)))
                page.goto(url)
                expect(page.get_by_role("heading", name="Watch the queue recover.")).to_be_visible()
                page.get_by_role("button", name="Enqueue burst").click()
                expect(page.locator("#ready")).to_have_text("12")
                page.get_by_role("button", name="Crash after claim").click()
                expect(page.locator("#leased")).to_have_text("1")
                page.get_by_role("button", name="Process ready jobs").click()
                expect(page.locator("#done")).to_have_text("7")
                expect(page.locator("#delayed")).to_have_text("4")
                page.get_by_role("button", name="Advance clock +20s").click()
                expect(page.locator("#leased")).to_have_text("0")
                page.get_by_role("button", name="Process ready jobs").click()
                expect(page.locator("#done")).to_have_text("8")
                page.get_by_role("button", name="Advance clock +20s").click()
                page.get_by_role("button", name="Process ready jobs").click()
                expect(page.locator("#dead")).to_have_text("4")
                expect(page.locator("#events")).to_contain_text("attempts exhausted")
                page.reload()
                expect(page.locator("#dead")).to_have_text("4")
                if hosted:
                    isolated = browser.new_page()
                    isolated.goto(url)
                    expect(isolated.get_by_role("button", name="Enqueue burst")).to_be_enabled()
                    expect(isolated.locator("#dead")).to_have_text("0")
                    isolated.close()
                page.get_by_label("Show").select_option("dead")
                expect(page.get_by_role("button", name="Inspect job 12")).to_be_visible()
                page.get_by_role("button", name="Inspect job 12").click()
                expect(page.locator("#trace-title")).to_have_text("Job #12")
                expect(page.locator("#trace-events")).to_contain_text("attempts exhausted")
                page.get_by_role("button", name="Replay this dead letter").click()
                expect(page.locator("#dead")).to_have_text("3")
                expect(page.locator("#redrives")).to_have_text("1")
                expect(page.locator("#trace-events")).to_contain_text("Synthetic failure cleared; redriven.")
                page.get_by_role("button", name="Process ready jobs").click()
                expect(page.locator("#recovered")).to_have_text("1")
                expect(page.locator("#trace-events")).to_contain_text("Worker acknowledged success.")
                expect(page.locator("#trace-summary")).to_contain_text("4 leases across all runs")
                page.get_by_role("button", name="Reset demo").click()
                expect(page.locator("#dead")).to_have_text("0")
                assert not errors, errors
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "viewport overflow"
                browser.close()
                print("Browser smoke passed: burst, crash, retry, DLQ, reload, inspect, replay, recover, reset.")
        finally:
            server.terminate()
