"""Browser regression on an isolated Hermes dashboard; see README for usage."""

import argparse
import os
import re
import secrets
import shutil
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

from playwright.sync_api import expect, sync_playwright

REPO = Path(__file__).resolve().parents[1]
CONFIG = "plugins:\n  enabled: [a2a-async]\na2a_agents:\n  peer:\n    url: http://127.0.0.1:9\n"

# Convert CSS colors (including color-mix serialization) to sRGB. Composite
# foreground alpha and row opacity before measuring WCAG contrast.
CONTRAST = """el => {
  const ctx = document.createElement('canvas').getContext('2d');
  function rgba(color) {
    ctx.clearRect(0, 0, 1, 1); ctx.fillStyle = color; ctx.fillRect(0, 0, 1, 1);
    return Array.from(ctx.getImageData(0, 0, 1, 1).data, n => n / 255);
  }
  function blend(top, bottom, alpha) {
    return bottom.slice(0, 3).map((b, i) => top[i] * alpha + b * (1 - alpha));
  }
  const chain = [];
  for (let node = el; node; node = node.parentElement) chain.unshift(getComputedStyle(node));
  let bg = [1, 1, 1], opacity = 1;
  for (const style of chain) {
    const fill = rgba(style.backgroundColor);
    opacity *= Number(style.opacity);
    bg = blend(fill, bg, fill[3] * opacity);
  }
  const ink = rgba(getComputedStyle(el).color);
  const fg = blend(ink, bg, ink[3] * opacity);
  function luminance(rgb) {
    return rgb.map(v => v <= .04045 ? v / 12.92 : ((v + .055) / 1.055) ** 2.4)
      .reduce((sum, v, i) => sum + v * [.2126, .7152, .0722][i], 0);
  }
  const values = [luminance(bg), luminance(fg)].sort((a, b) => a - b);
  return (values[1] + .05) / (values[0] + .05);
}"""


def check_dashboard(url, chrome, screenshot):
    with sync_playwright() as pw:
        browser = pw.chromium.launch(executable_path=chrome)
        page = browser.new_page(viewport={"width": 1440, "height": 960})
        errors = []
        page.on("pageerror", lambda error: errors.append(error.stack or str(error)))
        page.goto(url + "/a2a")
        view = page.locator(".a2a-page")
        active = view.get_by_role("row", name=re.compile(r"\balpha\b"))
        idle = view.get_by_role("row", name=re.compile(r"\bbeta\b"))
        try:
            expect(active).to_be_visible(timeout=10_000)
        except AssertionError as exc:
            raise AssertionError(f"A2A overview did not render; page errors: {errors}") from exc
        expect(idle).to_be_visible()
        probes = {
            "active profile": active.get_by_text("alpha", exact=True),
            "inactive profile": idle.get_by_text("beta", exact=True),
            "task count": active.get_by_role("cell", name="1", exact=True).first,
            "selected tab": view.get_by_text("Overview", exact=True),
            "window control": view.get_by_role("combobox").first,
            "refresh label": view.get_by_role("button", name="Refresh"),
        }
        ratios = {label: locator.evaluate(CONTRAST) for label, locator in probes.items()}
        print("Contrast:", {label: round(ratio, 2) for label, ratio in ratios.items()}, flush=True)
        if screenshot:
            page.screenshot(path=screenshot)
        assert min(ratios.values()) >= 4.5, f"Unreadable dashboard text: {ratios}"
        view.get_by_role("group", name="Activity window").get_by_role("combobox").click()
        view.get_by_role("option", name="7 days").click()
        expect(view.get_by_text(re.compile(r"configured profiles, window 7d"))).to_be_visible()
        active.click()
        expect(view.get_by_role("row", name=re.compile("visible-task"))).to_be_visible()
        expect(view.get_by_role("group", name="Local profile").get_by_role("combobox")).to_have_text("alpha")
        view.get_by_role("row", name=re.compile("visible-task")).click()
        result = view.get_by_text("fixture result", exact=True)
        expect(result).to_be_visible()
        assert result.evaluate(CONTRAST) >= 4.5, "Unreadable task result"
        view.get_by_role("button", name="Watches").click()
        expect(view.get_by_text(re.compile(r"No (active )?watches", re.I))).to_be_visible()
        view.get_by_role("button", name="Refresh").click()
        expect(active).to_be_visible()
        assert not errors, errors
        print("Dashboard window, profile filter, task detail, Watches and Refresh passed; no page errors.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--core", type=Path, required=True, help="Hermes checkout with built dashboard")
    parser.add_argument("--chrome", default=shutil.which("google-chrome") or shutil.which("chromium"))
    parser.add_argument("--screenshot", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="a2a-dashboard-") as temp:
        home = Path(temp) / ".hermes"
        stage = home / "plugins/a2a-async"
        stage.mkdir(parents=True)
        for name in ("__init__.py", "plugin.yaml"):
            shutil.copy2(REPO / name, stage)
        for name in ("dashboard", "a2a_async_plugin"):
            shutil.copytree(REPO / name, stage / name, ignore=shutil.ignore_patterns("__pycache__"))
        for directory in (home, home / "profiles/alpha", home / "profiles/beta"):
            directory.mkdir(parents=True, exist_ok=True)
            (directory / "config.yaml").write_text(CONFIG)
        env = {key: os.environ[key] for key in ("PATH", "LANG", "TMPDIR") if key in os.environ}
        env.update(HOME=temp, HERMES_HOME=str(home), HERMES_DASHBOARD_SESSION_TOKEN=secrets.token_urlsafe(32))
        subprocess.run(
            [str(args.core / ".venv/bin/python"), "-c",
             "from a2a_async_plugin.protocol import TaskStore, STATE_COMPLETED; import sys; "
             "s = TaskStore(sys.argv[1]); s.create('visible-task', 'fixture', 'peer', direction='outbound'); "
             "s.complete('visible-task', STATE_COMPLETED, 'fixture result')",
             str(home / "profiles/alpha/a2a_tasks.db")],
            env={**env, "PYTHONPATH": os.pathsep.join((str(stage), str(args.core)))}, check=True,
        )
        log_path = Path(temp) / "dashboard.log"
        with log_path.open("w") as log, subprocess.Popen(
            [str(args.core / ".hermes/bin/hermes"), "dashboard", "--host", "127.0.0.1", "--port", "0",
             "--skip-build", "--no-open"], env=env, cwd=temp, stdout=log, stderr=subprocess.STDOUT,
        ) as server:
            try:
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline and server.poll() is None:
                    match = re.search(r"HERMES_DASHBOARD_READY port=(\d+)", log_path.read_text())
                    if match:
                        break
                    time.sleep(0.2)
                else:
                    raise RuntimeError(f"Dashboard did not start:\n{log_path.read_text()}")
                url = f"http://127.0.0.1:{match.group(1)}"
                try:
                    with urlopen(url + "/api/plugins/a2a-async/overview", timeout=5) as response:
                        raise AssertionError(f"Unauthenticated overview returned {response.status}")
                except HTTPError as error:
                    assert error.code == 401, error
                check_dashboard(url, args.chrome, args.screenshot)
            finally:
                if server.poll() is None:
                    server.terminate()
                    try:
                        server.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        server.kill()


if __name__ == "__main__":
    main()
