"""Optional: capture the real rendered dashboard and a fictional scenario."""
from argparse import ArgumentParser
from datetime import datetime
from pathlib import Path
import json
import tempfile

from playwright.sync_api import sync_playwright
from monitoring_dashboard.contract import normalize
from monitoring_dashboard.render import render


def main():
    parser = ArgumentParser()
    parser.add_argument("--demo-output", type=Path, required=True)
    parser.add_argument("--media-dir", type=Path, default=Path("docs/media"))
    args = parser.parse_args()
    snapshot = json.loads((args.demo_output / "dashboard-snapshot.json").read_text())
    demo_time = datetime.fromisoformat(snapshot["sources"]["cycles"]["sampled_at"])
    fixture_path = Path("tests/dashboard/fixtures/nominal.json")
    fixture = json.loads(fixture_path.read_text())
    fixture_time = datetime.fromisoformat(fixture["sources"]["cycles"]["sampled_at"].replace("Z", "+00:00"))
    args.media_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as temp:
        scenario = Path(temp) / "scenario.html"
        scenario.write_text(render(normalize(fixture, fixture_time), fixture=True), encoding="utf-8")
        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=True)
            for name, viewport, source, clock, full in (
                ("dashboard-overview", {"width": 1500, "height": 1000}, args.demo_output / "dashboard.html", demo_time, False),
                ("dashboard-desktop", {"width": 1500, "height": 1000}, args.demo_output / "dashboard.html", demo_time, True),
                ("dashboard-mobile", {"width": 430, "height": 900}, args.demo_output / "dashboard.html", demo_time, False),
                ("dashboard-scenario", {"width": 1500, "height": 1000}, scenario, fixture_time, True),
            ):
                page = browser.new_page(viewport=viewport, device_scale_factor=1)
                page.clock.install(time=clock)
                page.route("**/*", lambda route: route.continue_() if route.request.url.startswith("file:") else route.abort())
                page.goto(source.resolve().as_uri())
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
                page.screenshot(path=str(args.media_dir / (name + ".png")), full_page=full)
                page.close()
            browser.close()


if __name__ == "__main__":
    main()
