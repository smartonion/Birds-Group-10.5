import argparse
import json
import os
import re
import sys
import tempfile
import time
from datetime import date, datetime, timedelta, timezone
from http.client import IncompleteRead
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from urllib.robotparser import RobotFileParser

from birdcast.producer import load_observations

SITE = "https://dashboard.birdcast.org"
AGENT = "BirdMigrationUniversityProject/1.0"
DATA = Path(__file__).resolve().parent / "data"
FIELDS = {
    "localTime": "local_time",
    "numAloft": "birds_aloft",
    "avgSpeed": "ground_speed_mph",
    "avgDirection": "direction_deg",
    "meanHeight": "mean_height_ft_agl",
    "isHigh": "high",
    "avgSpeedLevel": "avg_speed_level",
    "maxHeight": "max_height_source",
    "vid": "vid",
}

IDENT = r"[a-zA-Z_$][\w$]*"
STRING = r'"(?:\\.|[^"\\])*"'
NUMBER = r"-?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?"
TOKEN = re.compile(rf"\s*({STRING}|{NUMBER}|{IDENT}|[{{}}\[\]:,])")
ARG = re.compile(rf"\s*({STRING}|{NUMBER}|\{{\}}|\[\]|true|false|null|void 0)\s*(?:,|$)")


class Dashboard:
    """Read literals and shared observation objects from BirdCast's Nuxt state."""

    def __init__(self, html):
        script = re.search(r"<script\b[^>]*>\s*window\.__NUXT__\s*=\s*(.*?)</script>", html, re.S)
        if not script:
            raise ValueError("Dashboard HTML has no embedded Nuxt state")
        wrapper = re.fullmatch(r"\(function\(([^()]*)\)\{(.*?)return (.+)\}\((.*)\)\);?", script[1].strip(), re.S)
        if not wrapper:
            raise ValueError("Unrecognized Nuxt state format")
        names, setup, body, args = wrapper.groups()
        region = re.search(r'"Region:0"\s*:\s*\{', body)
        if not region:
            raise ValueError("Dashboard has no region component")
        self.body = body[region.end():]
        self.aliases = {}
        pos = 0
        for name in names.split(",") if names else ():
            arg = ARG.match(args, pos)
            if not arg:
                raise ValueError("Unrecognized Nuxt argument")
            self.aliases[name] = arg[1]
            pos = arg.end()
        if pos != len(args):
            raise ValueError("Nuxt argument count changed")
        self.shared = {}
        for alias, key, value in re.findall(rf"(?:^|;)({IDENT})\.({IDENT})=({STRING}|{NUMBER}|{IDENT})(?=;|$)", setup):
            if key in FIELDS or key == "utc":
                self.shared.setdefault(alias, {})[key] = value

    def literal(self, token):
        if token in self.shared:
            return {key: self.literal(value) for key, value in self.shared[token].items()}
        raw = self.aliases.get(token, token)
        if raw == "void 0":
            return None
        if re.fullmatch(NUMBER, raw):
            return float(raw) if any(c in raw for c in ".eE") else int(raw)
        try:
            return json.loads(raw)
        except ValueError:
            raise ValueError("Unrecognized literal in the dashboard migration data") from None

    def field(self, name):
        match = re.search(rf'(?:^|[{{,])\s*(?:{name}|"{name}")\s*:', self.body)
        if not match:
            raise ValueError(f"Missing dashboard field {name}")
        pos = match.end()

        def take():
            nonlocal pos
            token = TOKEN.match(self.body, pos)
            if not token:
                raise ValueError(f"Unexpected token in {name}")
            pos = token.end()
            return token[1]

        def read(token):
            if token not in ("{", "["):
                return self.literal(token)
            obj = token == "{"
            result = {} if obj else []
            end = "}" if obj else "]"
            token = take()
            if token == end:
                return result
            while True:
                if obj:
                    key = json.loads(token) if token.startswith('"') else token
                    if take() != ":":
                        raise ValueError(f"Invalid object in {name}")
                    result[key] = read(take())
                else:
                    result.append(read(token))
                token = take()
                if token == end:
                    return result
                if token != ",":
                    raise ValueError(f"Invalid separator in {name}")
                token = take()

        return read(take())


def observations(html, region, night, url):
    page = Dashboard(html)
    if page.field("region")["code"] != region or page.field("night") != str(night):
        raise ValueError("Dashboard returned another region or night")
    if page.field("offSeasonDate") or not page.field("hasNightlyData") or page.field("live"):
        return []
    data = page.field("migrationLiveDataFromApi")
    if data["regionCode"] != region or not isinstance(data["nightSeries"], list):
        raise ValueError("Missing interval series or incorrect payload region")
    records = {}
    for row in data["nightSeries"]:
        local = datetime.fromisoformat(row["localTime"])
        if local.date() not in (night, night + timedelta(days=1)):
            raise ValueError("Interval lies outside the selected local night")
        stamp = datetime.fromisoformat(row["utc"])
        if stamp.tzinfo is None:
            raise ValueError("Interval UTC timestamp is missing its offset")
        stamp = stamp.astimezone(timezone.utc)
        utc = stamp.isoformat().replace("+00:00", "Z")
        event = {
            "schema_version": 1, "source": "BirdCast Migration Dashboard",
            "region": region, "night": str(night), "time_zone": data["timezoneName"],
            "source_url": url, "event_type": "interval", "event_id": f"{region}|interval|{utc}",
            "observed_at": utc, "source_utc": row["utc"],
            **{target: row.get(source) for source, target in FIELDS.items()},
        }
        if stamp in records and records[stamp] != event:
            raise ValueError(f"Conflicting interval measurements at {utc}")
        records[stamp] = event
    return [records[stamp] for stamp in sorted(records)]


def fetch(url, delay=3):
    for attempt in range(2):
        try:
            with urlopen(Request(url, headers={"User-Agent": AGENT}), timeout=20) as response:
                return response.read().decode("utf-8")
        except HTTPError as error:
            if error.code not in (500, 502, 503, 504) or error.headers.get("Retry-After") or attempt:
                raise
        except (URLError, TimeoutError, IncompleteRead):
            if attempt:
                raise
        time.sleep(max(3, delay))


def crawler_rules():
    rules = RobotFileParser()
    try:
        rules.parse(fetch(f"{SITE}/robots.txt").splitlines())
    except HTTPError as error:
        if error.code != 404:
            raise
        rules.parse([])
    return rules


def save(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temporary = Path(temp.name)
    try:
        temporary.write_text(json.dumps(rows, indent=2, allow_nan=False) + "\n", encoding="utf-8")
        load_observations(temporary)
        os.link(temporary, path)
    finally:
        temporary.unlink()


def main():
    parser = argparse.ArgumentParser(description="Download historical BirdCast intervals as producer-ready JSON.")
    parser.add_argument("--region", default="US-MO-510")
    parser.add_argument("--start", type=date.fromisoformat, default=date(2026, 11, 5))
    parser.add_argument("--end", type=date.fromisoformat, default=date(2026, 11, 15))
    existing_data = any(DATA.glob("st-louis-city-*.json")) or any(DATA.glob("US-*_*.json"))
    parser.add_argument("--output-dir", type=Path, default=DATA if existing_data else DATA / "real")
    args = parser.parse_args()
    if args.end < args.start or not re.fullmatch(r"US-[A-Z]{2}(?:-\d{3})?", args.region):
        parser.error("Use a US region code and an end date on or after the start date")

    saved = count = skipped = unavailable = errors = 0
    rules = None
    for offset in range((args.end - args.start).days + 1):
        night = args.start + timedelta(days=offset)
        url = f"{SITE}/region/{args.region}?night={night}"
        path = args.output_dir / f"{args.region}_{night}.json"
        legacy = args.output_dir / f"st-louis-city-{night}.json"
        if args.region == "US-MO-510" and not path.exists() and legacy.is_file():
            path = legacy
        try:
            if path.exists():
                cached = load_observations(path)
                if any(row.get("night") != str(night) or row["region"] != args.region
                       or row.get("source") != "BirdCast Migration Dashboard" for row in cached):
                    raise ValueError(f"Existing file has unexpected source, region or night: {path}")
                skipped += 1
                print(f"{night}: skipped {path.name} ({len(cached)} observations)", flush=True)
                continue
            if rules is None:
                rules = crawler_rules()
            if not rules.can_fetch(AGENT, url):
                raise PermissionError("BirdCast robots.txt disallows this page")
            delay = max(2, rules.crawl_delay(AGENT) or 0)
            rate = rules.request_rate(AGENT)
            if rate and rate.requests:
                delay = max(delay, rate.seconds / rate.requests)
            time.sleep(delay)
            rows = observations(fetch(url, delay), args.region, night, url)
            if not rows:
                unavailable += 1
                print(f"{night}: no completed interval series", flush=True)
                continue
            save(path, rows)
            saved += 1
            count += len(rows)
            print(f"{night}: saved {len(rows)} observations to {path}", flush=True)
        except HTTPError as error:
            if rules is not None and error.code in (404, 410):
                unavailable += 1
                print(f"{night}: unavailable (HTTP {error.code})", flush=True)
                continue
            errors += 1
            print(f"{night}: stopped on HTTP {error.code} from {error.url}", file=sys.stderr)
            break
        except (PermissionError, URLError, TimeoutError, IncompleteRead) as error:
            errors += 1
            print(f"{night}: stopped: {error}", file=sys.stderr)
            break
        except (OSError, ValueError, TypeError, KeyError, RecursionError, AttributeError) as error:
            errors += 1
            print(f"{night}: {error}", file=sys.stderr)
    print(f"Saved {saved} nights ({count} observations); skipped {skipped}; unavailable {unavailable}; errors {errors}.")
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())
