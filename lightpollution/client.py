from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

DEFAULT_BASE = "https://www.lightpollutionmap.info/api/queryraster"

API_ERROR_MARKERS = (
    "Daily quota exceeded.",
    "Invalid or missing authentication",
    "Invalid authentication.",
    "Invalid request.",
    "Error.",
    "Invalid topology.",
)


def query_raster(base_url, api_key, query_layer, query_type, query_data, timeout=30):
    if not api_key:
        raise ValueError("LIGHT_POLLUTION_API_KEY is required for live API calls")
    query_string = urlencode({
        "ql": query_layer,
        "qt": query_type,
        "qd": query_data,
        "key": api_key,
    })
    url = f"{base_url.rstrip('/')}?{query_string}"
    request = Request(url, headers={"User-Agent": "BirdMigrationUniversityProject/1.0"})
    try:
        with urlopen(request, timeout=timeout) as response:
            body = response.read().decode("utf-8").strip()
    except (HTTPError, URLError, TimeoutError, OSError) as error:
        raise RuntimeError(f"Light pollution API request failed: {error}") from error
    return parse_plaintext_response(body, query_type)


def parse_plaintext_response(body, query_type):
    if not body:
        raise ValueError("Empty response from light pollution API")
    lowered = body.lower()
    if any(marker.lower() in lowered for marker in API_ERROR_MARKERS):
        raise ValueError(body)
    if query_type == "point":
        try:
            return {"value": float(body)}
        except ValueError as error:
            raise ValueError(f"Unexpected point response: {body[:200]}") from error
    if query_type == "area":
        parts = body.split(",")
        if len(parts) != 6:
            raise ValueError(f"Expected 6 area statistics, got: {body[:200]}")
        names = ("pixel_count", "sum_value", "mean_value", "std_dev", "min_value", "max_value")
        parsed = {}
        for name, token in zip(names, parts, strict=True):
            try:
                number = float(token)
            except ValueError as error:
                raise ValueError(f"Invalid area statistic {name}: {token}") from error
            if name == "pixel_count":
                if number < 0 or number != int(number):
                    raise ValueError(f"Invalid pixel count: {token}")
                parsed[name] = int(number)
            else:
                parsed[name] = number
        return parsed
    raise ValueError(f"Unsupported query_type for parsing: {query_type}")


def point_query_data(longitude, latitude):
    if not -180 <= longitude <= 180:
        raise ValueError("longitude must be between -180 and 180")
    if not -90 <= latitude <= 90:
        raise ValueError("latitude must be between -90 and 90")
    return f"{longitude},{latitude}"


def load_locations(path):
    import json

    rows = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(rows, list) or not rows:
        raise ValueError("Expected a nonempty JSON array of locations")
    seen = set()
    for index, row in enumerate(rows, start=1):
        if not isinstance(row, dict):
            raise ValueError(f"Row {index}: expected an object")
        label = row.get("label")
        if not isinstance(label, str) or not label.strip():
            raise ValueError(f"Row {index}: label must be a nonempty string")
        for field in ("longitude", "latitude"):
            if field not in row:
                raise ValueError(f"Row {index}: missing {field}")
            value = row[field]
            if type(value) not in (int, float):
                raise ValueError(f"Row {index}: invalid {field}")
        lon, lat = row["longitude"], row["latitude"]
        point_query_data(lon, lat)
        key = (round(lon, 6), round(lat, 6))
        if key in seen:
            raise ValueError(f"Row {index}: duplicate coordinates {key}")
        seen.add(key)
    return rows