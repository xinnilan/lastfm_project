import argparse
import glob
import hashlib
import json
import os
import random
import re
import sys
import time
import webbrowser
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional
from urllib.parse import urlencode

import requests


LASTFM_API_ROOT = "https://ws.audioscrobbler.com/2.0/"
LASTFM_AUTH_ROOT = "https://www.last.fm/api/auth/"
LASTFM_API_KEY_ENV = "LASTFM_API_KEY"
LASTFM_API_SECRET_ENV = "LASTFM_API_SECRET"
LASTFM_SESSION_KEY_ENV = "LASTFM_SESSION_KEY"
PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_BRONZE_ROOT = PROJECT_ROOT / "data" / "bronze"
DEFAULT_SILVER_ROOT = PROJECT_ROOT / "data" / "silver"
DEFAULT_GOLD_ROOT = PROJECT_ROOT / "data" / "gold"
TRANSIENT_LASTFM_ERROR_CODES = {8, 11, 16, 29}
RETRYABLE_HTTP_STATUS_CODES = {408, 429, 500, 502, 503, 504}


class LastFMAPIError(RuntimeError):
    """Raised when Last.fm returns an API-level error response."""

    def __init__(
        self,
        message: str,
        code: Optional[int] = None,
        payload: Optional[Mapping[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.payload = payload


@dataclass(frozen=True)
class LastFMConfig:
    api_key: str
    api_secret: Optional[str] = None
    session_key: Optional[str] = None

    @classmethod
    def from_env(cls, require_secret: bool = False) -> "LastFMConfig":
        load_dotenv()

        api_key = os.environ.get(LASTFM_API_KEY_ENV)
        api_secret = os.environ.get(LASTFM_API_SECRET_ENV)
        session_key = os.environ.get(LASTFM_SESSION_KEY_ENV)

        missing = []
        if not api_key:
            missing.append(LASTFM_API_KEY_ENV)
        if require_secret and not api_secret:
            missing.append(LASTFM_API_SECRET_ENV)

        if missing:
            raise RuntimeError(
                "Missing required environment variable(s): " + ", ".join(missing)
            )

        return cls(api_key=api_key or "", api_secret=api_secret, session_key=session_key)


@dataclass(frozen=True)
class BronzeExtractionResult:
    output_root: Path
    extraction_date: str
    run_id: str
    files_written: List[Path]


@dataclass(frozen=True)
class SilverBuildResult:
    output_root: Path
    files_written: List[Path]


@dataclass(frozen=True)
class GoldBuildResult:
    output_root: Path
    files_written: List[Path]

# wraps all HTTP calls to Last.fm API with retries and error handling
class LastFMClient:
    def __init__(
        self,
        config: LastFMConfig,
        timeout_seconds: int = 20,
        max_retries: int = 3,
        backoff_seconds: float = 1.0,
    ) -> None:
        self.config = config
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.session = requests.Session()

    def get( # builds request parameters, sends the request, parses JSON, checks Last.fm API errors, and retries temporary failures.
        self,
        method: str,
        extra_params: Optional[Mapping[str, Any]] = None,
        signed: bool = False,
    ) -> Dict[str, Any]:
        if signed:
            params = signed_params(self.config, method, extra_params)
        else:
            params = public_params(self.config, method, extra_params)

        for attempt in range(1, self.max_retries + 1):
            try:
                response = self.session.get(
                    LASTFM_API_ROOT, params=params, timeout=self.timeout_seconds
                )

                if response.status_code in RETRYABLE_HTTP_STATUS_CODES:
                    if attempt == self.max_retries:
                        raise RuntimeError(
                            f"Request for {method} failed with HTTP "
                            f"{response.status_code} after {self.max_retries} attempts"
                        )
                    self._sleep_before_retry(attempt, response)
                    continue

                if not response.ok:
                    raise RuntimeError(
                        f"Request for {method} failed with HTTP {response.status_code}"
                    )

                payload = response.json()
                self._raise_for_lastfm_error(payload)
                return payload

            except LastFMAPIError as exc:
                if exc.code not in TRANSIENT_LASTFM_ERROR_CODES:
                    raise
                if attempt == self.max_retries:
                    raise
                self._sleep_before_retry(attempt)

            except (requests.ConnectionError, requests.Timeout) as exc:
                if attempt == self.max_retries:
                    raise RuntimeError(
                        f"Request for {method} failed after {self.max_retries} "
                        "attempts"
                    ) from exc
                print(
                    f"Retrying {method} after a network error",
                    file=sys.stderr,
                )
                self._sleep_before_retry(attempt)

        raise RuntimeError(f"Failed to fetch {method} after retries")

    def _raise_for_lastfm_error(self, payload: Mapping[str, Any]) -> None:
        if "error" not in payload:
            return

        raw_code = payload.get("error")
        try:
            code = int(raw_code)
        except (TypeError, ValueError):
            code = None

        message = payload.get("message", "Unknown Last.fm API error")
        raise LastFMAPIError(f"Last.fm error {raw_code}: {message}", code, payload)

    def _sleep_before_retry(
        self, attempt: int, response: Optional[requests.Response] = None
    ) -> None:
        retry_after = response.headers.get("Retry-After") if response else None
        if retry_after and retry_after.isdigit():
            delay = float(retry_after)
        else:
            delay = self.backoff_seconds * (2 ** (attempt - 1))
            delay += random.uniform(0, 0.25)

        time.sleep(delay)


# reads in local .env file and places values into os.environ 
def load_dotenv(dotenv_path: Path = PROJECT_ROOT / ".env") -> None:
    if not dotenv_path.exists():
        return

    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("'\"")

        if key.startswith("export "):
            key = key.removeprefix("export ").strip()

        os.environ.setdefault(key, value)


def build_api_signature(params: Mapping[str, Any], api_secret: str) -> str:
    """
    Build a Last.fm API signature.

    Last.fm requires parameters sorted alphabetically as <name><value>, with
    format/callback excluded, then the API secret appended before MD5 hashing.
    """
    signature_payload = "".join(
        f"{key}{params[key]}"
        for key in sorted(params)
        if key not in {"format", "callback"} and params[key] is not None
    )
    signature_payload += api_secret
    return hashlib.md5(signature_payload.encode("utf-8")).hexdigest()


def public_params(
    config: LastFMConfig,
    method: str,
    extra_params: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    params: Dict[str, Any] = {
        "api_key": config.api_key,
        "method": method,
        "format": "json",
    }
    if extra_params:
        params.update(extra_params)
    return params


def signed_params(
    config: LastFMConfig,
    method: str,
    extra_params: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    if not config.api_secret:
        raise RuntimeError(f"{LASTFM_API_SECRET_ENV} is required for signed requests")

    params: Dict[str, Any] = {"api_key": config.api_key, "method": method}
    if extra_params:
        params.update(extra_params)

    params["api_sig"] = build_api_signature(params, config.api_secret)
    params["format"] = "json"
    return params


def get_request_token(config: LastFMConfig) -> str:
    payload = LastFMClient(config).get("auth.getToken", signed=True)
    try:
        return payload["token"]
    except KeyError as exc:
        raise LastFMAPIError(f"Unexpected auth.getToken response: {payload}") from exc


def build_authorization_url(api_key: str, token: str) -> str:
    return f"{LASTFM_AUTH_ROOT}?{urlencode({'api_key': api_key, 'token': token})}"


def get_session(config: LastFMConfig, token: str) -> Dict[str, Any]:
    payload = LastFMClient(config).get(
        "auth.getSession", {"token": token}, signed=True
    )
    try:
        return payload["session"]
    except KeyError as exc:
        raise LastFMAPIError(f"Unexpected auth.getSession response: {payload}") from exc


def authenticate_desktop(config: LastFMConfig) -> Dict[str, Any]:
    token = get_request_token(config)
    auth_url = build_authorization_url(config.api_key, token)

    print("Authorize this app in Last.fm:")
    print(auth_url)

    opened_browser = webbrowser.open(auth_url)
    if opened_browser:
        print("Opened the authorization URL in your browser.")

    input("After approving access in Last.fm, press Enter here to continue...")
    return get_session(config, token)


def run_auth() -> int:
    config = LastFMConfig.from_env(require_secret=True)

    existing_session_key = os.environ.get(LASTFM_SESSION_KEY_ENV)
    if existing_session_key:
        print(f"{LASTFM_SESSION_KEY_ENV} is already set.")
        return 0

    session = authenticate_desktop(config)
    username = session.get("name", "unknown-user")
    session_key = session["key"]

    print(f"Authenticated Last.fm user: {username}")
    print("Store this session key securely, for example:")
    print(f"export {LASTFM_SESSION_KEY_ENV}={session_key}")
    return 0


# main bronze extractor, calls Last.fm API endpoints 
def extract_bronze(
    config: LastFMConfig,
    output_root: Path = DEFAULT_BRONZE_ROOT,
    top_artists_pages: int = 1,
    top_artists_limit: int = 50,
    artist_limit: int = 25,
    top_tracks_limit: int = 20,
    max_retries: int = 3,
    timeout_seconds: int = 20,
    request_pause_seconds: float = 0.25,
) -> BronzeExtractionResult:
    client = LastFMClient(
        config=config,
        timeout_seconds=timeout_seconds,
        max_retries=max_retries,
    )
    extraction_ts = datetime.now(timezone.utc)
    extraction_date = extraction_ts.date().isoformat()
    run_id = extraction_ts.strftime("%Y%m%dT%H%M%SZ")
    files_written: List[Path] = []
    artist_names: List[str] = []
    seen_artist_names = set()
    sequence = 1

    for page in range(1, top_artists_pages + 1):
        payload = client.get(
            "chart.getTopArtists",
            {"page": page, "limit": top_artists_limit},
        )
        files_written.append(
            write_bronze_json(
                output_root=output_root,
                dataset="chart_top_artists",
                extraction_date=extraction_date,
                run_id=run_id,
                sequence=sequence,
                method="chart.getTopArtists",
                suffix=f"page_{page:04d}",
                payload=payload,
            )
        )
        sequence += 1

        artists = payload.get("artists", {}).get("artist", [])
        for artist in artists:
            name = artist.get("name")
            if name and name not in seen_artist_names:
                artist_names.append(name)
                seen_artist_names.add(name)

        pause_between_requests(request_pause_seconds)

    for artist_name in artist_names[:artist_limit]:
        artist_slug = safe_filename_part(artist_name)

        top_tracks_payload = client.get(
            "artist.getTopTracks",
            {
                "artist": artist_name,
                "autocorrect": 1,
                "page": 1,
                "limit": top_tracks_limit,
            },
        )
        files_written.append(
            write_bronze_json(
                output_root=output_root,
                dataset="artist_top_tracks",
                extraction_date=extraction_date,
                run_id=run_id,
                sequence=sequence,
                method="artist.getTopTracks",
                suffix=f"{artist_slug}__page_0001",
                payload=top_tracks_payload,
            )
        )
        sequence += 1
        pause_between_requests(request_pause_seconds)

        artist_info_payload = client.get(
            "artist.getInfo",
            {"artist": artist_name, "autocorrect": 1},
        )
        files_written.append(
            write_bronze_json(
                output_root=output_root,
                dataset="artist_info",
                extraction_date=extraction_date,
                run_id=run_id,
                sequence=sequence,
                method="artist.getInfo",
                suffix=artist_slug,
                payload=artist_info_payload,
            )
        )
        sequence += 1
        pause_between_requests(request_pause_seconds)

    return BronzeExtractionResult(
        output_root=output_root,
        extraction_date=extraction_date,
        run_id=run_id,
        files_written=files_written,
    )

# main silver orchestrator: reads bronze JSON files with DuckDB, flattens and types the data, and writes out silver Parquet files
def build_silver(
    bronze_root: Path = DEFAULT_BRONZE_ROOT,
    silver_root: Path = DEFAULT_SILVER_ROOT,
    extraction_date: Optional[str] = None,
) -> SilverBuildResult:
    duckdb = import_duckdb()
    silver_root.mkdir(parents=True, exist_ok=True)

    connection = duckdb.connect(database=":memory:")
    files_written: List[Path] = []
    query_specs = [
        (
            "chart_top_artists",
            build_chart_top_artists_sql,
            silver_root / "chart_top_artists.parquet",
        ),
        (
            "artist_top_tracks",
            build_artist_top_tracks_sql,
            silver_root / "artist_top_tracks.parquet",
        ),
        (
            "artist_info",
            build_artists_sql,
            silver_root / "artists.parquet",
        ),
        (
            "artist_info",
            build_artist_tags_sql,
            silver_root / "artist_tags.parquet",
        ),
    ]

    for dataset, query_builder, output_path in query_specs:
        input_glob = bronze_json_glob(bronze_root, dataset, extraction_date)
        if not glob.glob(input_glob):
            print(f"Skipping {output_path.name}: no bronze files found for {dataset}.")
            continue

        temp_path = output_path.with_suffix(".parquet.tmp")
        sql = copy_query_to_parquet_sql(query_builder(input_glob), temp_path)
        connection.execute(sql)
        temp_path.replace(output_path)
        files_written.append(output_path)

    if not files_written:
        raise RuntimeError(
            f"No silver files were written. Check that bronze JSON exists under {bronze_root}."
        )

    return SilverBuildResult(output_root=silver_root, files_written=files_written)


def import_duckdb() -> Any:
    try:
        import duckdb
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "DuckDB is required for silver builds. Install it with: "
            "data_project_venv/bin/python -m pip install duckdb"
        ) from exc

    return duckdb


def bronze_json_glob(
    bronze_root: Path, dataset: str, extraction_date: Optional[str] = None
) -> str:
    if extraction_date:
        path = bronze_root / dataset / f"extracted_date={extraction_date}" / "*.json"
    else:
        path = bronze_root / dataset / "extracted_date=*" / "*.json"
    return str(path)


def copy_query_to_parquet_sql(query: str, output_path: Path) -> str:
    return f"""
COPY (
{query}
) TO {sql_string(str(output_path))}
  (FORMAT parquet, COMPRESSION zstd);
"""


def read_bronze_json_sql(input_glob: str) -> str:
    return (
        "read_json_objects("
        f"{sql_string(input_glob)}, "
        "format = 'unstructured', "
        "filename = true"
        ")"
    )

# converts raw chart.getTopArtists JSON into chart_top_artists.parquet
def build_chart_top_artists_sql(input_glob: str) -> str:
    source = read_bronze_json_sql(input_glob)
    return f"""
WITH raw AS (
    SELECT json AS payload, filename AS source_file
    FROM {source}
),
artist_rows AS (
    SELECT
        raw.payload,
        raw.source_file,
        artist_item.key AS artist_index,
        artist_item.value AS artist_payload
    FROM raw,
         json_each(raw.payload, '$.artists.artist') AS artist_item
),
typed AS (
    SELECT
        CAST(regexp_extract(source_file, 'extracted_date=([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1) AS DATE) AS extracted_date,
        regexp_extract(source_file, '([0-9]{{8}}T[0-9]{{6}}Z)', 1) AS bronze_run_id,
        source_file,
        TRY_CAST(json_extract_string(payload, '/artists/@attr/page') AS INTEGER) AS chart_page,
        TRY_CAST(json_extract_string(payload, '/artists/@attr/perPage') AS INTEGER) AS chart_per_page,
        TRY_CAST(json_extract_string(payload, '/artists/@attr/totalPages') AS INTEGER) AS chart_total_pages,
        TRY_CAST(json_extract_string(payload, '/artists/@attr/total') AS BIGINT) AS chart_total,
        TRY_CAST(COALESCE(
            json_extract_string(artist_payload, '/@attr/rank'),
            CAST(TRY_CAST(artist_index AS INTEGER) + 1 AS VARCHAR)
        ) AS INTEGER) AS chart_rank,
        NULLIF(json_extract_string(artist_payload, '/name'), '') AS artist_name,
        NULLIF(json_extract_string(artist_payload, '/mbid'), '') AS artist_mbid,
        NULLIF(json_extract_string(artist_payload, '/url'), '') AS artist_url,
        TRY_CAST(json_extract_string(artist_payload, '/playcount') AS BIGINT) AS playcount,
        TRY_CAST(json_extract_string(artist_payload, '/listeners') AS BIGINT) AS listeners,
        TRY_CAST(json_extract_string(artist_payload, '/streamable') AS INTEGER) = 1 AS is_streamable
    FROM artist_rows
)
SELECT *
FROM typed
WHERE artist_name IS NOT NULL
QUALIFY row_number() OVER (
    PARTITION BY extracted_date, artist_name
    ORDER BY bronze_run_id DESC, chart_page ASC, chart_rank ASC, source_file DESC
) = 1
ORDER BY extracted_date, chart_rank, artist_name
"""

# converts raw artist.getTopTracks JSON into artist_top_tracks.parquet 
def build_artist_top_tracks_sql(input_glob: str) -> str:
    source = read_bronze_json_sql(input_glob)
    return f"""
WITH raw AS (
    SELECT json AS payload, filename AS source_file
    FROM {source}
),
track_rows AS (
    SELECT
        raw.payload,
        raw.source_file,
        track_item.key AS track_index,
        track_item.value AS track_payload
    FROM raw,
         json_each(raw.payload, '$.toptracks.track') AS track_item
),
typed AS (
    SELECT
        CAST(regexp_extract(source_file, 'extracted_date=([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1) AS DATE) AS extracted_date,
        regexp_extract(source_file, '([0-9]{{8}}T[0-9]{{6}}Z)', 1) AS bronze_run_id,
        source_file,
        NULLIF(json_extract_string(payload, '/toptracks/@attr/artist'), '') AS artist_name,
        TRY_CAST(json_extract_string(payload, '/toptracks/@attr/page') AS INTEGER) AS tracks_page,
        TRY_CAST(json_extract_string(payload, '/toptracks/@attr/perPage') AS INTEGER) AS tracks_per_page,
        TRY_CAST(json_extract_string(payload, '/toptracks/@attr/totalPages') AS INTEGER) AS tracks_total_pages,
        TRY_CAST(json_extract_string(payload, '/toptracks/@attr/total') AS BIGINT) AS tracks_total,
        TRY_CAST(COALESCE(
            json_extract_string(track_payload, '/@attr/rank'),
            CAST(TRY_CAST(track_index AS INTEGER) + 1 AS VARCHAR)
        ) AS INTEGER) AS track_rank,
        NULLIF(json_extract_string(track_payload, '/name'), '') AS track_name,
        NULLIF(json_extract_string(track_payload, '/mbid'), '') AS track_mbid,
        NULLIF(json_extract_string(track_payload, '/url'), '') AS track_url,
        TRY_CAST(json_extract_string(track_payload, '/playcount') AS BIGINT) AS playcount,
        TRY_CAST(json_extract_string(track_payload, '/listeners') AS BIGINT) AS listeners,
        TRY_CAST(json_extract_string(track_payload, '/streamable') AS INTEGER) = 1 AS is_streamable
    FROM track_rows
)
SELECT *
FROM typed
WHERE artist_name IS NOT NULL
  AND track_name IS NOT NULL
QUALIFY row_number() OVER (
    PARTITION BY extracted_date, artist_name, track_name
    ORDER BY bronze_run_id DESC, tracks_page ASC, track_rank ASC, source_file DESC
) = 1
ORDER BY extracted_date, artist_name, track_rank, track_name
"""


def build_artists_sql(input_glob: str) -> str:
    source = read_bronze_json_sql(input_glob)
    return f"""
WITH raw AS (
    SELECT json AS payload, filename AS source_file
    FROM {source}
),
typed AS (
    SELECT
        CAST(regexp_extract(source_file, 'extracted_date=([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1) AS DATE) AS extracted_date,
        regexp_extract(source_file, '([0-9]{{8}}T[0-9]{{6}}Z)', 1) AS bronze_run_id,
        source_file,
        NULLIF(json_extract_string(payload, '/artist/name'), '') AS artist_name,
        NULLIF(json_extract_string(payload, '/artist/mbid'), '') AS artist_mbid,
        NULLIF(json_extract_string(payload, '/artist/url'), '') AS artist_url,
        TRY_CAST(json_extract_string(payload, '/artist/streamable') AS INTEGER) = 1 AS is_streamable,
        TRY_CAST(json_extract_string(payload, '/artist/ontour') AS INTEGER) = 1 AS is_on_tour,
        TRY_CAST(json_extract_string(payload, '/artist/stats/listeners') AS BIGINT) AS listeners,
        TRY_CAST(json_extract_string(payload, '/artist/stats/playcount') AS BIGINT) AS playcount,
        NULLIF(json_extract_string(payload, '/artist/bio/published'), '') AS bio_published_at,
        NULLIF(json_extract_string(payload, '/artist/bio/summary'), '') AS bio_summary
    FROM raw
)
SELECT *
FROM typed
WHERE artist_name IS NOT NULL
QUALIFY row_number() OVER (
    PARTITION BY extracted_date, artist_name
    ORDER BY bronze_run_id DESC, source_file DESC
) = 1
ORDER BY extracted_date, artist_name
"""


def build_artist_tags_sql(input_glob: str) -> str:
    source = read_bronze_json_sql(input_glob)
    return f"""
WITH raw AS (
    SELECT json AS payload, filename AS source_file
    FROM {source}
),
tag_rows AS (
    SELECT
        raw.payload,
        raw.source_file,
        tag_item.key AS tag_index,
        tag_item.value AS tag_payload
    FROM raw,
         json_each(raw.payload, '$.artist.tags.tag') AS tag_item
),
typed AS (
    SELECT
        CAST(regexp_extract(source_file, 'extracted_date=([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1) AS DATE) AS extracted_date,
        regexp_extract(source_file, '([0-9]{{8}}T[0-9]{{6}}Z)', 1) AS bronze_run_id,
        source_file,
        NULLIF(json_extract_string(payload, '/artist/name'), '') AS artist_name,
        NULLIF(json_extract_string(payload, '/artist/mbid'), '') AS artist_mbid,
        TRY_CAST(tag_index AS INTEGER) + 1 AS tag_rank,
        NULLIF(json_extract_string(tag_payload, '/name'), '') AS tag_name,
        NULLIF(json_extract_string(tag_payload, '/url'), '') AS tag_url
    FROM tag_rows
)
SELECT *
FROM typed
WHERE artist_name IS NOT NULL
  AND tag_name IS NOT NULL
QUALIFY row_number() OVER (
    PARTITION BY extracted_date, artist_name, tag_name
    ORDER BY bronze_run_id DESC, tag_rank ASC, source_file DESC
) = 1
ORDER BY extracted_date, artist_name, tag_rank, tag_name
"""


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


# creates bronze JSON files with consistent naming and atomic writes
def write_bronze_json(
    output_root: Path,
    dataset: str,
    extraction_date: str,
    run_id: str,
    sequence: int,
    method: str,
    suffix: str,
    payload: Mapping[str, Any],
) -> Path:
    partition_dir = output_root / dataset / f"extracted_date={extraction_date}"
    partition_dir.mkdir(parents=True, exist_ok=True)

    filename = (
        f"{run_id}__{sequence:04d}__{safe_filename_part(method)}__"
        f"{safe_filename_part(suffix)}.json"
    )
    output_path = partition_dir / filename
    temp_path = output_path.with_suffix(".json.tmp")

    with temp_path.open("w", encoding="utf-8") as file:
        json.dump(payload, file, ensure_ascii=False, indent=2)
        file.write("\n")

    temp_path.replace(output_path)
    return output_path


def safe_filename_part(value: str, max_length: int = 100) -> str:
    safe_value = re.sub(r"[^A-Za-z0-9_.-]+", "_", value).strip("._")
    return (safe_value or "unknown")[:max_length]


def pause_between_requests(seconds: float) -> None:
    if seconds > 0:
        time.sleep(seconds)


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("value must be at least 1")
    return parsed


def nonnegative_float(value: str) -> float:
    parsed = float(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("value must be zero or greater")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Authenticate with Last.fm and extract raw bronze API data."
    )
    subparsers = parser.add_subparsers(dest="command")

    subparsers.add_parser("auth", help="Run the desktop Last.fm authentication flow.")

    bronze_parser = subparsers.add_parser(
        "extract-bronze",
        help="Fetch raw Last.fm JSON into date-partitioned bronze folders.",
    )
    bronze_parser.add_argument(
        "--output-root",
        type=Path,
        default=DEFAULT_BRONZE_ROOT,
        help=f"Bronze output root. Defaults to {DEFAULT_BRONZE_ROOT}.",
    )
    bronze_parser.add_argument(
        "--top-artists-pages",
        type=positive_int,
        default=1,
        help="Number of chart.getTopArtists pages to fetch.",
    )
    bronze_parser.add_argument(
        "--top-artists-limit",
        type=positive_int,
        default=50,
        help="Artists per chart.getTopArtists page.",
    )
    bronze_parser.add_argument(
        "--artist-limit",
        type=positive_int,
        default=25,
        help="Number of top artists to enrich with tracks and info.",
    )
    bronze_parser.add_argument(
        "--top-tracks-limit",
        type=positive_int,
        default=20,
        help="Tracks per artist.getTopTracks request.",
    )
    bronze_parser.add_argument(
        "--max-retries",
        type=positive_int,
        default=3,
        help="Max attempts for retryable HTTP/API failures.",
    )
    bronze_parser.add_argument(
        "--timeout-seconds",
        type=positive_int,
        default=20,
        help="HTTP request timeout in seconds.",
    )
    bronze_parser.add_argument(
        "--request-pause-seconds",
        type=nonnegative_float,
        default=0.25,
        help="Small delay between successful requests.",
    )

    silver_parser = subparsers.add_parser(
        "build-silver",
        help="Flatten bronze JSON into typed silver Parquet files with DuckDB.",
    )
    silver_parser.add_argument(
        "--bronze-root",
        type=Path,
        default=DEFAULT_BRONZE_ROOT,
        help=f"Bronze input root. Defaults to {DEFAULT_BRONZE_ROOT}.",
    )
    silver_parser.add_argument(
        "--silver-root",
        type=Path,
        default=DEFAULT_SILVER_ROOT,
        help=f"Silver output root. Defaults to {DEFAULT_SILVER_ROOT}.",
    )
    silver_parser.add_argument(
        "--extraction-date",
        help="Optional bronze partition date to process, formatted YYYY-MM-DD.",
    )

    gold_parser = subparsers.add_parser(
        "build-gold",
        help="Aggregate silver Parquet files into gold analytics tables.",
    )
    gold_parser.add_argument(
        "--silver-root",
        type=Path,
        default=DEFAULT_SILVER_ROOT,
        help=f"Silver input root. Defaults to {DEFAULT_SILVER_ROOT}.",
    )
    gold_parser.add_argument(
        "--gold-root",
        type=Path,
        default=DEFAULT_GOLD_ROOT,
        help=f"Gold output root. Defaults to {DEFAULT_GOLD_ROOT}.",
    )

    return parser


def run_extract_bronze(args: argparse.Namespace) -> int:
    config = LastFMConfig.from_env(require_secret=False)
    result = extract_bronze(
        config=config,
        output_root=args.output_root,
        top_artists_pages=args.top_artists_pages,
        top_artists_limit=args.top_artists_limit,
        artist_limit=args.artist_limit,
        top_tracks_limit=args.top_tracks_limit,
        max_retries=args.max_retries,
        timeout_seconds=args.timeout_seconds,
        request_pause_seconds=args.request_pause_seconds,
    )

    print(f"Bronze extraction complete for {result.extraction_date}.")
    print(f"Run ID: {result.run_id}")
    print(f"Wrote {len(result.files_written)} raw JSON files under {result.output_root}.")
    return 0


def run_build_silver(args: argparse.Namespace) -> int:
    result = build_silver(
        bronze_root=args.bronze_root,
        silver_root=args.silver_root,
        extraction_date=args.extraction_date,
    )

    print(f"Silver build complete. Wrote {len(result.files_written)} Parquet files:")
    for path in result.files_written:
        print(f"- {path}")
    return 0


def run_build_gold(args: argparse.Namespace) -> int:
    result = build_gold(silver_root=args.silver_root, gold_root=args.gold_root)

    print(f"Gold build complete. Wrote {len(result.files_written)} Parquet files:")
    for path in result.files_written:
        print(f"- {path}")
    return 0


def build_top_artists_by_playcount_gold_sql(silver_root: Path) -> str:
    return f"""
SELECT
    extracted_date,
    artist_name,
    chart_rank,
    playcount,
    listeners,
    playcount::DOUBLE / NULLIF(listeners, 0) AS plays_per_listener
FROM {sql_string(str(silver_root / "chart_top_artists.parquet"))}
ORDER BY playcount DESC
"""


def build_top_tags_by_artist_count_gold_sql(silver_root: Path) -> str:
    return f"""
SELECT
    tag_name,
    count(DISTINCT artist_name) AS artist_count
FROM {sql_string(str(silver_root / "artist_tags.parquet"))}
GROUP BY tag_name
ORDER BY artist_count DESC
LIMIT 20
"""


def build_top_tags_by_playcount_gold_sql(silver_root: Path) -> str:
    return f"""
SELECT
    t.tag_name,
    count(DISTINCT a.artist_name) AS artist_count,
    sum(a.playcount) AS total_playcount,
    sum(a.listeners) AS total_listeners
FROM {sql_string(str(silver_root / "artist_tags.parquet"))} t
JOIN {sql_string(str(silver_root / "artists.parquet"))} a
  ON t.extracted_date = a.extracted_date
 AND t.artist_name = a.artist_name
GROUP BY t.tag_name
ORDER BY total_playcount DESC
LIMIT 20
"""

def build_artist_track_diversity_gold_sql(silver_root: Path) -> str:
    return f"""
SELECT
    artist_name,
    count(*) AS track_count,
    sum(playcount) AS top_tracks_playcount,
    avg(playcount) AS avg_track_playcount,
    max(playcount) AS biggest_track_playcount
FROM {sql_string(str(silver_root / "artist_top_tracks.parquet"))}
GROUP BY artist_name
ORDER BY top_tracks_playcount DESC
"""

def build_most_efficient_artists_gold_sql(silver_root: Path) -> str:
    return f"""
SELECT
    artist_name,
    playcount,
    listeners,
    playcount::DOUBLE / NULLIF(listeners, 0) AS plays_per_listener
FROM {sql_string(str(silver_root / "artists.parquet"))}
ORDER BY plays_per_listener DESC
LIMIT 20
"""

    
# writer function to create gold Parquet files from silver data with DuckDB SQL queries
def write_gold_parquet(con, query: str, output_path: Path) -> None:
    temp_path = output_path.with_suffix(".parquet.tmp")
    con.execute(copy_query_to_parquet_sql(query, temp_path))
    temp_path.replace(output_path)

# orchestrator function to build gold datasets by running SQL queries on silver Parquet files and writing out new Parquet files
def build_gold(
    silver_root: Path = DEFAULT_SILVER_ROOT,
    gold_root: Path = DEFAULT_GOLD_ROOT,
) -> GoldBuildResult:
    duckdb = import_duckdb()
    gold_root.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(database=":memory:")
    files_written: List[Path] = []
    query_specs = [
        (
            build_top_artists_by_playcount_gold_sql,
            gold_root / "top_artists_by_playcount.parquet",
        ),
        (
            build_top_tags_by_artist_count_gold_sql,
            gold_root / "top_tags_by_artist_count.parquet",
        ),
        (
            build_top_tags_by_playcount_gold_sql,
            gold_root / "top_tags_by_playcount.parquet",
        ),
        (
            build_artist_track_diversity_gold_sql,
            gold_root / "artist_track_diversity.parquet",
        ),
        (
            build_most_efficient_artists_gold_sql,
            gold_root / "most_efficient_artists.parquet",
        ),
    ]

    for query_builder, output_path in query_specs:
        write_gold_parquet(con, query_builder(silver_root), output_path)
        files_written.append(output_path)

    return GoldBuildResult(output_root=gold_root, files_written=files_written)

def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "extract-bronze":
        return run_extract_bronze(args)
    if args.command == "build-silver":
        return run_build_silver(args)
    if args.command == "build-gold":
        return run_build_gold(args)

    return run_auth()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (LastFMAPIError, requests.RequestException, RuntimeError) as exc:
        print(f"Command failed: {exc}", file=sys.stderr)
        raise SystemExit(1)
