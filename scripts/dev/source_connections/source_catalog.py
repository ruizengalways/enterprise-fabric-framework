"""Sources available to the manual connection checks."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Source:
    kind: str
    description: str
    website: str | None = None
    endpoint: str | None = None
    public: bool = False
    profile_url: str | None = None


SOURCES = {
    "usgs": Source(
        kind="REST / GeoJSON",
        description="USGS Earthquake Catalog service version endpoint.",
        website="https://earthquake.usgs.gov/fdsnws/event/1/",
        endpoint="https://earthquake.usgs.gov/fdsnws/event/1/version",
        public=True,
    ),
    "github-issues": Source(
        kind="REST / JSON",
        description="Public GitHub REST API metadata endpoint.",
        website="https://docs.github.com/en/rest/meta/meta",
        endpoint="https://api.github.com/meta",
        public=True,
    ),
    "citi-bike": Source(
        kind="GBFS / JSON",
        description="Citi Bike GBFS feed discovery endpoint.",
        website="https://citibikenyc.com/system-data",
        endpoint="https://gbfs.citibikenyc.com/gbfs/gbfs.json",
        public=True,
    ),
    "opensky": Source(
        kind="REST / JSON",
        description="OpenSky aircraft state vectors in a San Francisco Bay Area bounding box.",
        website="https://openskynetwork.github.io/opensky-api/rest.html",
        endpoint="https://opensky-network.org/api/states/all?lamin=37&lamax=38&lomin=-123&lomax=-122",
        public=True,
    ),
    "wikimedia": Source(
        kind="SSE",
        description="Wikimedia recent changes SSE endpoint.",
        website="https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service",
        endpoint="https://stream.wikimedia.org/v2/stream/recentchange",
        public=True,
    ),
    "coinbase": Source(
        kind="WebSocket",
        description="Coinbase Exchange WebSocket endpoint.",
        website="https://docs.cdp.coinbase.com/exchange/websocket-feed/channels",
        endpoint="wss://ws-feed.exchange.coinbase.com",
        public=True,
    ),
    "local-postgres": Source(
        kind="PostgreSQL / Spark JDBC",
        description="The source_fixture database in this suite's Docker Compose project.",
        website="https://hub.docker.com/_/postgres",
        endpoint="jdbc:postgresql://postgres:5432/source_fixture",
    ),
    "delta-sharing": Source(
        kind="Delta Sharing / Spark",
        description="Retired public demo by default. Set SOURCE_TEST_DELTA_PROFILE for an active share.",
        website="https://github.com/delta-io/delta-sharing/commit/1630b4592ceddbaf3a412ee02b2f18c3cb641cd3",
        endpoint="https://sharing.delta.io/delta-sharing",
        public=True,
        profile_url=(
            "https://databricks-datasets-oregon.s3-us-west-2.amazonaws.com"
            "/delta-sharing/share/open-datasets.share"
        ),
    ),
    "api-url": Source(
        kind="REST / JSON",
        description="Your API health endpoint, supplied through SOURCE_TEST_API_URL.",
    ),
}

SOURCE_ALIASES = {"postgres": "local-postgres"}
