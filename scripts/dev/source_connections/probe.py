"""Connection probes for the sources in the catalog."""

import os
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen

from enterprise_fabric_framework.producer.readers import (
    CitiBikeApiReader,
    CoinbaseWebSocketReader,
    DeltaSharingReader,
    GitHubIssuesApiReader,
    HttpApiReader,
    JdbcReader,
    OpenSkyApiReader,
    UsgsApiReader,
    WikimediaSseReader,
)

from source_catalog import SOURCES

POSTGRES_PASSWORD = "source_test_local_only"
PUBLIC_API_READERS = {
    "citi-bike": CitiBikeApiReader,
    "coinbase": CoinbaseWebSocketReader,
    "github-issues": GitHubIssuesApiReader,
    "opensky": OpenSkyApiReader,
    "usgs": UsgsApiReader,
    "wikimedia": WikimediaSseReader,
}


def probe_postgres(spark, evidence):
    url = os.getenv("SOURCE_TEST_POSTGRES_JDBC_URL")
    if url:
        evidence.data["target"] = "configured PostgreSQL"
        username = os.getenv("SOURCE_TEST_POSTGRES_USER")
        password = os.getenv("SOURCE_TEST_POSTGRES_PASSWORD")
        if not url.startswith("jdbc:postgresql://") or not username or not password:
            raise ValueError("A custom PostgreSQL target requires its JDBC URL, user and password")
    else:
        evidence.data["target"] = "Compose PostgreSQL"
        url = SOURCES["local-postgres"].endpoint
        username = "source_test"
        password = POSTGRES_PASSWORD
    return JdbcReader(
        spark, url=url, username=username, password=password,
        options={"driver": "org.postgresql.Driver", "connectTimeout": "5", "socketTimeout": "10"},
    ).health()


def probe_delta_sharing(evidence):
    profile_path = os.getenv("SOURCE_TEST_DELTA_PROFILE")
    if profile_path:
        evidence.data["target"] = "configured Delta Sharing"
        return DeltaSharingReader(None, profile_path=profile_path).health()

    evidence.data["target"] = "public Delta Sharing"
    with TemporaryDirectory() as folder:
        profile = Path(folder, "public.share")
        with urlopen(SOURCES["delta-sharing"].profile_url, timeout=10) as response:
            profile.write_bytes(response.read(65536))
        return DeltaSharingReader(None, profile_path=str(profile)).health()


def probe_api(name):
    if name != "api-url":
        return PUBLIC_API_READERS[name]().health()

    url = os.getenv("SOURCE_TEST_API_URL")
    if not url:
        raise ValueError("Set SOURCE_TEST_API_URL to the health endpoint reachable from the runner")
    return HttpApiReader(url).health()
