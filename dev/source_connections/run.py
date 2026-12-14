"""List manual data sources or run connection checks."""

import argparse
import json
import os
import re
import sys
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

from source_catalog import SOURCE_ALIASES, SOURCES

DIRECT_CHECK_COMMANDS = ("local-postgres", "delta-sharing")
PUBLIC_SOURCES = tuple(name for name, source in SOURCES.items() if source.public)
SMOKE_GROUPS = {
    "api": tuple(name for name in PUBLIC_SOURCES if name != "delta-sharing"),
    "public": PUBLIC_SOURCES,
    "all": (*PUBLIC_SOURCES, "local-postgres"),
}
EXIT_CODES = {"PASS": 0, "PARTIAL": 2, "BLOCKED": 3}


def error_summary(error, secrets=()):
    # Keep network diagnostics while redacting credentials and URL query strings.
    message = " ".join(str(error).splitlines()[:2])
    message = re.sub(r"((?:https?|wss|jdbc:postgresql)://[^\s'\"]+?)\?[^\s'\"]+", r"\1?[redacted]", message)
    message = re.sub(r"(://)[^@/\s'\"]+@", r"\1[redacted]@", message)
    message = re.sub(r"(?i)bearer\s+\S+", "Bearer [redacted]", message)
    for secret in secrets:
        if secret:
            message = message.replace(secret, "[redacted]")
    return {"type": type(error).__name__, "message": message[:800]}


class Evidence:
    def __init__(self, output, source_name):
        self.output = output
        self.checks = {"connection": {"status": "NOT_TESTED"}}
        self.data = {
            "source": f"Source smoke · {source_name}",
            "scope": "connection health",
            "source_name": source_name,
            "source_metadata": asdict(SOURCES[source_name]),
            "runtime": {},
            "checks": self.checks,
        }

    def mark_connection(self, status, **detail):
        self.checks["connection"] = {"status": status, **detail}

    def write_json(self, filename, data):
        (self.output / filename).write_text(
            json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )

    def finish(self, status, error):
        self.data["status"] = status
        self.data["error"] = error
        self.write_json("report.json", self.data)
        metadata = self.data["source_metadata"]
        lines = [
            f"# {self.data['source']}", "",
            f"`{self.data['source_name']}` · {metadata['kind']}", "",
            metadata["description"],
        ]
        if metadata["website"]:
            lines.append(f"[Source website]({metadata['website']})")
        if self.data.get("target"):
            lines.extend(["", f"Target · {self.data['target']}"])
        lines.extend(["", f"Overall **{status}**", ""])
        for name, entry in self.checks.items():
            detail = {key: value for key, value in entry.items() if key != "status"}
            suffix = f" · `{json.dumps(detail, ensure_ascii=False)}`" if detail else ""
            lines.append(f"- {name.replace('_', ' ')} **{entry['status']}**{suffix}")
        if self.data["runtime"]:
            lines.extend(["", f"Local runtime `{json.dumps(self.data['runtime'])}`"])
        if error:
            lines.extend(["", f"Error `{json.dumps(error, ensure_ascii=False)}`"])
        lines.extend(["", "Fabric execution and network access **NOT_TESTED**", ""])
        (self.output / "report.md").write_text("\n".join(lines), encoding="utf-8")


def local_postgres_spark():
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("source-connections-local-postgres")
        .config("spark.ui.enabled", "false")
        .config("spark.jars.ivySettings", str(Path(__file__).with_name("ivysettings.xml")))
        .config("spark.jars.ivy", "/tmp/spark-ivy")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.15")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def spark_versions(spark):
    return {
        "spark": spark.version,
        "scala": spark._jvm.scala.util.Properties.versionNumberString(),
        "java": spark._jvm.java.lang.System.getProperty("java.version"),
        "python": f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
    }


def run_smoke(name):
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    output = Path("/evidence") / f"{stamp}-smoke-{name}"
    output.mkdir(parents=True)
    evidence = Evidence(output, name)
    spark = None
    error = None
    try:
        from probe import probe_api, probe_delta_sharing, probe_postgres

        if name == "local-postgres":
            spark = local_postgres_spark()
            evidence.data["runtime"] = spark_versions(spark)
            health = probe_postgres(spark, evidence)
        elif name == "delta-sharing":
            health = probe_delta_sharing(evidence)
        else:
            health = probe_api(name)
        status = "PASS" if health.status == "HEALTHY" else "BLOCKED"
        detail = {key: value for key, value in asdict(health).items() if value is not None}
        detail["health_status"] = detail.pop("status")
        evidence.mark_connection(status, **detail)
    except Exception as exc:
        error = error_summary(exc, (os.getenv("SOURCE_TEST_POSTGRES_PASSWORD"),))
        evidence.mark_connection("BLOCKED")
        evidence.write_json("error.json", error)
        status = "BLOCKED"
    finally:
        evidence.finish(status, error)
        if spark is not None:
            spark.stop()
    print(f"{name}: {status} · runs/{output.name}/report.md", flush=True)
    return EXIT_CODES[status]


def run_smoke_selection(name):
    results = [run_smoke(target) for target in SMOKE_GROUPS.get(name, (name,))]
    if len(set(results)) == 1:
        return results[0]
    return EXIT_CODES["PARTIAL"]


def print_sources(name):
    names = (name,) if name else SOURCES
    for source_name in names:
        source = SOURCES[source_name]
        print(f"{source_name} · {source.kind}")
        print(f"  {source.description}")
        if source.website:
            print(f"  Website     {source.website}")
        if source.endpoint:
            print(f"  Endpoint    {source.endpoint}")
        print()
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    source_names = (*SOURCES, *SOURCE_ALIASES)
    sources = commands.add_parser("list", help="Show source descriptions, websites and endpoints")
    sources.add_argument("source", nargs="?", choices=source_names)
    smoke = commands.add_parser("smoke", help="Check connections for a source or group")
    smoke.add_argument(
        "source", nargs="?", default="public", choices=(*SMOKE_GROUPS, *source_names),
    )
    for name in DIRECT_CHECK_COMMANDS:
        aliases = [alias for alias, source in SOURCE_ALIASES.items() if source == name]
        commands.add_parser(name, aliases=aliases, help=f"Check the {name} connection")
    args = parser.parse_args(argv)
    if args.command == "list":
        return print_sources(SOURCE_ALIASES.get(args.source, args.source))
    if args.command == "smoke":
        return run_smoke_selection(SOURCE_ALIASES.get(args.source, args.source))
    return run_smoke(SOURCE_ALIASES.get(args.command, args.command))


if __name__ == "__main__":
    sys.exit(main())
