"""Show changes from the local PostgreSQL fixture in Spark."""

from argparse import ArgumentParser

from pyspark.sql import SparkSession, functions as F

from enterprise_fabric_framework.producer.readers import PostgresCdcReader


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--after-lsn")
    parser.add_argument("--until-lsn")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("local-postgres-cdc").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        reader = PostgresCdcReader(
            spark,
            url="jdbc:postgresql://postgres-cdc:5432/source_fixture",
            username="source_test",
            password="source_test_local_only",
            slot_name="customer_cdc",
        )
        until_lsn = args.until_lsn or reader.current_lsn()
        print(f"Reading public.customer through {until_lsn}", flush=True)
        changes = reader.read(
            "CDC", table_name="public.customer", after_lsn=args.after_lsn, until_lsn=until_lsn,
        ).dataframe
        latest = changes.orderBy(F.desc("commit_position"), F.desc("change_sequence")).limit(20)
        latest.orderBy("commit_position", "change_sequence").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
