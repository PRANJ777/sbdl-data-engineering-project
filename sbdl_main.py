import sys
import os

from pyspark.sql.functions import (
    struct,
    collect_list,
    when,
    array,
    col,
    to_json
)

from lib.Utils import get_spark_session
spark = get_spark_session()
from lib.ConfigLoader import get_config
from lib.DataLoader import read_accounts, read_parties, read_address
from lib.Transformations import get_contract, get_party, get_address
from lib.loggers import get_logger


def main():

    # -----------------------------------
    # Argument Validation
    # -----------------------------------
    if len(sys.argv) != 3:
        print("Usage: python sbdl_main.py <ENV> <LOAD_DATE>")
        sys.exit(1)

    environment = sys.argv[1]
    load_date = sys.argv[2]

    base_path = os.path.join("tests", "data")

    # -----------------------------------
    # Create Spark Session
    # -----------------------------------
    spark = get_spark_session(environment)
    logger = get_logger("SBDL_MAIN")

    logger.info(f"Spark started in {environment} mode")
    logger.info(f"Processing load date: {load_date}")

    # -----------------------------------
    # Load Config
    # -----------------------------------
    config = get_config(environment)

    kafka_topic = config["kafka.topic"]
    bootstrap_servers = config["kafka.bootstrap.servers"]

    logger.info(f"Kafka Topic: {kafka_topic}")
    logger.info(f"Kafka Bootstrap Servers: {bootstrap_servers}")

    try:

        # -----------------------------------
        # Read Accounts
        # -----------------------------------
        accounts_df = read_accounts(spark, environment, base_path)
        logger.info(f"Accounts Count: {accounts_df.count()}")

        # -----------------------------------
        # Transform Accounts
        # -----------------------------------
        contract_df = get_contract(accounts_df)

        # -----------------------------------
        # Read Parties
        # -----------------------------------
        parties_df = read_parties(spark, environment, base_path)
        logger.info(f"Parties Count: {parties_df.count()}")

        party_transformed_df = get_party(parties_df)

        # -----------------------------------
        # Read Address
        # -----------------------------------
        address_df = read_address(spark, environment, base_path)
        logger.info(f"Address Count: {address_df.count()}")

        address_transformed_df = get_address(address_df)

        # -----------------------------------
        # Join Party + Address
        # -----------------------------------
        party_address_joined_df = party_transformed_df.join(
            address_transformed_df,
            on="party_id",
            how="left"
        )

        # -----------------------------------
        # Create partyAddress struct
        # -----------------------------------
        party_with_address_df = party_address_joined_df.withColumn(
            "partyAddress",
            struct(
                "addressLine1",
                "addressLine2",
                "city",
                "state",
                "country"
            )
        )

        # -----------------------------------
        # Create Full Party Struct
        # -----------------------------------
        full_party_df = party_with_address_df.withColumn(
            "party",
            struct(
                "partyIdentifier",
                "partyRelationshipType",
                "partyRelationStartDateTime",
                "partyAddress"
            )
        )

        # -----------------------------------
        # Group Party by Account
        # -----------------------------------
        grouped_party_df = full_party_df.groupBy("account_id") \
            .agg(collect_list("party").alias("party"))

        # -----------------------------------
        # Join with Contract
        # -----------------------------------
        final_df = contract_df.join(
            grouped_party_df,
            contract_df.contractIdentifier.newValue == grouped_party_df.account_id,
            "left"
        )

        final_df = final_df.withColumn(
            "party",
            when(col("party").isNull(), array()).otherwise(col("party"))
        ).drop(grouped_party_df.account_id)

        # -----------------------------------
        # Create Kafka Key + Value
        # -----------------------------------
        df_kafka = final_df.select(
            col("contractIdentifier.newValue").alias("key"),
            to_json(
                struct(
                    col("contractIdentifier"),
                    col("contractStartDateTime"),
                    col("contractTitle"),
                    col("party")
                )
            ).alias("value")
        )

        logger.info("Writing data to Kafka...")

        df_kafka.selectExpr(
            "CAST(key AS STRING)",
            "CAST(value AS STRING)"
        ).write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", bootstrap_servers) \
            .option("topic", kafka_topic) \
            .save()

        logger.info("Successfully written to Kafka")

    except Exception as e:
        logger.error("Failed while processing pipeline", exc_info=True)
        raise e

    finally:
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()