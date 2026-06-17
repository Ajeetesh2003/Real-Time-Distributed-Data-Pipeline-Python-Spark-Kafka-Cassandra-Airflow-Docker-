import logging
from datetime import datetime
import time

# from cassandra.auth import PlainTextAuthProvider
# from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType

# def create_keyspace(session):
#     session.execute("""
#         CREATE KEYSPACE IF NOT EXISTS spark_streams
#         WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}            
#     """)

#     print("Keyspace created successfully.")

# def create_table(session):
#     session.execute("""
#         CREATE TABLE IF NOT EXISTS spark_streams.created_users(
#             id UUID PRIMARY KEY,
#             first_name TEXT,
#             last_name TEXT,
#             gender TEXT,
#             address TEXT,
#             postal_code TEXT,
#             email TEXT,
#             username TEXT,
#             dob TEXT,
#             registered_date TEXT,
#             phone TEXT,
#             picture TEXT
#         )         
#     """)

#     print("Table created successfully.")

# def insert_data(session, **kwargs):
#     print("inserting data ...")

#     user_id = kwargs.get('id')
#     first_name = kwargs.get('first_name')
#     last_name = kwargs.get('last_name')
#     gender = kwargs.get('gender')
#     address = kwargs.get('address')
#     postal_code = kwargs.get('postal_code')
#     email = kwargs.get('email')
#     username = kwargs.get('username')
#     dob = kwargs.get('dob')
#     registered_date = kwargs.get('registered_date')
#     phone = kwargs.get('phone')
#     picture = kwargs.get('picture')

#     try:
#         session.execute("""
#             INSERT INTO spark_streams.created_users (id, first_name, last_name, gender, address, 
#                         postal_code, email, username, dob, registered_date, phone, picture)
#                         VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
#         """, (user_id, first_name, last_name, gender, address,
#               postal_code, email, username, dob, registered_date, phone, picture))
#         logging.info(f"Data inserted successfully for user: {first_name} {last_name}")

#     except Exception as e:
#         logging.error(f"Could not insert data due to - {str(e)}")

def create_spark_connection():
    s_conn = None

    try:
        s_conn = SparkSession.builder \
            .appName("SparkDataStreaming") \
            .config('spark.cassandra.connection.host', 'cassandra') \
            .getOrCreate()
        
        s_conn.sparkContext.setLogLevel("ERROR")
        logging.info("Spark connection created successfully.")
    except Exception as e:
        logging.error(f"Error creating Spark connection: {str(e)}")

    return s_conn

def connect_to_kafka(spark_conn):
    spark_df = None

    try:
        spark_df = spark_conn.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "broker:29092") \
            .option("subscribe", "users_created") \
            .option("startingOffsets", "earliest") \
            .load()
        logging.info("Kafka dataframe created successfully")
    except Exception as e:
        logging.warning(f"Error creating Kafka dataframe: {str(e)}")

    return spark_df

# def create_cassandra_connection():
#     try:
#         # connecting to cassandra cluster
#         cluster = Cluster(['localhost'])
#         cas_session = cluster.connect()

#         return cas_session
#     except Exception as e:
#         logging.error(f"Error creating Cassandra connection: {str(e)}")
#         return None
    
def create_selection_dataframe_from_kafka(spark_df):
    schema = StructType([
        StructField("id", StringType(), False),
        StructField("first_name", StringType(), False),
        StructField("last_name", StringType(), False),
        StructField("gender", StringType(), False),
        StructField("address", StringType(), False),
        StructField("postal_code", StringType(), False),
        StructField("email", StringType(), False),
        StructField("username", StringType(), False),
        StructField("dob", StringType(), False),
        StructField("registered_date", StringType(), False),
        StructField("phone", StringType(), False),
        StructField("picture", StringType(), False)
    ])

    sel = spark_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")).select("data.*") \
        
    # print(sel)

    return sel

if __name__ == "__main__":
    # create spark connection
    spark_conn = create_spark_connection()

    if spark_conn is not None:
        # connect to kafka with spark connection
        spark_df = connect_to_kafka(spark_conn)
        selection_df = create_selection_dataframe_from_kafka(spark_df)
        # session = create_cassandra_connection()

        logging.info("Starting streaming to Cassandra...")

        # if session is not None:
        #     create_keyspace(session)
        #     create_table(session)
            # insert_data(session)

        streaming_query = (selection_df.writeStream.format("org.apache.spark.sql.cassandra") 
                            .option('checkpointLocation', './tmp/checkpoint')
                            .option('keyspace', 'spark_streams')
                            .option('table', 'created_users')
                            .start()
                            )

        # --- NEW: The Idle Timeout Monitor ---
        idle_seconds = 0
        check_interval = 2  # Wake up and check every 2 seconds
        has_processed_data = False

        logging.info("Monitoring stream for inactivity...")

        # Current micro-batch (for streaming remove this and add awaitTermination() at the end)
        while streaming_query.isActive:
            progress = streaming_query.lastProgress
            
            # lastProgress is None until the very first batch finishes.
            # We only start counting idle time AFTER the connection is fully established.
            if progress is not None:
                if progress.get('numInputRows', 0) > 0:
                    has_processed_data = True
                    idle_seconds = 0
                elif has_processed_data:
                    idle_seconds += check_interval
                # else:
                #     idle_seconds = 0  # Reset the clock if data is flowing
            
            # If we hit 15 seconds of pure silence, kill the stream
            if idle_seconds >= 15:
                logging.info("Zero records received for 15 seconds. Shutting down Spark job gracefully...")
                streaming_query.stop()
                break
                
            time.sleep(check_interval)

            # streaming implementation
            # streaming_query.awaitTermination()