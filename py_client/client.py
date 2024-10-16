import os
import grpc
from proto import crypto_pb2
from proto import crypto_pb2_grpc
import time
import logging
from prometheus_client import start_http_server, Counter, Histogram
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.getLevelName(os.getenv("LOGGING_LEVEL", "INFO")),
    format="%(asctime)s - %(levelname)s - %(message)s",
)

QUOTES_RECEIVED = Counter(
    "quotes_received_total", "Total number of quotes received", ["symbol"]
)
ACKNOWLEDGMENTS_SENT = Counter(
    "acknowledgments_sent_total", "Total number of acknowledgments sent", [
        "symbol"]
)
QUOTE_PROCESSING_DURATION = Histogram(
    "quote_processing_duration_seconds",
    "Duration of quote processing in seconds",
    ["symbol"],
)

INFLUXDB_URL = os.getenv("INFLUXDB_URL")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET")

influxdb_client = InfluxDBClient(
    url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG
)
write_api = influxdb_client.write_api(write_options=SYNCHRONOUS)


def run():
    start_http_server(8000)

    counter = 0
    while True:
        try:
            logging.info("Attempting to connect to gRPC server...")
            with grpc.insecure_channel("localhost:50051") as channel:
                stub = crypto_pb2_grpc.CryptoStreamStub(channel)
                logging.info(
                    "Connected to gRPC server. Starting to stream quotes...")

                stream = stub.StreamQuotes(crypto_pb2.Empty())
                for quote in stream:
                    counter += 1
                    logging.info(f"Quote #{counter}")
                    process_quote(quote, stub, counter)

                    if counter % 100 == 0:
                        logging.info(f"Received {counter} quotes so far")
                    if counter >= 2000:
                        logging.warning(
                            f"Reached {counter} quotes. This is where the previous run stopped."
                        )
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                logging.warning("Timeout while receiving quote, retrying...")
            else:
                logging.error(f"Error while streaming quotes: {e}")
        except Exception as e:
            logging.exception(f"Unexpected error: {e}")

        logging.info("Stream closed, waiting before reconnecting...")
        time.sleep(2)


def process_quote(quote, stub, counter):
    start_time = time.time()

    QUOTES_RECEIVED.labels(symbol=quote.symbol_id).inc()

    print_quote_received(quote)

    try:
        point = (
            Point("crypto_quote")
            .tag("symbolId", quote.symbol_id)
            .field("ask_price", float(quote.ask_price))
            .field("ask_size", float(quote.ask_size))
            .field("bid_price", float(quote.bid_price))
            .field("bid_size", float(quote.bid_size))
            .time(quote.time_coinapi)
        )

        write_api.write(bucket=INFLUXDB_BUCKET, record=point)
        logging.debug(f"Quote #{counter} written to InfluxDB")
    except Exception as e:
        logging.error(f"Error writing to InfluxDB: {e}")

    try:
        stub.AcknowledgeQuote(crypto_pb2.Ack(symbol_id=quote.symbol_id))
        logging.debug(f"Acknowledged quote #{counter}")
        ACKNOWLEDGMENTS_SENT.labels(symbol=quote.symbol_id).inc()
    except grpc.RpcError as e:
        logging.error(f"Error while acknowledging quote #{counter}: {e}")

    duration = time.time() - start_time
    QUOTE_PROCESSING_DURATION.labels(symbol=quote.symbol_id).observe(duration)


def print_quote_received(quote):
    logging.info(f"Received Quote: {quote}")


if __name__ == "__main__":
    run()

