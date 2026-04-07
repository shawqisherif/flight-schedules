#! ./.venv/bin/python3.14
import json
import logging
import os
import time
from datetime import datetime, timedelta

import boto3
from elasticsearch import Elasticsearch

# getting env variables
ENDPOINT_URL = os.getenv("endpoint_url")
AWS_ACCESS_KEY_ID = os.getenv("aws_access_key_id")
AWS_SECRET_ACCESS_KEY = os.getenv("aws_secret_access_key")
REGION_NAME = os.getenv("aws_region")
SQS_URL = os.getenv("sqs_url")
ES_USERNAME = os.getenv("es_user")
ES_PASS = os.getenv("es_pass")
ES_ENDPOINT = os.getenv("es_endpoint")

# configur connection to localstack sqs.
sqs = boto3.client(
    "sqs",
    endpoint_url=ENDPOINT_URL,
    region_name=REGION_NAME,
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    filename="flight_schedule.log",
)
logger = logging.getLogger("FlightSchedule")


# configure connection to elasticsearch db
es = Elasticsearch(
    ES_ENDPOINT_URL, basic_auth=(ES_USERNAME, ES_PASS), verify_certs=False
)


def process_message(body):
    """
    this function is to receive message from the queue , transform the content to output format,
    and try loading it to elasticsearch db if it failed to load it to elasticsearch db it writes it locally in a file ( considered as data DLQ )
    method only deals with data in two formats , data came in an unexpected format, it would fail and write the data to DLQ.txt
    """
    logger.info(f"Processing data...")
    # message data
    msg_id = body["id"]
    msg_mail = body["mail"]
    msg_name = body["name"] + " " + body["surname"]
    # 1st scinario which has been most of the data, that data have a location parent key with the data
    if "locations" in body:
        # getting the data from fist element of the list and the last, converting time from Unix Timestamp to targeted format
        departure = body["locations"][0]["location"]
        start_date = datetime.fromtimestamp(body["locations"][0]["timestamp"])
        destination = body["locations"][-1]["location"]
        end_date = datetime.fromtimestamp(body["locations"][-1]["timestamp"])
    elif "route" in body:
        # getting the data from first and last element of the list to target format, converting time from string to timestamp
        departure = body["route"][0]["from"]
        start_date = datetime.strptime(
            body["route"][0]["started_at"], "%d/%m/%Y %H:%M:%S"
        )
        destination = body["route"][-1]["to"]
        end_date = datetime.strptime(
            body["route"][-1]["started_at"], "%d/%m/%Y %H:%M:%S"
        ) + timedelta(hours=body["route"][-1]["duration"])
    message = {
        "id": msg_id,
        "mail": msg_mail,
        "name": msg_name,
        "trip": {
            "departure": departure,
            "destination": destination,
            "start_date": start_date,
            "end_date": end_date,
        },
    }
    try:
        # loading data into elastic database.
        es.index(index="data-engineer-assignment", document=message)
        logger.info("message processed and loaded to DB successfully")
    except:
        # failed to connect to Database , so putting output into a file just for assignment purpose.
        logger.error(
            "error connecting to database, saving data in a local file and considering it success just for assignment porpuse."
        )
        message["trip"]["start_date"] = start_date.strftime("%Y-%M-%D %H:%M:%S")
        message["trip"]["end_date"] = end_date.strftime("%Y-%m-%d %H:%M:%S")
        with open("Data_DLQ.txt", "a") as data_dlq:
            print(message, file=data_dlq)
    return True


def pull_queue():
    logger.info(f"Pulling messages from {SQS_URL}...")

    while True:
        # this is not really required here, but in huge data pipelines it can be handy.
        time.sleep(1)
        # this is connection to SQS service to retrive data on the queue.
        response = sqs.receive_message(
            QueueUrl=SQS_URL,
            MaxNumberOfMessages=5,
            WaitTimeSeconds=10,
            AttributeNames=["All"],
        )

        messages = response.get("Messages", [])
        # if no messages in the queue, the pipeline stops.
        if not messages:
            logger.info("No messages, stopping .....")
            # time.sleep(10)
            # continue
            """ so this suppose to be a continue , wait for some time and retry to fetch data ( if this is a data stream ), will consider an-other schedule is handling this"""
            break
        for msg in messages:
            success = False
            try:
                receipt_handle = msg["ReceiptHandle"]
                body = json.loads(msg["Body"])
                process_message(body)

            except:
                """
                the data received has an issue, not in the expected formats, so this data would be sent to DLQ, usually this would trigger an alert to notify about such data, so issue could be tracked.
                """
                logger.error("error sending data to DLQ")
                with open("DLQ.txt", "a") as dlq:
                    print(msg, file=dlq)

            sqs.delete_message(QueueUrl=SQS_URL, ReceiptHandle=receipt_handle)


if __name__ == "__main__":
    pull_queue()
