import json
import time
import boto3
from kafka import KafkaConsumer


#s3 creditenal
s3 = boto3.client(
    "s3",
    aws_access_key_id= 'xxxxxxxxx',
    aws_secret_access_key= 'xxxxxxxxx',
    region_name= 'xxxxx',

)

bucket_name = "amazon-s3-stockstreaming-bucket"


#Define consumer
consumer = KafkaConsumer(
    "stock-quotes",
    bootstrap_servers=["host.docker.internal:29092"],
    auto_offset_reset="earliest", 
    enable_auto_commit=True,
    group_id="bronze_consumer_v2",
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print("Consumer streaming and saving to AWS S3....")



#Main function
for message in consumer:
    record = message.value
    symbol = record.get("symbol", "unknown")
    ts = record.get("fetched_at", int(time.time()))
    key = f"{symbol}/{ts}.json"

    s3.put_object(
        Bucket=bucket_name,
        Key=key,
        Body=json.dumps(record),
        ContentType="application/json"
    )
    print(f"Saved record for {symbol} = s3://{bucket_name}/{key}")