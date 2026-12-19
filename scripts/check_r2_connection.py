
import os
import boto3
from dotenv import load_dotenv

load_dotenv(".env")

required = [
    "R2_ENDPOINT_URL",
    "R2_ACCESS_KEY_ID",
    "R2_SECRET_ACCESS_KEY",
    "R2_BUCKET_NAME",
]

missing = [key for key in required if not os.getenv(key)]

if missing:
    raise RuntimeError(f"Missing environment variables: {missing}")

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["R2_ENDPOINT_URL"],
    aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    region_name="auto",
)

bucket = os.environ["R2_BUCKET_NAME"]

response = s3.list_objects_v2(
    Bucket=bucket,
    MaxKeys=10,
)

print("Connected to R2 successfully!")
print(f"Bucket: {bucket}")

for obj in response.get("Contents", []):
    print(f'{obj["Key"]} | {obj["Size"]} bytes')
