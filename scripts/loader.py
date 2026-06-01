import os
import boto3

from config import STORAGE_MODE, S3_BUCKET, PROCESSED_DIR, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION


def save_local(df, filename):
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    path = os.path.join(PROCESSED_DIR, filename)
    df.to_csv(path, index=False)
    print(f"Saved locally: {path}")


def save_s3(df, filename):
    s3 = boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_REGION,
    )
    key = f"processed/{filename}"
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=df.to_csv(index=False),
        ContentType="text/csv",
    )
    print(f"Uploaded to s3://{S3_BUCKET}/{key}")


def load(df, filename):
    if STORAGE_MODE == "local":
        save_local(df, filename)
    else:
        save_s3(df, filename)
