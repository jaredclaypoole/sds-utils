"""Recursively list every object in the public R1 S3 bucket."""

from pathlib import Path

import boto3
import pandas as pd
from botocore import UNSIGNED
from botocore.config import Config

BUCKET = "sds-public-data-593025701104"


def main() -> None:
    """Write info about files in an S3 bucket to csv."""
    s3 = boto3.client("s3", config=Config(signature_version=UNSIGNED))
    paginator = s3.get_paginator("list_objects_v2")
    row_dicts = []
    for page in paginator.paginate(Bucket=BUCKET):
        for obj in page.get("Contents", []):
            path = Path(obj["Key"])
            row_dict = dict(
                fname=path.name,
                path=str(path),
                bucket=f"s3://{BUCKET}/",
                ingestion_date=obj["LastModified"].isoformat(),
            )
            row_dicts.append(row_dict)

    df = pd.DataFrame(row_dicts)
    fpath_out = Path("released_files.csv")
    df.to_csv(fpath_out, index=False)

    print(f"Wrote {len(df)} file paths to {fpath_out}")


if __name__ == "__main__":
    main()
