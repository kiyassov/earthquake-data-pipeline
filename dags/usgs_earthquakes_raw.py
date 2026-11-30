import io


import pyarrow.parquet as pq
import pyarrow as pa
import pyarrow.csv as pv
import requests
from airflow.sdk.exceptions import AirflowFailException
from airflow.providers.amazon.aws.hooks.s3 import S3Hook


URL = 'https://earthquake.usgs.gov/fdsnws/event/1/query'

EARTHQUAKE_SCHEMA = pa.schema([
    ("time", pa.timestamp("ms", tz="UTC")),
    ("latitude", pa.float64()),
    ("longitude", pa.float64()),
    ("depth", pa.float64()),
    ("mag", pa.float64()),
    ("magType", pa.string()),
    ("nst", pa.int32()),
    ("gap", pa.float64()),
    ("dmin", pa.float64()),
    ("rms", pa.float64()),
    ("net", pa.string()),
    ("id", pa.string()),
    ("updated", pa.timestamp("ms", tz="UTC")),
    ("place", pa.string()),
    ("type", pa.string()),
    ("horizontalError", pa.float64()),
    ("depthError", pa.float64()),
    ("magError", pa.float64()),
    ("magNst", pa.int32()),
    ("status", pa.string()),
    ("locationSource", pa.string()),
    ("magSource", pa.string()),
])


def earthquake_table_to_parquet(table):
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    return buffer.getvalue()


def build_earthquake_key(day):
    return f"earthquake/daily/date={day}/earthquake.parquet"

def upload_to_s3(data, bucket, key):
    hook = S3Hook(aws_conn_id="rustfs_s3")
    hook.load_bytes(data,key=key,bucket_name=bucket, replace=True)


def parse_earthquake_csv(content):
    if content is None:
        return EARTHQUAKE_SCHEMA.empty_table()

    convert_options = pv.ConvertOptions(
        column_types=EARTHQUAKE_SCHEMA,
        include_columns=EARTHQUAKE_SCHEMA.names,
    )
    return pv.read_csv(io.BytesIO(content), convert_options=convert_options)

if __name__ == "__main__":
    def get_data(start_date, end_date):
        payload = {'format': 'csv', 'starttime': start_date, 'endtime': end_date}
        response = requests.get(URL, params=payload, timeout=30)

        if response.status_code == 200:
            return response.content
        elif response.status_code == 204:
            return None
        elif response.status_code == 400:
            raise AirflowFailException(
                f"USGS declined request,  start date: {start_date}, end date: {end_date}, {response.text}")
        else:
            response.raise_for_status()

data = get_data("2026-11-19", "2026-11-20")

