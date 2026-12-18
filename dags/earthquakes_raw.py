import io
import pendulum
from airflow.sdk import CronDataIntervalTimetable, Variable, dag, task
from airflow.sdk.exceptions import AirflowFailException
import pyarrow.parquet as pq
import pyarrow as pa
import pyarrow.csv as pv
import requests
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Asset

EARTHQUAKE_RAW_ASSET = Asset("earthquakes_raw_daily")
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


@dag(
    dag_id="earthquakes_raw",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": pendulum.duration(minutes=5),
        "retry_exponential_backoff": 2.0,
        "execution_timeout": pendulum.duration(minutes=10),
    },
    tags=["earthquake", "raw"],
    doc_md="Loads one day of earthquake data from the API to raw storage as Parquet.",
)

def earthquakes_raw():


    @task(outlets=[EARTHQUAKE_RAW_ASSET])
    def extract_load_raw(data_interval_start=None, data_interval_end=None,outlet_events=None):
        if data_interval_start is None or data_interval_end is None or outlet_events is None:
             raise AirflowFailException("No data interval: trigger the DAG with a logical date or use backfill.")

        data = get_data(data_interval_start.isoformat(), data_interval_end.isoformat())
        table = parse_earthquake_csv(data)

        day = data_interval_start.to_date_string()
        bucket = Variable.get("raw_bucket")
        key = build_earthquake_key(day)
        parquet_data = earthquake_table_to_parquet(table)
        upload_to_s3(parquet_data,bucket,key)
        outlet_events[EARTHQUAKE_RAW_ASSET].extra = {"day": day, "key": key}
        return key
    extract_load_raw()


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


earthquakes_raw()
