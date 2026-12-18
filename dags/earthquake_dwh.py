import io
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Variable, dag, task
import pendulum
from airflow.sdk import Asset
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pyarrow.parquet as pq
from airflow.sdk.exceptions import AirflowFailException



EARTHQUAKE_RAW_ASSET = Asset("earthquakes_raw_daily")


CREATE_SCHEMA_SQL = "CREATE SCHEMA IF NOT EXISTS raw;"

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.earthquakes (
    time             timestamptz,
    latitude         double precision,
    longitude        double precision,
    depth            double precision,
    mag              double precision,
    magtype          text,
    nst              integer,
    gap              double precision,
    dmin             double precision,
    rms              double precision,
    net              text,
    id               text,
    updated          timestamptz,
    place            text,
    type             text,
    horizontalerror  double precision,
    deptherror       double precision,
    magerror         double precision,
    magnst           integer,
    status           text,
    locationsource   text,
    magsource        text,
    source_day       date        not null,
    loaded_at        timestamptz not null default now()
);
"""


def read_parquet_from_s3(bucket, key):
    hook = S3Hook(aws_conn_id="rustfs_s3")
    s3_object = hook.get_key(key=key, bucket_name=bucket)

    data = s3_object.get()["Body"].read()
    table = pq.read_table(io.BytesIO(data))

    return table

def load_day_to_dwh(table, day):

    columns = table.column_names
    sql_columns = ", ".join(c.lower() for c in columns)
    copy_sql = f"COPY raw.earthquakes ({sql_columns}, source_day) FROM STDIN"


    hook = PostgresHook(postgres_conn_id="dwh_postgres")
    conn = hook.get_conn()
    cur = conn.cursor()

    cur.execute(
            "DELETE FROM raw.earthquakes WHERE source_day = %s",
            (day,),
        )

    with cur.copy(copy_sql) as copy:
        for row in table.to_pylist():
            copy.write_row([row[c] for c in columns] + [day])


    conn.commit()
    conn.close()





@dag(
    dag_id="earthquake_dwh",
    schedule=[EARTHQUAKE_RAW_ASSET],
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": pendulum.duration(minutes=5),
        "retry_exponential_backoff": 2.0,
        "execution_timeout": pendulum.duration(minutes=10),
    },
    tags=["earthquake", "dwh"],
    doc_md="Loads daily earthquake Parquet files from the raw bucket into raw.earthquakes in the DWH.",
)
def earthquake_dwh():

    @task
    def create_raw_table():
        hook = PostgresHook(postgres_conn_id="dwh_postgres")
        hook.run([CREATE_SCHEMA_SQL, CREATE_TABLE_SQL])


    @task
    def load_to_dwh(triggering_asset_events=None):
        if not triggering_asset_events:
            raise AirflowFailException(
                "No asset events: this DAG runs only when earthquake_raw publishes a file."
            )

        bucket = Variable.get("raw_bucket")

        loaded = {}
        for event in triggering_asset_events[EARTHQUAKE_RAW_ASSET]:
            day = event.extra["day"]
            key = event.extra["key"]
            table = read_parquet_from_s3(bucket, key)
            load_day_to_dwh(table, day)
            loaded[day] = table.num_rows

        return loaded

    create_raw_table() >> load_to_dwh()

earthquake_dwh()
