"""
Batch layer of the Kraken vs Bybit project, once a day.

  check_inputs -> clean_trades -> spark_models -> direction_models -> save_results -> verify_output

Kafka, Flume and Flink are not here: they run all the time, and Airflow is for jobs that start and end.
Every run writes to its own folder, /crypto/runs/<date_time>, so earlier results are never changed.
"""
import io
import json
import os
import shutil
import tarfile
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.operators.python import get_current_context

HDFS = "hdfs://namenode:9000"
RUNS = os.getenv("RUNS_DIR", "/opt/airflow/runs")
PROJECT = os.getenv("PROJECT_DIR", "/project")
SPARK_WORK = "/tmp/bigdatap_airflow"
INPUTS = [f"{HDFS}/crypto/history", f"{HDFS}/crypto/trades"]
ML_IMAGE = "bigdatap-ml:local"
TASKS_EXPECTED = 7
MAX_WAITING = 5000


# ---------- small helpers around Docker ----------

def client():
    import docker
    return docker.from_env(timeout=3 * 3600, version="auto")


def run_in(container, command, check=True, env=None, quiet=False, user="root"):
    """Run a command in a running container, show its output live, return the text."""
    import codecs
    c = client()
    api = c.api
    box = c.containers.get(container)
    if not quiet:
        print(f"[{container}] {' '.join(command)}")
    job = api.exec_create(box.id, command, environment=env or {}, user=user)["Id"]
    decode = codecs.getincrementaldecoder("utf-8")("replace")
    text, line = [], ""
    for chunk in api.exec_start(job, stream=True):
        part = decode.decode(chunk)
        text.append(part)
        line += part
        while "\n" in line:
            one, line = line.split("\n", 1)
            if not quiet and " INFO " not in one:
                print(one)
    if line and not quiet:
        print(line)
    code = api.exec_inspect(job)["ExitCode"]
    if check and code != 0:
        raise AirflowException(f"Command failed in {container} (exit code {code})")
    return "".join(text) if check else (code, "".join(text))


def put(box, local, remote_dir):
    """Copy local files into a container."""
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w") as tar:
        for path in local:
            tar.add(path, arcname=os.path.basename(path))
    if not box.put_archive(remote_dir, data.getvalue()):
        raise AirflowException(f"Could not copy files to {remote_dir}")


def fetch(box, remote, local_dir):
    """Copy a file, or the files of a folder, out of a container."""
    stream, _ = box.get_archive(remote)
    data = io.BytesIO(b"".join(stream))
    os.makedirs(local_dir, exist_ok=True)
    with tarfile.open(fileobj=data) as tar:
        for m in tar.getmembers():
            if m.isfile():
                with open(os.path.join(local_dir, os.path.basename(m.name)), "wb") as f:
                    shutil.copyfileobj(tar.extractfile(m), f)


def hdfs(*args, check=True, quiet=False):
    return run_in("namenode", ["hdfs", "dfs", "-D", "dfs.replication=1", *args],
                  check=check, env={"HADOOP_USER_NAME": "root"}, quiet=quiet)


def spark_submit(script, *args):
    box = client().containers.get("spark-master")
    run_in("spark-master", ["mkdir", "-p", SPARK_WORK], quiet=True)
    put(box, [f"{PROJECT}/spark/batch_ml.py", f"{PROJECT}/spark/export_bars.py"], SPARK_WORK)
    run_in("spark-master", [
        "/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1500m",
        "--conf", "spark.ui.showConsoleProgress=false", "--conf", "spark.hadoop.dfs.replication=1",
        "--py-files", f"{SPARK_WORK}/batch_ml.py", f"{SPARK_WORK}/{script}", "--input", *INPUTS, *args],
        env={"HADOOP_USER_NAME": "root", "PYSPARK_PYTHON": "python3", "PYTHONIOENCODING": "utf-8"})


def run_name():
    """Cairo date and time of this run, the same for every task in it."""
    ctx = get_current_context()
    # a manual run is named after the moment it was started, a scheduled run after its scheduled time
    manual = str(getattr(ctx["dag_run"].run_type, "value", ctx["dag_run"].run_type)) == "manual"
    when = ctx["logical_date"] if manual else ctx["data_interval_end"]
    return pendulum.instance(when).in_timezone("Africa/Cairo").strftime("%Y-%m-%d_%H%M%S")


# ---------- the tasks ----------

@dag(
    dag_id="crypto_batch",
    description="Clean trades, train models and save everything in HDFS",
    schedule="0 20 * * *",
    start_date=pendulum.datetime(2026, 12, 16, tz="Africa/Cairo"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(hours=3)},
    doc_md=__doc__,
    tags=["crypto", "batch"],
)
def crypto_batch():

    @task(retries=2, retry_delay=timedelta(minutes=1))
    def check_inputs():
        """Stop early, with a clear message, if something the batch needs is down."""
        c = client()
        for name in ("kafka", "flume-agent2", "namenode", "datanode", "spark-master"):
            state = c.containers.get(name).status
            print(f"{name}: {state}")
            if state != "running":
                raise AirflowException(f"{name} is {state}. Start it first.")
        if "Safe mode is OFF" not in run_in("namenode", ["hdfs", "dfsadmin", "-safemode", "get"]):
            raise AirflowException("HDFS is still starting (safe mode is on).")
        for path in INPUTS:
            hdfs("-test", "-d", path)
        out = run_in("kafka", ["/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
                               "--describe", "--group", "flume-hdfs-consumer"], quiet=True)
        rows = [r.split() for r in out.splitlines() if r.startswith("flume-hdfs-consumer")]
        waiting = sum(int(r[5]) for r in rows if len(r) > 5 and r[5].isdigit())
        print(f"Trades still waiting for Flume: {waiting}")
        if not rows or waiting > MAX_WAITING:
            raise AirflowException(f"Flume is behind: {waiting} trades are not in HDFS yet.")
        if run_in("spark-master", ["pgrep", "-f", "deploy.SparkSubmit"], check=False, quiet=True)[0] == 0:
            raise AirflowException("Another Spark job is still running. Wait for it, then run this again.")
        if run_in("spark-master", ["python3", "-c", "import numpy"], check=False, quiet=True)[0] != 0:
            raise AirflowException("numpy is missing in spark-master. Run finish_project.ps1 -Step spark once.")

    @task
    def clean_trades():
        """Spark: raw JSON -> clean trades and 5-second bars, as Parquet in HDFS."""
        run = run_name()
        bars = f"{SPARK_WORK}/bars/bars_5s.csv.gz"
        spark_submit("export_bars.py", "--hdfs-out", f"{HDFS}/crypto/runs/{run}", "--out", bars)
        fetch(client().containers.get("spark-master"), bars, f"{RUNS}/{run}")

    @task
    def spark_models():
        """Spark: one-minute features, market analysis and 21 models."""
        run = run_name()
        out = f"{SPARK_WORK}/output"
        run_in("spark-master", ["rm", "-rf", out], quiet=True)
        spark_submit("batch_ml.py", "--hdfs-out", f"{HDFS}/crypto/runs/{run}", "--out", out)
        fetch(client().containers.get("spark-master"), out, f"{RUNS}/{run}/spark")

    @task
    def direction_models():
        """Six models and two ensembles for price direction, in their own container."""
        run = run_name()
        c = client()
        box = c.containers.create(ML_IMAGE, ["sleep", "infinity"], labels={"project": "bigdatap-airflow"})
        try:
            box.start()
            put(box, [f"{PROJECT}/ml/direction_features.py", f"{PROJECT}/ml/direction_models.py",
                      f"{RUNS}/{run}/bars_5s.csv.gz"], "/work")
            run_in(box.id, ["python", "-u", "/work/direction_models.py", "--bars", "/work/bars_5s.csv.gz",
                            "--out", "/work/results"])
            fetch(box, "/work/results", f"{RUNS}/{run}/price_direction")
        finally:
            box.remove(force=True)

    @task(retries=1, retry_delay=timedelta(minutes=1))
    def save_results():
        """Reports, predictions and price direction models -> HDFS."""
        run = run_name()
        box = client().containers.get("namenode")
        for folder, target in (("spark", "results"), ("price_direction", "price_direction")):
            files = [os.path.join(RUNS, run, folder, f) for f in sorted(os.listdir(f"{RUNS}/{run}/{folder}"))]
            tmp = f"{SPARK_WORK}/{run}/{target}"
            run_in("namenode", ["mkdir", "-p", tmp], quiet=True)
            put(box, files, tmp)
            hdfs("-mkdir", "-p", f"{HDFS}/crypto/runs/{run}")
            hdfs("-put", "-f", tmp, f"{HDFS}/crypto/runs/{run}/")
            run_in("namenode", ["rm", "-rf", tmp], quiet=True)

    @task
    def verify_output():
        """Fail if anything is missing, then print a short summary."""
        run = run_name()
        missing = []
        for part in ("clean_trades", "features/bars_5s", "features/minute_bars", "features/spread",
                     "models", "results", "price_direction"):
            code, out = hdfs("-count", f"{HDFS}/crypto/runs/{run}/{part}", check=False, quiet=True)
            rows = [x.split() for x in out.splitlines()] if code == 0 else []
            size = next((int(x[2]) for x in rows if len(x) == 4 and x[0].isdigit() and x[2].isdigit()), 0)
            print(f"{part}: {size / 1e6:.2f} MB")
            if size == 0:
                missing.append(part)
        with open(f"{RUNS}/{run}/spark/ml_results.json", encoding="utf-8") as f:
            spark = json.load(f)
        with open(f"{RUNS}/{run}/price_direction/direction_results.json", encoding="utf-8") as f:
            direction = json.load(f)
        done = [r for r in spark["results"] if r["status"] == "ok"]
        if len(done) != TASKS_EXPECTED:
            missing.append(f"{TASKS_EXPECTED - len(done)} Spark prediction tasks")
        if missing:
            raise AirflowException("Missing: " + ", ".join(missing))

        print(f"\nRun {run}: {spark['summary']['clean_rows']:,} clean trades")
        for r in done:
            print(f"  {r['task']:<11}{r['source']:<14}{r['chosen']:<24} better than a simple guess: {r['beats_baseline']}")
        for name, r in direction["exchanges"].items():
            print(f"  price direction, {name}: {r['best']['accuracy']:.1%} with {r['chosen']} "
                  f"(most common answer {r['best']['baseline']:.1%})")

    check_inputs() >> clean_trades() >> spark_models() >> direction_models() >> save_results() >> verify_output()


crypto_batch()
