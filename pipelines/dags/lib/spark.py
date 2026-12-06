"""Builds the spark-submit command used by every Spark task."""
from __future__ import annotations


def spark_submit(job: str, args: str) -> str:
    # Client mode: the driver runs in the Airflow worker, executors on the Spark cluster.
    # Connector jars are only put on the driver classpath – the cluster image already has them.
    return (
        "spark-submit"
        " --master $SPARK_MASTER_URL --deploy-mode client"
        " --name " + job +
        ' --driver-class-path "$SPARK_EXTRA_JARS/*"'
        " --driver-memory 1g"
        " --conf spark.executor.memory=$SPARK_EXECUTOR_MEMORY"
        " --conf spark.driver.host=airflow-scheduler"
        " --conf spark.driver.bindAddress=0.0.0.0"
        " --conf spark.ui.showConsoleProgress=false"
        f" $SPARK_JOBS_DIR/{job}.py {args}"
    )
