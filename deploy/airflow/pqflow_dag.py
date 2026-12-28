"""pqflow on a schedule: one task runs the whole project in its container.

../airflow.md says what it needs. Replace what is in <angle brackets>.
"""

from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

with DAG(
    dag_id="pqflow",
    schedule="0 3 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,  # one run brings every model up to date, so missed ones aren't made up for
    max_active_runs=1,  # runs must not overlap: the next one waits
):
    KubernetesPodOperator(
        task_id="pqflow",
        name="pqflow",
        namespace="<namespace>",
        image="ghcr.io/<owner>/pqflow:<tag>",  # a commit SHA or release tag, not a floating one
        # Replaces the image's entrypoint (tini -- pqflow), so that a shell runs both commands.
        cmds=["/usr/bin/tini", "--", "sh", "-c"],
        arguments=["pqflow run && pqflow test"],
        service_account_name="pqflow",  # its cloud identity, as in ../kubernetes/cronjob.yaml
        labels={"app": "pqflow"},
        env_vars={"AWS_REGION": "<region>"},
        # memory_limit in pqflow.toml stays below the limit here: "3GB" for 4Gi.
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "1", "memory": "3Gi"},
            limits={"cpu": "2", "memory": "4Gi"},
        ),
        execution_timeout=timedelta(hours=2),  # deletes the pod
        retries=1,  # skips the models that the first try finished
        retry_delay=timedelta(minutes=5),
    )
