"""pqflow with a Ballista cluster that runs only while it is needed.

start_cluster >> wait_for_cluster >> pqflow >> stop_cluster

The cluster is the one of ../kubernetes/ballista.yaml. ../airflow.md says what else
this needs. Replace what is in <angle brackets>.
"""

from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG, task
from kubernetes.client import models as k8s

NAMESPACE = "<namespace>"
# How many pods of each Deployment to start. The autoscaler of ballista.yaml takes over from there:
# it leaves a Deployment with no pods alone, and one with pods between minReplicas and maxReplicas.
CLUSTER = {"ballista-scheduler": 1, "ballista-worker": 2}


def scale(replicas: dict[str, int]) -> None:
    apps = KubernetesHook().apps_v1_client
    for name, count in replicas.items():
        apps.patch_namespaced_deployment_scale(name, NAMESPACE, {"spec": {"replicas": count}})


with DAG(
    dag_id="pqflow_ballista",
    schedule="0 3 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,  # one run brings every model up to date, so missed ones aren't made up for
    max_active_runs=1,  # runs must not overlap, and the first to end would stop the other's cluster
    # No dagrun_timeout: it skips stop_cluster, and the workers would run on. Each task has a limit.
):

    @task(retries=2, execution_timeout=timedelta(minutes=5))
    def start_cluster():
        scale(CLUSTER)

    # Apart from start_cluster: Airflow runs stop_cluster only when start_cluster succeeded, so
    # workers that never get ready must not make that one fail.
    @task.sensor(poke_interval=15, timeout=900, mode="reschedule")
    def wait_for_cluster() -> bool:
        apps = KubernetesHook().apps_v1_client
        return all(
            (apps.read_namespaced_deployment(name, NAMESPACE).status.ready_replicas or 0) >= count
            for name, count in CLUSTER.items()
        )

    @task(retries=5, execution_timeout=timedelta(minutes=5))
    def stop_cluster():
        scale(dict.fromkeys(CLUSTER, 0))

    pqflow = KubernetesPodOperator(
        task_id="pqflow",
        name="pqflow",
        namespace=NAMESPACE,
        image="<registry>/pqflow:<tag>",  # built with FEATURES=...,cluster; the released one isn't
        # Replaces the image's entrypoint (tini -- pqflow), so that a shell runs both commands.
        cmds=["/usr/bin/tini", "--", "sh", "-c"],
        arguments=["pqflow run && pqflow test"],
        service_account_name="pqflow",  # its cloud identity, as in ../kubernetes/cronjob.yaml
        labels={"app": "pqflow"},  # the NetworkPolicy of ballista.yaml admits only these pods
        env_vars={"AWS_REGION": "<region>"},
        # memory_limit in pqflow.toml stays below the limit here: "3GB" for 4Gi.
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "1", "memory": "3Gi"},
            limits={"cpu": "2", "memory": "4Gi"},
        ),
        execution_timeout=timedelta(hours=2),  # deletes the pod
        retries=1,  # skips the models that the first try finished; the cluster runs until then
        retry_delay=timedelta(minutes=5),
    )

    start = start_cluster().as_setup()
    ready = wait_for_cluster().as_setup()  # a setup, so that clearing pqflow waits for it again
    # Without on_failure_fail_dagrun: with it, only stop_cluster would decide whether the run failed,
    # and a run in which pqflow failed would be a success.
    stop = stop_cluster().as_teardown(setups=start)
    start >> ready >> pqflow >> stop
