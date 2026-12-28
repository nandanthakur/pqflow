# pqflow with Apache Airflow

One Airflow task runs the whole project in its container, on Kubernetes. pqflow already knows the
order of the models, runs independent ones at once and skips those that are up to date, so a task
per model would only start more containers, which can't write to one `output_dir` at the same time.

| File | What it is |
|---|---|
| [`pqflow_dag.py`](airflow/pqflow_dag.py) | `pqflow run && pqflow test` in one pod, once a day |
| [`pqflow_ballista_dag.py`](airflow/pqflow_ballista_dag.py) | the same, with a [Ballista cluster](../docs/running.md#large-models-on-a-cluster) that Airflow starts before the run and stops after it |
| [`rbac.yaml`](airflow/rbac.yaml) | what Airflow may do in pqflow's namespace |

They are written for Airflow 3 with its Kubernetes provider, which the official image has:
`apache-airflow-providers-cncf-kubernetes`. Airflow itself doesn't need pqflow installed.

## Set it up

1. Build the image of your project ([Deploying](../docs/deploying.md)), with `[sources]` and
   `output_dir` on object storage. In `pqflow.toml`, set `remote_lock = true` and a `memory_limit`
   below the pod's memory.
2. Create the ServiceAccount `pqflow` with access to the storage: the top of
   [`cronjob.yaml`](kubernetes/cronjob.yaml) has examples for EKS, AKS and GKE.
3. Let Airflow start pods there. Fill in `rbac.yaml` with the ServiceAccount of Airflow's workers,
   then `kubectl apply -n <namespace> -f rbac.yaml`.
4. Fill in the DAG and copy it to Airflow's DAG folder.

The DAGs use the connection `kubernetes_default`. Without one, Airflow uses the ServiceAccount
of its own pod, so for a pqflow in another Kubernetes cluster you have to define it.

## What Airflow does, and what pqflow does

- **One run at a time.** `max_active_runs=1` makes the next run wait, also one started by hand.
  It covers this DAG only: `remote_lock` stops every other run, such as one from a laptop.
- **Retries** cost little: pqflow skips the models that the first try finished. A database that hung
  up or a cluster that can't be reached may work the second time. A failed test won't, so set
  `retries=0` if the tests are what usually fails.
- **A run that takes too long** ends with `execution_timeout`, which deletes the pod. An output is
  replaced in one step or not at all, so the previous ones stay.
- **The log** of pqflow is the log of the task. The pod is deleted at its end.
- **A backfill is a command of pqflow**, not of Airflow: a run brings every model up to date whatever its
  date is, so `catchup` is off.
- **Switching the DAG on** starts one run at once, for the last time that its schedule has passed.

For an alert, use Airflow's own, such as `on_failure_callback` or an email.

## With a Ballista cluster

Apply [`ballista.yaml`](kubernetes/ballista.yaml) in pqflow's namespace, once, and add `[cluster]` to
`pqflow.toml` as its first lines say. The image has to be built with the feature `cluster`. The DAG then does this:

| Task | |
|---|---|
| `start_cluster` | scales the scheduler to 1 pod and the workers to 2 |
| `wait_for_cluster` | waits until they are ready, for up to 15 minutes, without holding a slot of Airflow |
| `pqflow` | runs the project |
| `stop_cluster` | scales both to 0, also when the run failed or the workers never got ready |

- Between runs there are no pods. To also pay for no machines, put the workers on nodes that your cluster adds and
  removes by itself, such as a node group with an autoscaler.
- During a run, the autoscaler in `ballista.yaml` adds workers. It leaves a Deployment with 0 pods alone.
- `kubectl apply` of `ballista.yaml` starts the scheduler, and the workers if they never ran; the end of the next run stops them.
- When `stop_cluster` fails, the workers run on, and the run still counts as a success if `pqflow` was one. So give
  that task an alert of its own, with `on_failure_callback` in its `@task(...)`.
- Only this DAG may use the cluster, as its end stops it for everyone.
- Don't set `dagrun_timeout`: Airflow then skips `stop_cluster`, and the workers run on.

## Without Kubernetes

The idea stays: one task that starts the container and waits for it. On AWS, `EcsRunTaskOperator` can
run the task definition of [the ECS recipe](aws-ecs.md), without its schedule.
