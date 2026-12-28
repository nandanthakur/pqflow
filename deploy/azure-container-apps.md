# pqflow on Azure Container Apps Jobs

Runs `pqflow run && pqflow test` as a scheduled Container Apps job. The project's
`pqflow.toml` (baked into the image) must point `[sources]` and `output_dir` at
`az://<container>/<key>` and set `memory_limit = "3GB"` or lower, below the job's 4 GiB.

The image's `ENTRYPOINT` is `tini -- pqflow`. `--command` replaces the image `ENTRYPOINT` and
`--args` replaces `CMD`, so the job below runs a shell under tini.

## Identity

A user-assigned managed identity assigned to the job, and role assignments on the
containers only.

```bash
az identity create --name <identity-name> --resource-group <resource-group> --location <location>
PRINCIPAL_ID=$(az identity show --name <identity-name> --resource-group <resource-group> \
  --query principalId -o tsv)
```

If the image comes from ACR, give the identity `AcrPull` on the registry:

```bash
az role assignment create --assignee-object-id "$PRINCIPAL_ID" --assignee-principal-type ServicePrincipal \
  --role AcrPull \
  --scope $(az acr show --name <acr-name> --query id -o tsv)
```

## Storage permissions

Storage account `<storage-account>`; sources and outputs use the `az://<container>/<key>`
form (for example `az://<container>/<prefix>`). `Storage Blob Data Reader` on the source
container, `Storage Blob Data Contributor` (reads, writes, deletes) on the output container:

```bash
SCOPE=/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Storage/storageAccounts/<storage-account>/blobServices/default/containers
az role assignment create --assignee-object-id "$PRINCIPAL_ID" --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Reader" --scope "$SCOPE/<source-container>"
az role assignment create --assignee-object-id "$PRINCIPAL_ID" --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" --scope "$SCOPE/<container>"
```

Sources are read from `az://<source-container>/<key>`, outputs go to `az://<container>/<key>`. The account
name and the managed-identity endpoint reach pqflow through environment variables that
`object_store` reads (`AZURE_STORAGE_ACCOUNT_NAME`, and `IDENTITY_ENDPOINT` set by Container
Apps); the env entry is in the job below. `AZURE_CLIENT_ID=<client-id>` (the identity's `clientId`, from `az identity show --name <identity-name> --resource-group <resource-group> --query clientId -o tsv`) selects the user-assigned identity. Managed-identity auth through Container Apps is not
verified end to end.

## Image

`<acr-name>.azurecr.io/pqflow:<tag>` (ACR), or `ghcr.io/<owner>/pqflow:<tag>` if the package
is public. `<tag>` is a commit SHA or release tag.

## Job

A Container Apps environment with a Log Analytics workspace, then the job: 2 vCPU and 4 GiB
(a legal pair), no retries, one replica, and a replica timeout below the cron interval.

```bash
az monitor log-analytics workspace create --resource-group <resource-group> \
  --workspace-name <workspace> --location <location>
az containerapp env create --name <environment> --resource-group <resource-group> --location <location> \
  --logs-workspace-id $(az monitor log-analytics workspace show --resource-group <resource-group> \
      --workspace-name <workspace> --query customerId -o tsv) \
  --logs-workspace-key $(az monitor log-analytics workspace get-shared-keys --resource-group <resource-group> \
      --workspace-name <workspace> --query primarySharedKey -o tsv)

az containerapp job create --name pqflow --resource-group <resource-group> --environment <environment> \
  --trigger-type Schedule --cron-expression "0 3 * * *" \
  --replica-timeout 7200 --replica-retry-limit 0 --parallelism 1 --replica-completion-count 1 \
  --image <acr-name>.azurecr.io/pqflow:<tag> \
  --cpu 2 --memory 4Gi \
  --mi-user-assigned $(az identity show --name <identity-name> --resource-group <resource-group> --query id -o tsv) \
  --registry-server <acr-name>.azurecr.io \
  --registry-identity $(az identity show --name <identity-name> --resource-group <resource-group> --query id -o tsv) \
  --env-vars AZURE_STORAGE_ACCOUNT_NAME=<storage-account> AZURE_CLIENT_ID=<client-id> \
  --command "/usr/bin/tini" "--" "sh" "-c" \
  --args "pqflow run && pqflow test"
```

The flags follow `az containerapp job create --help`; the CLI was not run for this guide.
Check `--command` and `--args` quoting on your CLI version before relying on it. In particular, confirm the standalone `--` reaches the container and isn't consumed by the CLI's argument parser, and that the log column names (`ContainerJobName_s`, `JobName_s`) match your workspace schema.

## Schedule

[A new file or a webhook](events.md#azure) can start the job as well. Its cron
trigger is `--cron-expression "0 3 * * *"` above (UTC). Change it with:

```bash
az containerapp job update --name pqflow --resource-group <resource-group> --cron-expression "0 3 * * *"
```

## Overlapping runs

Scheduled Container Apps jobs have no `Forbid` equivalent. Set `remote_lock = true` in `pqflow.toml`, so that a
second run fails before it changes anything ([the lock](../docs/outputs.md#locking-a-remote-output_dir)). The other guard is the schedule interval: `--parallelism 1`, `--replica-retry-limit 0`, and a
`--replica-timeout` (7200 seconds above) shorter than the cron interval, so a stuck
execution ends before the next one starts.

## Logs

Console output goes to the environment's Log Analytics workspace. Query the console-log table
for the job name:

```bash
az monitor log-analytics query --workspace $(az monitor log-analytics workspace show \
    --resource-group <resource-group> --workspace-name <workspace> --query customerId -o tsv) \
  --analytics-query "ContainerAppConsoleLogs_CL | where ContainerJobName_s startswith 'pqflow' | order by TimeGenerated desc | take 100"
az containerapp job execution list --name pqflow --resource-group <resource-group> -o table
```

## Alerts

An Azure Monitor scheduled-query alert on the workspace that fires when a `pqflow` execution
logs a failure, notifying the action group `<action-group>`. The log table for system events
(`ContainerAppSystemLogs_CL`) records failed job executions; the exact query and CLI syntax
below were not checked against a live workspace.

```bash
az monitor scheduled-query create --name pqflow-failed --resource-group <resource-group> \
  --scopes $(az monitor log-analytics workspace show --resource-group <resource-group> \
      --workspace-name <workspace> --query id -o tsv) \
  --condition "count 'failed' > 0" \
  --condition-query failed="ContainerAppSystemLogs_CL | where JobName_s startswith 'pqflow' and Reason_s == 'JobFailed'" \
  --evaluation-frequency 15m --window-size 15m \
  --action-groups $(az monitor action-group show --name <action-group> --resource-group <resource-group> --query id -o tsv)
```
