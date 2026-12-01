"""Cloud run interacitons."""

from google.cloud import run_v2

from adapters import env


def run_job(job_name, env_vars=None, task_count=1, timeout=3600):
    """Run the Cloud Run job given by `job_name`.

    env_vars: override default environment variables.
    task_count: override default task count.
    timeout: override default timeout, in seconds.
    """
    client = run_v2.JobsClient()
    name = client.job_path(
        project=env.CLOUD_PROJECT,
        location=env.CLOUD_DEPLOY_REGION,
        job=job_name,
    )
    request = run_v2.RunJobRequest(
        name=name,
    )

    overrides_args = {}
    if env_vars is not None:
        env_var_overrides = [run_v2.EnvVar(name=k, value=v) for k, v in env_vars.items()]
        container_override = run_v2.RunJobRequest.Overrides.ContainerOverride(
            env=env_var_overrides,
        )
        overrides_args["container_overrides"] = [container_override]
    if timeout is not None:
        overrides_args["timeout"] = f"{timeout}s"
    if task_count is not None:
        overrides_args["task_count"] = task_count

    if overrides_args:
        request.overrides = run_v2.RunJobRequest.Overrides(**overrides_args)

    operation = client.run_job(request=request, timeout=timeout)
    return operation
