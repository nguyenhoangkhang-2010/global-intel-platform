"""Run a command inside a running compose service, from an Airflow task.

Why docker exec and not DockerOperator: the services already carry the right image, network, bind
mounts and credentials (dbt-refresh has the dbt project and the database login, lake-maintenance has
the Iceberg and S3 settings). A DockerOperator would have to repeat all of it, and a bind mount needs a
path as the Docker daemon sees it, which differs between Docker Desktop on Windows and Linux.

The command runs under `timeout` inside the container. That matters: when a client of docker exec goes
away (a killed task, a cleared run) the process it started keeps running in the container, so the only
reliable limit is one that lives next to the process.
"""
from __future__ import annotations

import logging
import os

PROJECT = os.environ.get("COMPOSE_PROJECT_NAME", "gip")
log = logging.getLogger(__name__)


class ExecError(RuntimeError):
    """The command failed, timed out or could not be started."""


def inner_command(cmd: list[str], timeout_s: float, lock: str | None = None) -> list[str]:
    """`cmd` wrapped so the container itself ends it: SIGTERM at the limit, SIGKILL 30 s later.

    With `lock`, commands that share the name queue up on a file lock in the container instead of
    overlapping. The time spent waiting counts against the timeout.
    """
    return ["timeout", "-k", "30", str(int(timeout_s)), *(["flock", f"/tmp/{lock}.lock"] if lock else []), *cmd]


def find_container(client, service: str, project: str = PROJECT):
    found = client.containers.list(filters={
        "label": [f"com.docker.compose.project={project}", f"com.docker.compose.service={service}"],
        "status": "running"})
    if not found:
        raise ExecError(f"no running container for service {service!r} in compose project {project!r}")
    return found[0]


def run_in_service(service: str, cmd: list[str], timeout_s: float, client=None, emit=None,
                   lock: str | None = None) -> list[str]:
    """Run `cmd` in the service's container, streaming its output to the task log. Returns the lines.

    `lock` serialises commands that must not overlap in one container: every Spark run there is a
    2 GB JVM, and two of them do not fit the 3 GB container (the maintenance loop never ran two).

    Raises ExecError on a non-zero exit (124 means the in-container timeout fired).
    """
    if client is None:
        import docker  # only the Airflow image has it; the pure tests pass a fake client

        client = docker.from_env()
    emit = emit or log.info
    container = find_container(client, service)
    api = client.api
    exec_id = api.exec_create(container.id, inner_command(cmd, timeout_s, lock), stdout=True, stderr=True)["Id"]
    lines: list[str] = []
    pending = b""
    for chunk in api.exec_start(exec_id, stream=True):
        pending += chunk
        while b"\n" in pending:
            raw, pending = pending.split(b"\n", 1)
            lines.append(raw.decode("utf-8", "replace").rstrip("\r"))
            emit(lines[-1])
    if pending:
        lines.append(pending.decode("utf-8", "replace").rstrip("\r"))
        emit(lines[-1])
    code = api.exec_inspect(exec_id)["ExitCode"]
    if code != 0:
        why = f"timed out after {int(timeout_s)} s" if code == 124 else f"exited {code}"
        raise ExecError(f"`{' '.join(cmd)}` {why} in {service}:\n" + "\n".join(lines[-15:]))
    return lines
