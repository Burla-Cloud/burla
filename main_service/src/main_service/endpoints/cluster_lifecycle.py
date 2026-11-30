import asyncio
import copy
import hashlib
import os
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor
from threading import Thread
from time import sleep, time

import requests
from fastapi import APIRouter, Depends, HTTPException, Request
from main_service.helpers import Logger, log_telemetry
from main_service.node import Container, Node
from main_service.providers import InstanceDeletedMidBoot, NoCapacity, get_provider
from main_service.transport_tls import CA_CERT_PATH

from main_service import (
    CLOUD_PROVIDER,
    CLUSTER_ID_TOKEN,
    CLUSTER_NAME,
    IN_CLIENT_HOSTED_MODE,
    IN_LOCAL_DEV_MODE,
    LOCAL_DEV_CONFIG,
    LOCAL_DEV_NODE_PORT_BASE,
    MAIN_SERVICE_URL_FOR_NODES,
    cluster_state,
    default_region,
    get_add_background_task_function,
    get_logger,
    history,
)

router = APIRouter()
# Local-dev grow ceiling: overrides the user-set max_vcpus because local
# nodes are containers on one laptop, not real VMs.
LOCAL_DEV_MAX_GROW_CPUS = 4

# Nodes booted by the grow path always get a short inactivity timeout
# regardless of the cluster-config value, so a burst-scaled job doesn't leave
# expensive hardware sitting idle long after the job finishes.
GROW_INACTIVITY_SHUTDOWN_TIME_SEC = 60
GROW_CAPACITY_RETRY_SEC = 30


def _remove_local_dev_cluster_containers():
    if not IN_LOCAL_DEV_MODE:
        return
    import docker
    from main_service.providers.local_docker import remove_container

    # Filter on this cluster's member label: matching by `node_` name prefix
    # would delete every other local-dev cluster's containers. Workers live on
    # each node's own docker daemon and die with it.
    docker_client = docker.APIClient(base_url="unix://var/run/docker.sock")
    containers = docker_client.containers(
        all=True, filters={"label": f"burla-cluster-member={CLUSTER_NAME}"}
    )
    for container in containers:
        remove_container(docker_client, container["Id"])


def _shutdown_cluster(
    logger: Logger,
    terminal_reason: dict | None = None,
):
    futures = []
    executor = ThreadPoolExecutor(max_workers=32)
    provider = get_provider()

    active_statuses = ("READY", "BOOTING", "RUNNING")
    active_nodes = [
        n for n in cluster_state.list_nodes() if n.get("status") in active_statuses
    ]
    for node_dict in active_nodes:
        cluster_state.update_node(
            node_dict["instance_name"],
            {
                "terminal_reason": terminal_reason
                or {
                    "code": "cluster_shutdown",
                    "source": "cluster_lifecycle",
                    "message": "The cluster was shut down.",
                }
            },
        )
        node = Node.from_state(logger, node_dict, provider)
        futures.append(executor.submit(node.delete))
    [future.result() for future in futures]
    executor.shutdown(wait=True)

    # FAILED tombstones exist so clients polling a mid-boot node can see the
    # failure; once the whole cluster is torn down they're purely historical
    # (and history already has them), so drop them from live state.
    for node_dict in cluster_state.list_nodes():
        if node_dict.get("status") == "FAILED":
            cluster_state.remove_node(node_dict["instance_name"])

    _remove_local_dev_cluster_containers()


def _taken_local_dev_node_ports():
    """Ports this cluster is already using. Node ports are published on the host
    and the client reaches nodes at localhost:<port>, so each cluster gets its
    own block starting at LOCAL_DEV_NODE_PORT_BASE. The state field covers a
    node from the moment Node.start records it (BOOTING nodes have no host yet);
    live containers cover a node deleted a moment ago that still holds its host
    port binding while docker tears it down."""
    import docker

    active_statuses = ("READY", "BOOTING", "RUNNING")
    ports = set()
    for node in cluster_state.list_nodes():
        if node.get("status") in active_statuses and node.get("port"):
            ports.add(node["port"])

    docker_client = docker.APIClient(base_url="unix://var/run/docker.sock")
    containers = docker_client.containers(
        filters={"label": f"burla-cluster-member={CLUSTER_NAME}"}
    )
    for container in containers:
        for port in container.get("Ports") or []:
            if port.get("PublicPort"):
                ports.add(port["PublicPort"])
    return ports


def _get_cluster_config():
    if IN_LOCAL_DEV_MODE:
        return LOCAL_DEV_CONFIG
    return history.get_cluster_config()


def config_with_job_overrides(config: dict, region: str | None, disk_gb: int | None):
    """Cluster config with a job's `region` / `disk_gb` request applied, so
    nodes booted for that job land where it asked. Copied because the input is
    the live settings dict (LOCAL_DEV_CONFIG in local-dev)."""
    if not region and not disk_gb:
        return config
    config = copy.deepcopy(config)
    for node_spec in config["Nodes"]:
        if region:
            node_spec["gcp_region"] = region
        if disk_gb:
            node_spec["disk_size_gb"] = disk_gb
    return config


def verify_nodes_can_reach_head():
    """Every non-local head is reachable by nodes through the relay. A dead
    tunnel is invisible from in here: VMs boot, retry an unreachable hostname
    until the boot timeout reaps them, and never manage to report an error
    anywhere. One round trip before booting turns that into an immediate error.

    Callers on the event loop must run this in a thread: the verification
    request arrives back through this same server."""
    if IN_LOCAL_DEV_MODE:
        return
    url = f"{MAIN_SERVICE_URL_FOR_NODES}/version"
    headers = {"Authorization": f"Bearer {CLUSTER_ID_TOKEN}"}
    verify = str(CA_CERT_PATH) if IN_CLIENT_HOSTED_MODE else True
    try:
        response = requests.get(url, headers=headers, verify=verify, timeout=5)
        response.raise_for_status()
    except requests.exceptions.RequestException as error:
        raise HTTPException(
            status_code=503,
            detail=(
                f"Nodes cannot reach the head "
                f"(GET {url} failed: {error}). Refusing to boot VMs that "
                "could never connect."
            ),
        )


def verify_cloud_credentials():
    """A client-hosted head boots VMs with the user's own CLI login (whatever
    the cloud SDK's default credential chain finds), and those sessions expire
    while the head is running. Checked here, an expired login is an immediate,
    actionable error; unchecked, it's nodes that appear, instantly fail, and
    vanish, with the real error buried in the failed node's logs. Deployed
    heads run on instance credentials and local-dev nodes are containers, so
    neither is checked.

    Blocking network round trip: callers on the event loop must run this in a
    thread."""
    if IN_LOCAL_DEV_MODE or not IN_CLIENT_HOSTED_MODE:
        return
    try:
        if CLOUD_PROVIDER == "aws":
            import boto3

            boto3.client("sts").get_caller_identity()
        elif CLOUD_PROVIDER == "azure":
            from main_service.providers.azure import _default_credential

            _default_credential().get_token("https://management.azure.com/.default")
        else:
            import google.auth
            from google.auth.transport.requests import Request as GoogleAuthRequest

            credentials, _ = google.auth.default()
            credentials.refresh(GoogleAuthRequest())
    except Exception as error:
        cloud_name, login_command = {
            "aws": ("AWS", "aws sso login"),
            "azure": ("Azure", "az login"),
        }.get(
            CLOUD_PROVIDER, ("Google Cloud", "gcloud auth application-default login")
        )
        error_summary = str(error).split("\n")[0]
        # Structured so the dashboard can render the fix as a copyable command
        # (see frontend ErrorToast.tsx); curl/scripts still get readable JSON.
        raise HTTPException(
            status_code=503,
            detail={
                "title": f"Not signed in to {cloud_name}",
                "message": (
                    f"Nodes can't start without an active {cloud_name} session "
                    f"on this machine. Run this in a terminal, then press "
                    f"Start again:"
                ),
                "command": login_command,
                "error": f"{type(error).__name__}: {error_summary}",
            },
        )


@router.post("/v1/local-dev/node-quantity/{quantity}")
def set_local_dev_node_quantity(quantity: int):
    """Test-only knob. Multi-node tests need more than the one node local-dev
    boots, and local-dev reads the quantity once at startup then forces it back
    to 1 on every settings write, so nothing else can change it at runtime."""
    if not IN_LOCAL_DEV_MODE:
        raise HTTPException(status_code=404, detail="local-dev clusters only")
    LOCAL_DEV_CONFIG["Nodes"][0]["quantity"] = quantity
    return {"quantity": quantity}


def _retry_grow_node_while_job_runs(job_id: str, node_start_kwargs: dict):
    """The cloud had no capacity for one of a grow=True job's nodes. Keep
    booting a fresh node in its place until one starts or the job ends; the
    client picks it up mid-job like any replacement node. It covers the failed
    node's slots, which were already charged to the job's grow budget."""
    while True:
        sleep(GROW_CAPACITY_RETRY_SEC)
        job = cluster_state.get_job(job_id)
        if not job or job.get("status") != "RUNNING":
            return
        try:
            Node.start(**{**node_start_kwargs, "instance_name": None})
            return
        except NoCapacity:
            continue


def _start_nodes(
    logger: Logger,
    config: dict,
    n_nodes_to_add: int = None,
    node_instance_names: list[str] = None,
    reserved_for_job: str = None,
    node_machine_types: list[str] = None,
    containers_override: list[dict] = None,
    inactivity_shutdown_time_sec_override: int | None = None,
    node_target_parallelisms: list[int] = None,
):
    # Lowest free port rather than highest+1, so a node slot is reused by the
    # node that replaces it. The heavy per-slot caches (inner docker image
    # store, worker python env) are keyed by port, and the test suite churns
    # nodes hard enough that ever-climbing ports would rebuild both every time.
    taken_ports = _taken_local_dev_node_ports() if IN_LOCAL_DEV_MODE else set()
    futures = []
    executor = ThreadPoolExecutor(max_workers=32)
    provider = get_provider()

    def _add_node_logged(**node_start_kwargs):
        try:
            return Node.start(**node_start_kwargs).instance_name
        except InstanceDeletedMidBoot:
            return None
        except NoCapacity:
            job = cluster_state.get_job(reserved_for_job) if reserved_for_job else None
            if job and job.get("grow"):
                retry = Thread(
                    target=_retry_grow_node_while_job_runs,
                    args=(reserved_for_job, node_start_kwargs),
                    daemon=True,
                )
                retry.start()
            raise

    for node_spec in config["Nodes"]:
        quantity = node_spec["quantity"] if n_nodes_to_add is None else n_nodes_to_add
        spec_containers = containers_override or node_spec["containers"]
        for index in range(quantity):
            node_service_port = LOCAL_DEV_NODE_PORT_BASE
            if IN_LOCAL_DEV_MODE:
                node_service_port = LOCAL_DEV_NODE_PORT_BASE + 1
                while node_service_port in taken_ports:
                    node_service_port += 1
                taken_ports.add(node_service_port)
            instance_name = (
                None if node_instance_names is None else node_instance_names[index]
            )
            machine_type = (
                node_machine_types[index]
                if node_machine_types is not None
                else node_spec["machine_type"]
            )
            inactivity_timeout = (
                inactivity_shutdown_time_sec_override
                if inactivity_shutdown_time_sec_override is not None
                else node_spec.get("inactivity_shutdown_time_sec")
            )
            node_start_kwargs = dict(
                logger=logger,
                machine_type=machine_type,
                region=node_spec.get("gcp_region") or default_region(),
                containers=[Container.from_dict(c) for c in spec_containers],
                provider=provider,
                service_port=node_service_port,
                sync_bucket_name=config["gcs_bucket_name"],
                inactivity_shutdown_time_sec=inactivity_timeout,
                disk_size=node_spec.get("disk_size_gb"),
                instance_name=instance_name,
                reserved_for_job=reserved_for_job,
                target_parallelism=(
                    node_target_parallelisms[index]
                    if node_target_parallelisms is not None
                    else None
                ),
            )
            futures.append(executor.submit(_add_node_logged, **node_start_kwargs))
        if n_nodes_to_add is not None:
            break

    exec_results = [future.result() for future in futures]
    executor.shutdown(wait=True)
    node_instance_names = [result for result in exec_results if result is not None]

    # There used to be a sweep here removing every cluster-member container this
    # call didn't just boot. It existed to clean up sibling-mode leftover worker
    # containers, which don't exist anymore (workers live inside their node),
    # and it killed live nodes: restarts run as background tasks and arrive back
    # to back from the test fixtures, and the earlier restart's sweep landed
    # after the later restart's nodes had booted and taken jobs, deleting them
    # mid-job. Shutdown already sweeps this cluster's containers by label.
    return node_instance_names


def _mark_running_jobs_with_lifecycle_event(event: str, message: str):
    """
    Runs synchronously in the restart/shutdown endpoints so clients see a
    definitive lifecycle signal (riding the next /results response from their
    nodes) before those nodes start going away and producing infrastructure
    errors.
    """
    running_job_ids = cluster_state.running_job_ids()
    if not running_job_ids:
        return
    timestamp = time()
    log_doc = {
        "logs": [{"message": message, "timestamp": timestamp}],
        "timestamp": timestamp,
        "is_error": True,
    }
    extra = (
        {"cluster_restarted": True}
        if event == "cluster_restarted"
        else {"cluster_shutdown": True}
    )
    for job_id in running_job_ids:
        history.add_job_logs(job_id, [log_doc])
        cluster_state.update_job(
            job_id,
            {
                "status": "CANCELED",
                "terminal_reason": {
                    "code": event,
                    "source": "cluster_lifecycle",
                    "message": message,
                },
                **extra,
            },
        )


def _restart_cluster(logger: Logger):
    start = time()

    _shutdown_cluster(
        logger,
        terminal_reason={
            "code": "cluster_restarted",
            "source": "cluster_lifecycle",
            "message": "The cluster was restarted.",
        },
    )
    _remove_local_dev_cluster_containers()

    config = _get_cluster_config()
    msg = f"Booting {config['Nodes'][0]['quantity']} {config['Nodes'][0]['machine_type']} nodes"
    log_telemetry(msg, severity="INFO")

    _start_nodes(logger, config)

    duration = time() - start
    logger.log(f"Restarted after {duration//60}m {duration%60}s")


@router.post("/v1/cluster/restart")
def restart_cluster(
    logger: Logger = Depends(get_logger),
    add_background_task=Depends(get_add_background_task_function),
):
    verify_nodes_can_reach_head()
    verify_cloud_credentials()
    _mark_running_jobs_with_lifecycle_event(
        "cluster_restarted", "The cluster was restarted."
    )
    add_background_task(_restart_cluster, logger)


@router.post("/v1/cluster/shutdown")
async def shutdown_cluster(
    logger: Logger = Depends(get_logger),
):
    start = time()

    _mark_running_jobs_with_lifecycle_event(
        "cluster_shutdown", "The cluster was shut down."
    )
    log_telemetry("Cluster turned off.", severity="INFO")
    await asyncio.to_thread(_shutdown_cluster, logger)

    duration = time() - start
    logger.log(f"Shut down after {duration//60}m {duration%60}s")


# ------------------------------------------------------------ deploy migration
# A first `burla deploy` moves this machine's client-hosted history into the
# new deployed cluster: deploy pauses this head, snapshots its history db,
# and uploads the snapshot to the deployed head's import endpoint.


@router.post("/v1/cluster/pause_job_admission")
def pause_job_admission():
    if not cluster_state.pause_job_admission_if_idle():
        raise HTTPException(status_code=409, detail="A job is currently running.")


@router.post("/v1/cluster/resume_job_admission")
def resume_job_admission():
    cluster_state.resume_job_admission()


@router.post("/v1/cluster/import_history")
async def import_history(request: Request):
    # Cluster-token only: authorized dashboard users must not be able to
    # inject arbitrary history rows.
    if request.headers.get("Authorization") != f"Bearer {CLUSTER_ID_TOKEN}":
        raise HTTPException(status_code=403, detail="cluster token required")

    content_length = request.headers.get("Content-Length")
    if content_length is None:
        raise HTTPException(status_code=411, detail="Content-Length required")
    upload_size = int(content_length)
    _verify_history_import_disk_space(upload_size)

    digest = hashlib.sha256()
    descriptor, snapshot_path = tempfile.mkstemp(suffix=".db")
    try:
        bytes_written = 0
        with os.fdopen(descriptor, "wb") as snapshot_file:
            async for chunk in request.stream():
                digest.update(chunk)
                snapshot_file.write(chunk)
                bytes_written += len(chunk)
        if bytes_written != upload_size:
            raise HTTPException(status_code=400, detail="Content-Length mismatch")
        imported = await asyncio.to_thread(
            _import_history_snapshot, snapshot_path, digest.hexdigest()
        )
    finally:
        os.remove(snapshot_path)
    return {"imported": imported}


def _verify_history_import_disk_space(upload_size: int):
    db_path = history.DB_PATH
    db_directory = os.path.dirname(db_path) or "."
    temp_directory = tempfile.gettempdir()
    db_size = sum(
        os.path.getsize(path)
        for path in (db_path, f"{db_path}-wal", f"{db_path}-shm")
        if os.path.exists(path)
    )
    reserve = max(1024**3, (db_size + upload_size + 4) // 5)
    if os.stat(db_directory).st_dev == os.stat(temp_directory).st_dev:
        required = 3 * upload_size + db_size + reserve
        if shutil.disk_usage(db_directory).free < required:
            raise HTTPException(
                status_code=507,
                detail=f"History import requires {required} free bytes.",
            )
        return

    temp_required = upload_size + reserve
    db_required = 2 * upload_size + db_size + reserve
    if (
        shutil.disk_usage(temp_directory).free < temp_required
        or shutil.disk_usage(db_directory).free < db_required
    ):
        raise HTTPException(
            status_code=507,
            detail=(
                f"History import requires {temp_required} temporary and "
                f"{db_required} database free bytes."
            ),
        )


def _import_history_snapshot(snapshot_path: str, digest: str) -> bool:
    config = history.snapshot_cluster_config(snapshot_path)
    if config is not None:
        deployed_config = history.get_cluster_config()
        # The snapshot's config has no shared-workspace bucket (client-hosted
        # heads run without one), and on AWS its node region may be one this
        # deployment never prepared (the node AMI may not be published there).
        config["gcs_bucket_name"] = deployed_config.get("gcs_bucket_name")
        if CLOUD_PROVIDER == "aws":
            deployed_region = deployed_config["Nodes"][0]["gcp_region"]
            for node_spec in config["Nodes"]:
                node_spec["gcp_region"] = deployed_region
    return history.import_snapshot(snapshot_path, digest, config)
