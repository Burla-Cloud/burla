import asyncio
import base64
import io
import json
import os
import pickle
import ssl
import sys
import traceback
from asyncio import create_task
from contextlib import AsyncExitStack
from queue import Empty, Queue
from threading import Event, Lock, Thread
from time import time
from types import ModuleType
from typing import Callable, Literal, Optional, Union

FuncGpu = Literal["T4", "A100", "A100_40G", "A100_80G", "H100", "H100_80G"]
FuncRam = Union[int, Literal["dynamic"]]
FuncCpu = Union[int, Literal["dynamic"]]
from uuid import uuid4

_N_FOUR_STANDARD_CPU_TO_RAM = {
    1: 4,
    2: 8,
    4: 16,
    8: 32,
    16: 64,
    32: 128,
    48: 192,
    64: 256,
    80: 320,
}

import aiohttp
import cloudpickle
from yaspin import Spinner, yaspin

from burla import CONFIG_PATH, __version__
from burla._cluster_client import (
    ClusterClient,
    NodesBusy,
    _in_burla_worker,
    _local_host_from,
)
from burla._env_scan import (
    local_module_source_zip,
    modules_to_pickle_by_value,
    raise_on_call_time_local_imports,
    scan_environment,
)
from burla._heartbeat import run_in_subprocess, send_alive_pings
from burla._helpers import install_signal_handlers, restore_signal_handlers
from burla._node import (
    AllNodesBusy,
    ClusterRestarted,
    ClusterShutdown,
    DetachRequiresDeployedCluster,
    JobCanceled,
    JobStalled,
    MainServiceTimeout,
    Node,
    NoCompatibleNodes,
    NoNodes,
    NodeDisconnected,
    NodesFailedToBoot,
    UnauthorizedError,
    reset_silence_clocks_after_suspend,
    VersionMismatch,
    wait_for_nodes_to_be_ready,
)
from burla._reporting import (
    RemoteParallelMapReporter,
    log_job_failure_telemetry,
    stdio_supports_spinner,
)

_FUNCTION_PAYLOAD_MAGIC = b"BURLA_FUNCTION_V2\0"
_FUNCTION_PICKLE_LOCK = Lock()


# Happens-before bookkeeping for nested rpm calls, keyed by the run id the
# worker assigns to each UDF invocation. Recording each call's position in
# its run's call order lets the dashboard draw sequential calls as pipeline
# stages and concurrent calls as parallel branches without inferring either
# from timestamps.
_NESTED_RUN_LOCK = Lock()
_NESTED_RUNS: dict = {}


def _nested_call_context() -> dict:
    """Inside a worker, the node writes the enclosing job's id into the
    credentials file it mounts at CONFIG_PATH, and the worker assigns each
    UDF invocation a fresh run id (env var). Nested rpm calls report both,
    plus this call's index and depth in the run's happens-before order:
    depth = one past the deepest call that had already returned when this
    call started, so calls that overlap in the caller share a depth."""
    if not _in_burla_worker():
        return {}
    run_id = os.environ.get("BURLA_PARENT_RUN_ID")
    with _NESTED_RUN_LOCK:
        run = _NESTED_RUNS.setdefault(
            run_id, {"next_index": 0, "depths": {}, "returned": set()}
        )
        call_index = run["next_index"]
        run["next_index"] += 1
        returned_depths = [run["depths"][i] for i in run["returned"]]
        depth = max(returned_depths) + 1 if returned_depths else 0
        run["depths"][call_index] = depth
    return {
        "parent_job_id": json.loads(CONFIG_PATH.read_text()).get("current_job_id"),
        "parent_run_id": run_id,
        "parent_call_index": call_index,
        "parent_call_depth": depth,
    }


def _mark_nested_call_returned(context: dict):
    if not context:
        return
    with _NESTED_RUN_LOCK:
        run = _NESTED_RUNS[context["parent_run_id"]]
        run["returned"].add(context["parent_call_index"])


def _pickle_function(function_: Callable, local_module_names: set) -> bytes:
    if not local_module_names:
        return cloudpickle.dumps(function_)

    # By-value module objects include their whole live namespace. Bundle source
    # so module references stay imports while local functions still travel by value.
    module_sources = local_module_source_zip(local_module_names)
    default_module_reduce = cloudpickle.CloudPickler.dispatch[ModuleType]

    def module_reduce(module):
        if module.__name__ in local_module_names:
            return cloudpickle.cloudpickle.subimport, (module.__name__,)
        return default_module_reduce(module)

    class FunctionPickler(cloudpickle.CloudPickler):
        dispatch = cloudpickle.CloudPickler.dispatch.copy()
        dispatch_table = dispatch

    FunctionPickler.dispatch[ModuleType] = module_reduce
    output = io.BytesIO()
    with _FUNCTION_PICKLE_LOCK:
        previously_registered = (
            local_module_names
            & cloudpickle.cloudpickle._PICKLE_BY_VALUE_MODULES.copy()
        )
        for module_name in local_module_names:
            cloudpickle.register_pickle_by_value(sys.modules[module_name])
        try:
            FunctionPickler(output, protocol=pickle.HIGHEST_PROTOCOL).dump(function_)
        finally:
            for module_name in local_module_names - previously_registered:
                cloudpickle.unregister_pickle_by_value(sys.modules[module_name])

    envelope = (sorted(local_module_names), module_sources, output.getvalue())
    return _FUNCTION_PAYLOAD_MAGIC + pickle.dumps(
        envelope, protocol=pickle.HIGHEST_PROTOCOL
    )


def _machine_ram_gb(machine_type: str) -> int:
    if (
        machine_type.startswith("n4-standard-")
        and machine_type.split("-")[-1].isdigit()
    ):
        return _N_FOUR_STANDARD_CPU_TO_RAM[int(machine_type.split("-")[-1])]
    return 0


def _read_process_stderr(process) -> str:
    stderr_buffer = getattr(process, "stderr_buffer", None)
    if stderr_buffer is not None:
        stderr_buffer.flush()
        stderr_buffer.seek(0)
        return stderr_buffer.read().decode("utf-8", errors="replace")
    if process.stderr is None:
        return ""
    return process.stderr.read().decode("utf-8", errors="replace")


async def _nodes_failed_to_boot_exception(nodes: list[Node]) -> NodesFailedToBoot:
    exception = NodesFailedToBoot(nodes)
    failed_node = nodes[0]
    reason = await failed_node.client.get_node_fail_reason(failed_node.instance_name)
    if reason:
        exception.add_note(f"Log from {failed_node.instance_name}:\n{reason}")
    exception.add_note(
        "Failed nodes: " + ", ".join(node.instance_name for node in nodes)
    )
    return exception


async def _job_lifecycle_exception(client: ClusterClient, job_id: str):
    last_error = None
    for _ in range(3):
        try:
            job_dict = await client.get_job(job_id) or {}
        except Exception as error:
            last_error = error
            await asyncio.sleep(1)
            continue
        if job_dict.get("cluster_shutdown"):
            return ClusterShutdown(), None, job_dict
        if job_dict.get("cluster_restarted"):
            return ClusterRestarted(), None, job_dict
        if job_dict.get("dashboard_canceled"):
            return JobCanceled("\n\nJob canceled from dashboard.\n"), None, job_dict
        return None, None, job_dict
    return None, last_error, None


def _job_diagnostic_summary(job_dict: dict | None) -> str | None:
    if job_dict is None:
        return None
    status = job_dict.get("status")
    all_inputs_uploaded = job_dict.get("all_inputs_uploaded")
    client_has_all_results = job_dict.get("client_has_all_results")
    return (
        f"Job diagnostics: status={status}, "
        f"all_inputs_uploaded={all_inputs_uploaded}, client_has_all_results={client_has_all_results}"
    )


class FunctionTooBig(Exception):
    def __init__(self, function_name: str):
        msg = (
            f"\n\nYour function `{function_name}` is referencing some large objects!\n"
        )
        msg += "Functions submitted to Burla, including objects they reference that are defined elsewhere, must be less than 0.1GB.\n"
        msg += "Does your function reference any big numpy arrays, dataframes, or other objects defined elsewhere?\n"
        msg += "Please pass these as inputs to your function, or download them from the internet once inside the function.\n"
        msg += "We apologize for this temporary limitation! If this is confusing or blocking you, please tell us! (jake@burla.dev)\n\n"
        super().__init__(msg)


EXEC_TYPES_TO_NOT_ALERT = [
    NoNodes,
    AllNodesBusy,
    NoCompatibleNodes,
    JobCanceled,
    JobStalled,
    ClusterRestarted,
    ClusterShutdown,
    VersionMismatch,
    FunctionTooBig,
    DetachRequiresDeployedCluster,
    MainServiceTimeout,
    UnauthorizedError,
    KeyboardInterrupt,
]


async def _execute_job_wrapped(*args, **kwargs):
    async with AsyncExitStack() as stack:
        connector = aiohttp.TCPConnector(
            limit=300,
            limit_per_host=50,
            keepalive_timeout=60,
            enable_cleanup_closed=True,
            use_dns_cache=True,
        )
        client_session = aiohttp.ClientSession(connector=connector, trust_env=True)
        session = await stack.enter_async_context(client_session)
        reporter = RemoteParallelMapReporter(**kwargs, session=session)
        execute_job_kwargs = dict(kwargs)
        execute_job_kwargs.pop("generator", None)
        await _execute_job(
            *args,
            **execute_job_kwargs,
            session=session,
            session_stack=stack,
            reporter=reporter,
        )


async def _execute_job(
    job_id: str,
    return_queue: Queue,
    function_: Callable,
    inputs: list,
    packages: dict,
    by_value_module_names: set,
    func_cpu: FuncCpu,
    func_ram: FuncRam,
    max_parallelism: int,
    background: bool,
    spinner: Union[bool, Spinner],
    terminal_cancel_event: Event,
    inputs_done_event: Event,
    start_time: float,
    udf_error_event: Event,
    failure_diagnostics: list[str],
    raise_errors: bool,
    grow: bool,
    image: Optional[str],
    func_gpu: Optional[FuncGpu],
    region: Optional[str],
    disk_gb: Optional[int],
    nested_call_context: dict,
    session: aiohttp.ClientSession,
    session_stack: AsyncExitStack,
    reporter: RemoteParallelMapReporter,
):
    # Resolve (and, only if nothing is already running, start) the cluster head
    # for this job. A head we start here is stopped when the job's context
    # unwinds; an env-pointed / already-running / deployed cluster is left
    # alone. Done before ClusterClient so its own URL lookup finds this head.
    from burla import (
        _acquire_head_for_job,
        _pin_cluster_url,
        _release_head_for_job,
        _unpin_cluster_url,
    )

    head = _acquire_head_for_job(for_background_job=background)
    # Pin it so nothing re-resolves mid-job: a lookup whose health probe times
    # out would otherwise start a replacement head and kill this one.
    _pin_cluster_url(head.url, head.supports_detach)

    def _release_cluster():
        _unpin_cluster_url()
        _release_head_for_job(head)

    session_stack.callback(_release_cluster)

    client = ClusterClient(session)

    if background:
        reporter.print_detach_mode_enabled_message()

    function_pkl = _pickle_function(function_, by_value_module_names)
    function_size_gb = len(function_pkl) / (1024**3)
    reporter.function_size_gb = function_size_gb
    if function_size_gb > 0.1:
        raise FunctionTooBig(function_.__name__)

    # Single round-trip: picks nodes from the server's in-memory cache,
    # grows the cluster if `grow=True` and capacity falls short, writes the
    # job doc, and returns the nodes + booting names. Replaces what used to
    # be three separate HTTP calls here.
    start_job_config = {
        "n_inputs": len(inputs),
        "func_cpu": func_cpu,
        "func_ram": func_ram,
        "max_parallelism": max_parallelism,
        "packages": packages,
        "user_python_version": f"3.{sys.version_info.minor}",
        "burla_client_version": __version__,
        "function_name": function_.__name__,
        "function_size_gb": function_size_gb,
        "started_at": start_time,
        "is_background_job": background,
        "raise_errors": raise_errors,
        "grow": grow,
        "image": image,
        "func_gpu": func_gpu,
        "region": region,
        "disk_gb": disk_gb,
        "parent_job_id": nested_call_context.get("parent_job_id"),
        "parent_run_id": nested_call_context.get("parent_run_id"),
        "parent_call_index": nested_call_context.get("parent_call_index"),
        "parent_call_depth": nested_call_context.get("parent_call_depth"),
    }
    # On 503 nodes_busy, show boot progress via the polling loop then try
    # once more. Any other known error surfaces as its domain exception
    # (VersionMismatch, NoCompatibleNodes, NoNodes, UnauthorizedError).
    for attempt in range(2):
        try:
            response = await client.start_job(job_id, start_job_config)
            break
        except NodesBusy:
            if attempt == 1:
                raise AllNodesBusy()
            await wait_for_nodes_to_be_ready(client=client, spinner=spinner)

    cluster_ca = response.get("cluster_ca")
    node_session = session
    if cluster_ca:
        node_ssl_context = ssl.create_default_context(cadata=cluster_ca)
        node_connector = aiohttp.TCPConnector(
            limit=300,
            limit_per_host=50,
            keepalive_timeout=60,
            enable_cleanup_closed=True,
            ssl=node_ssl_context,
        )
        node_session = await session_stack.enter_async_context(
            aiohttp.ClientSession(connector=node_connector, trust_env=True)
        )

    ready_nodes = [
        Node.from_ready(
            instance_name=node_data["instance_name"],
            host=_local_host_from(node_data["host"]),
            machine_type=node_data["machine_type"],
            target_parallelism=int(node_data["target_parallelism"]),
            session=node_session,
            client=client,
            spinner=spinner,
        )
        for node_data in response.get("ready_nodes", [])
    ]
    booting_nodes = [
        Node.from_booting(
            instance_name=node_data["instance_name"],
            target_parallelism=int(node_data["target_parallelism"]),
            session=node_session,
            client=client,
            spinner=spinner,
        )
        for node_data in response.get("booting_nodes", [])
    ]

    nodes = ready_nodes + booting_nodes
    if booting_nodes:
        reporter.set_booting_nodes_message(len(booting_nodes))
    elif not nodes:
        raise NoNodes("Cluster refused to boot required additional nodes ...")

    job_start_telemetry_task = create_task(reporter.log_job_start_telemetry(nodes))
    session_stack.callback(job_start_telemetry_task.cancel)
    reporter.set_uploading_function_message(nodes)

    n_inputs = len(inputs)
    n_ready_nodes = len(nodes) - len(booting_nodes)
    node_inputs = {node.instance_name: [] for node in nodes}
    if ready_nodes:
        input_destinations = []
        max_node_parallelism = max(node.target_parallelism for node in ready_nodes)
        for slot_index in range(max_node_parallelism):
            for node in ready_nodes:
                if slot_index < node.target_parallelism:
                    input_destinations.append(node_inputs[node.instance_name])
        for input_index, input_ in enumerate(inputs):
            destination = input_destinations[input_index % len(input_destinations)]
            destination.append((input_index, input_))
        for inputs_for_node in node_inputs.values():
            inputs_for_node.reverse()
        input_lists = list(node_inputs.values())
    else:
        shared_inputs = list(enumerate(inputs))
        shared_inputs.reverse()
        node_inputs = {node.instance_name: shared_inputs for node in nodes}
        input_lists = [shared_inputs]

    node_tasks = []
    first_chunk_barrier = asyncio.Barrier(n_ready_nodes) if n_ready_nodes else None
    for node in nodes:
        node_tasks.append(
            create_task(
                node.execute_job(
                    job_id=job_id,
                    background=background,
                    n_inputs=n_inputs,
                    packages=packages,
                    func_cpu=func_cpu,
                    func_ram=func_ram,
                    max_parallelism=max_parallelism,
                    start_time=start_time,
                    function_pkl=function_pkl,
                    udf_error_event=udf_error_event,
                    inputs_with_indicies=node_inputs[node.instance_name],
                    return_queue=return_queue,
                    nodes=nodes,
                    first_chunk_barrier=first_chunk_barrier,
                    raise_errors=raise_errors,
                )
            )
        )

    async def _discover_replacement_nodes():
        """Nodes can ask the head to boot replacements for workers they
        permanently lost to CPU/RAM pressure. Only this client can hand those
        new machines the job (it holds the pickled function), so poll the
        head for unknown nodes reserved for this job and fold them into the
        job exactly like a node that was booting at job start."""
        known_names = {n.instance_name for n in nodes}
        while True:
            await asyncio.sleep(3)
            try:
                job_nodes = await client.get_job_nodes(job_id)
            except Exception:
                continue  # head briefly unreachable; scaling just pauses
            for node_data in job_nodes:
                name = node_data["instance_name"]
                target = int(node_data.get("target_parallelism") or 0)
                if name in known_names:
                    continue
                known_names.add(name)
                if node_data.get("status") not in ("BOOTING", "READY") or target <= 0:
                    continue
                new_node = Node.from_booting(
                    instance_name=name,
                    target_parallelism=target,
                    session=node_session,
                    client=client,
                    spinner=spinner,
                )
                new_node.late_join = True
                nodes.append(new_node)
                new_node_inputs = []
                node_inputs[name] = new_node_inputs
                input_lists.append(new_node_inputs)
                # Appended in lockstep so the main loop's zip(node_tasks,
                # nodes) failure scan stays aligned.
                node_tasks.append(
                    create_task(
                        new_node.execute_job(
                            job_id=job_id,
                            background=background,
                            n_inputs=n_inputs,
                            packages=packages,
                            func_cpu=func_cpu,
                            func_ram=func_ram,
                            max_parallelism=max_parallelism,
                            start_time=start_time,
                            function_pkl=function_pkl,
                            udf_error_event=udf_error_event,
                            inputs_with_indicies=new_node_inputs,
                            return_queue=return_queue,
                            nodes=nodes,
                            first_chunk_barrier=None,
                            raise_errors=raise_errors,
                        )
                    )
                )

    discovery_task = create_task(_discover_replacement_nodes())
    session_stack.callback(discovery_task.cancel)
    try:
        ping_process = None
        pinged_hosts: tuple = ()

        def _cleanup_ping_process():
            if ping_process is not None:
                ping_process.kill()
                stderr_buffer = getattr(ping_process, "stderr_buffer", None)
                if stderr_buffer is not None:
                    stderr_buffer.close()

        session_stack.callback(_cleanup_ping_process)
        last_status_message_update_time = 0.0
        last_loop_at = time()
        total_result_count = sum(node.result_count for node in nodes)
        while total_result_count < n_inputs:
            await asyncio.sleep(0.05)
            last_loop_at = reset_silence_clocks_after_suspend(nodes, last_loop_at)

            if terminal_cancel_event.is_set():
                return

            booting_nodes_all_failed = booting_nodes and all(
                node.failed_to_boot for node in booting_nodes
            )
            no_node_started_work = all(
                node.state in ("FAILED", "REMOVED", "BOOTING") for node in nodes
            )
            if booting_nodes_all_failed and no_node_started_work:
                raise await _nodes_failed_to_boot_exception(booting_nodes)

            # A node removed before draining its pre-split input share (e.g.
            # a failed assignment) leaves those inputs client-side where
            # nothing would ever upload them, hanging the job at N-minus-its
            # -share results. Hand them to a node still on the job. The
            # identity check skips the shared-single-list layout, where a
            # removed node strands nothing.
            for node in nodes:
                if node.state != "REMOVED":
                    continue
                leftover = node_inputs.get(node.instance_name)
                if not leftover:
                    continue
                recipients = [
                    n
                    for n in nodes
                    if n.state in ("READY", "RUNNING")
                    and node_inputs.get(n.instance_name) is not leftover
                ]
                if not recipients:
                    continue
                node_inputs[recipients[0].instance_name].extend(leftover)
                leftover.clear()

            for task, node in zip(node_tasks, nodes):
                exception = task.exception() if task.done() else None
                if node.state == "FAILED":
                    exception = NodeDisconnected(node, await node._failure_message())
                if exception:
                    input_index = getattr(exception, "burla_input_index", None)
                    if input_index is not None:
                        failure_diagnostics.append(
                            f"Failed on input index {input_index}"
                        )
                    failure_diagnostics.append(node._diagnostic_summary())
                    lifecycle_exception, lifecycle_error, job_dict = (
                        await _job_lifecycle_exception(client, job_id)
                    )
                    if lifecycle_exception is not None:
                        raise lifecycle_exception
                    job_note = _job_diagnostic_summary(job_dict)
                    if job_note is not None:
                        failure_diagnostics.append(job_note)
                    if lifecycle_error is not None:
                        failure_diagnostics.append(
                            f"Also failed to read job lifecycle state: {lifecycle_error!r}"
                        )
                    raise exception

            current_time = time()
            if (current_time - last_status_message_update_time) > 0.05:
                if all([n.state == "BOOTING" for n in nodes]):
                    reporter.set_booting_nodes_message(len(nodes))
                elif any([n.installing_packages for n in nodes]):
                    installing_package = next(
                        (
                            n.currently_installing_package
                            for n in nodes
                            if n.currently_installing_package
                        ),
                        None,
                    )
                    reporter.set_installing_packages_message(installing_package)
                else:
                    total_parallelism = sum((n.current_parallelism for n in nodes))
                    booting_node_count = sum(n.state == "BOOTING" for n in nodes)
                    active_node_ram_gb = sum(
                        _machine_ram_gb(n.machine_type)
                        for n in nodes
                        if n.state in ("READY", "RUNNING")
                    )
                    ram_per_function_call_gb = None
                    if total_parallelism > 0:
                        ram_per_function_call_gb = (
                            active_node_ram_gb / total_parallelism
                        )
                    reporter.set_running_progress_message(
                        total_result_count,
                        total_parallelism,
                        booting_node_count,
                        ram_per_function_call_gb,
                    )
                last_status_message_update_time = current_time

            if all(not input_list for input_list in input_lists) and (
                not inputs_done_event.is_set()
            ):
                inputs_done_event.set()
                await client.patch_job(job_id, {"all_inputs_uploaded": True})
                if background:
                    reporter.print_inputs_done_message()

            # Respawn the ping subprocess whenever the set of ready hosts changes,
            # since it captures its host list at spawn time. Spawned the moment
            # there is anything to ping: nodes give the client 5s of silence
            # before calling it disconnected, and the subprocess needs a second
            # or two of that just to boot a python and import aiohttp.
            current_hosts = tuple(sorted(n.host for n in nodes if n.host))
            hosts_changed = current_hosts != pinged_hosts
            if current_hosts and hosts_changed:
                if ping_process is not None:
                    ping_process.kill()
                ping_process = await run_in_subprocess(
                    send_alive_pings,
                    list(current_hosts),
                    cluster_ca,
                )
                pinged_hosts = current_hosts

            if ping_process and ping_process.poll():
                stderr = _read_process_stderr(ping_process)
                raise Exception(f"Heartbeat process failed!\n{stderr}")

            total_result_count = sum(node.result_count for node in nodes)
            if (
                all([task.done() for task in node_tasks])
                and total_result_count < n_inputs
            ):
                summary = "\n".join([await n._stall_summary_line() for n in nodes])
                msg = (
                    f"Job ended before all results were received "
                    f"({total_result_count}/{n_inputs}).\n"
                    f"Final node states:\n{summary}\n"
                )
                raise JobStalled(msg)

        job_success_telemetry_task = create_task(
            reporter.log_job_success_telemetry(time() - start_time)
        )
        session_stack.callback(job_success_telemetry_task.cancel)
        # All results are already in hand; a head that's briefly unreachable
        # (e.g. mid-restart) must not turn this last handshake into a failure.
        for attempt in range(12):
            try:
                await client.patch_job(job_id, {"client_has_all_results": True})
                break
            except (TimeoutError, aiohttp.ClientError):
                if attempt == 11:
                    raise
                await asyncio.sleep(5)
    finally:
        [task.cancel() for task in node_tasks]


def remote_parallel_map(
    function_: Callable,
    inputs: list,
    func_cpu: FuncCpu = "dynamic",
    func_ram: FuncRam = "dynamic",
    func_gpu: Optional[FuncGpu] = None,
    image: Optional[str] = None,
    grow: bool = False,
    max_parallelism: Optional[int] = None,
    detach: bool = False,
    generator: bool = False,
    raise_errors: bool = True,
    spinner: bool = True,
    region: Optional[str] = None,
    disk_gb: Optional[int] = None,
):
    """
    Run a Python function on many remote computers in parallel.

    Run provided function_ on each item in inputs at the same time, each on a separate CPU.
    If more than inputs than there are cpu's are provided, inputs are queued and
    processed sequentially on each worker. Any exception raised by `function_`
    (including its stack trace) will be re-raised here on the client machine
    (unless `raise_errors=False`).

    Args:
        function_ (Callable):
            A Python function that accepts a single input argument. For example, calling
            `function_(inputs[0])` should not raise an exception.
        inputs (List[Any]):
            An iterable of objects that will be passed to `function_`.
            If the iterable contains tuples, they will be unpacked!
            Example: `inputs=[(1, 2)]` -> `function_(1, 2)`
        func_cpu (int | "dynamic", optional):
            The number of CPUs allocated for each instance of `function_`.
            Defaults to "dynamic": Burla starts with one parallel call per CPU,
            then gives each call more CPU by lowering parallelism on any node
            where calls are measurably delayed waiting for a core. Pass an
            integer to reserve a fixed number of CPUs per function call instead.
        func_ram (int | "dynamic", optional):
            The amount of RAM (in GB) allocated for each instance of `function_`.
            Defaults to "dynamic": Burla starts with as many parallel calls as the
            requested CPUs allow, then gives each call more RAM by lowering
            parallelism on any node where workers run out of memory. Pass an
            integer to reserve a fixed amount of RAM per function call instead.
        func_gpu (str, optional):
            Allocate one GPU per function call. One of: "T4" (AWS only),
            "A100" / "A100_40G", "A100_80G", "H100" / "H100_80G".
            Defaults to None (no GPU).
        image (str, optional):
            If provided, only nodes running this container image are eligible. When
            `grow=True` and no matching nodes are available, newly booted nodes will
            run this image. Defaults to None. When `grow=True` and `image` is None,
            defaults to the stock `python:X.Y` image matching your local Python
            version (e.g. `python:3.12`) so new nodes can run your pickled function.
        grow (bool, optional):
            If True, adds nodes to the cluster (grows) to complete the job as quickly
            as possible. Adds up to 2560 cpus. Defaults to False.
        max_parallelism (int, optional):
            The maximum number of `function_` instances allowed to be running at the same time.
            Defaults to the number of provided inputs. When left at the default, nodes may run
            more concurrent calls than vCPUs whenever CPU, memory, disk, and network all show
            headroom; setting a value keeps concurrency at or below it.
        detach (bool, optional):
            If True, job will continue running on cluster, when canceled locally.
            Requires a deployed cluster (`burla deploy`): a dashboard running
            locally on this machine cannot outlive it, so background jobs
            against one raise `DetachRequiresDeployedCluster`. Defaults to False.
        generator (bool, optional):
            If True, returns a generator that yields outputs as they are produced; otherwise,
            returns a list of outputs once all have been processed. Defaults to False.
        raise_errors (bool, optional):
            If False, an exception raised by `function_` no longer fails the job: the
            exception object is returned in the results in place of that call's return
            value (with its remote traceback and ``burla_input_index`` attached), its
            traceback is printed here, and the call still appears as failed in the
            dashboard. All other calls run to completion. Defaults to True.
        spinner (bool, optional):
            If set to False, disables the display of the status indicator/spinner. Defaults to True.
        region (str, optional):
            Cloud region to run this job in (e.g. "us-east-2"). Only idle nodes
            already in this region are eligible, and any nodes booted for this
            job are booted there. Defaults to None: idle nodes in any region are
            eligible, and new nodes boot in the region from the cluster settings
            page (which itself defaults to your cloud CLI's default region when
            the dashboard runs on your own machine).
        disk_gb (int, optional):
            Boot disk size in GB for any nodes booted for this job. Defaults to
            None: nodes use the disk size from the cluster settings page. Idle
            nodes are eligible regardless of their disk size.

    Returns:
        List[Any] or Generator[Any, None, None]:
            A list containing the objects returned by `function_` in no particular order.
            If `generator=True`, returns a generator that yields results as they are produced.

    Raises:
        Any exception raised by `function_` on a worker is re-raised here on the
        client, unless ``raise_errors=False`` (then it is returned in the results
        instead). The raised exception has ``exc.burla_input_index`` set to the
        index (in ``inputs``) of the item that triggered the failure, so you
        can identify which input broke without wrapping your UDF in try/except:

            try:
                results = remote_parallel_map(fn, inputs)
            except Exception as e:
                bad_input = inputs[e.burla_input_index]

    See Also:
        For more info see our overview: https://docs.burla.dev/overview
        or API-Reference: https://docs.burla.dev/api-reference
    """
    start_time = time()
    udf_error_event = Event()

    inputs = [(i,) if not isinstance(i, tuple) else i for i in inputs]
    if not inputs:
        return iter([]) if generator else []

    if grow and image is None:
        image = f"python:3.{sys.version_info.minor}"

    # TODO: rename internally
    background = detach

    # ------------------------------------------------
    # TODO: implement internally instead of wrapping:
    def wrapped_function_(args_tuple):
        return function_(*args_tuple)

    wrapped_function_.__name__ = function_.__name__

    # Environment replication: every distribution importable in this
    # interpreter is pinned exactly and installed on the workers, so lazy
    # imports buried inside libraries just work. Local/editable code that no
    # index can provide ships inside the pickled function instead.
    scan = scan_environment()
    packages = dict(scan.requirements)
    by_value_module_names = modules_to_pickle_by_value(scan)
    raise_on_call_time_local_imports(function_, scan, by_value_module_names)
    # ------------------------------------------------

    max_parallelism = max_parallelism if max_parallelism else len(inputs)
    uid = base64.urlsafe_b64encode(uuid4().bytes[:9]).decode()
    job_id = f"{function_.__name__}-{uid}"
    # Allocated at call time (not when the job thread runs) so the recorded
    # call order is the caller's program order.
    nested_call_context = _nested_call_context()

    return_queue = Queue()
    failure_diagnostics = []
    detached_and_canceled = []

    if spinner is True and not stdio_supports_spinner():
        spinner = False
    if spinner:
        spinner = yaspin(
            sigmap={}
        )  # <- .start will overwrite my handlers without sigmap={}
        spinner.start()
        spinner.text = (
            f"Preparing to call `{function_.__name__}` on {len(inputs)} inputs ..."
        )
    terminal_cancel_event = Event()
    inputs_done_event = Event()
    original_signal_handlers = install_signal_handlers(
        job_id, background, spinner, terminal_cancel_event, inputs_done_event
    )

    def execute_job():
        try:
            asyncio.run(
                _execute_job_wrapped(
                    job_id=job_id,
                    return_queue=return_queue,
                    function_=wrapped_function_,
                    inputs=inputs,
                    packages=packages,
                    by_value_module_names=by_value_module_names,
                    func_cpu=func_cpu,
                    func_ram=func_ram,
                    max_parallelism=max_parallelism,
                    background=background,
                    spinner=spinner,
                    terminal_cancel_event=terminal_cancel_event,
                    inputs_done_event=inputs_done_event,
                    start_time=start_time,
                    generator=generator,
                    udf_error_event=udf_error_event,
                    failure_diagnostics=failure_diagnostics,
                    raise_errors=raise_errors,
                    grow=grow,
                    image=image,
                    func_gpu=func_gpu,
                    region=region,
                    disk_gb=disk_gb,
                    nested_call_context=nested_call_context,
                )
            )
        except BaseException:
            execute_job.exc_info = sys.exc_info()

    # Started here rather than on first iteration of the generator below, so a
    # caller that holds the generator without consuming it still runs its job.
    job_thread = Thread(target=execute_job, daemon=True)
    job_thread.start()

    def _handle_failure(e: BaseException):
        if spinner:
            spinner.stop()

        # Best-effort: record real failures on the job doc via main_service.
        # Lifecycle cancellations already wrote their terminal status.
        lifecycle_exception = isinstance(
            e, (ClusterRestarted, ClusterShutdown, JobCanceled)
        )
        if not (
            isinstance(e, MainServiceTimeout) or background or lifecycle_exception
        ):
            ClusterClient.patch_job_sync(
                job_id,
                updates={"status": "FAILED"},
                append_fail_reason=f"client exception: {e}",
            )

        # UDF failures are informational, but their traceback and diagnostics
        # still belong in telemetry so support can investigate them.
        chill_exception = udf_error_event.is_set() or any(
            [isinstance(e, e_type) for e_type in EXEC_TYPES_TO_NOT_ALERT]
        )

        exc_type, exc_value, exc_traceback = sys.exc_info()
        tb_details = traceback.format_exception(exc_type, exc_value, exc_traceback)
        traceback_str = "".join(tb_details)

        try:
            log_job_failure_telemetry(
                job_id=job_id,
                exception=e,
                traceback_str=traceback_str,
                chill_exception=chill_exception,
                diagnostics=failure_diagnostics,
            )
        except:
            pass

    def _output_generator():
        try:
            n_results = 0
            while n_results != len(inputs):
                try:
                    output = return_queue.get(timeout=0.1)
                except Empty:
                    # Only stop waiting once the job itself is done: it
                    # ended early, and the checks below say why.
                    if job_thread.is_alive():
                        continue
                    break
                yield output
                n_results += 1

            job_thread.join()

            if hasattr(execute_job, "exc_info"):
                raise execute_job.exc_info[1].with_traceback(
                    execute_job.exc_info[2]
                )

            if terminal_cancel_event.is_set():
                if background and inputs_done_event.is_set():
                    detached_and_canceled.append(True)
                    return
                if background:
                    message = "\n\nBackground job canceled before all inputs finished uploading!"
                    message += '\nPlease wait until the message "Done uploading inputs!" '
                    message += "appears before canceling.\n\n-"
                    raise JobCanceled(message)
                raise JobCanceled("Job canceled by user.")

            if spinner:
                spinner.text = (
                    f"Done! {len(inputs)} `{function_.__name__}` calls completed."
                )
                spinner.ok("OK")
        except BaseException as e:
            _handle_failure(e)
            raise
        finally:
            # This call has now returned (or raised) in the caller's program
            # order: later calls in the same run start one depth deeper.
            _mark_nested_call_returned(nested_call_context)
            restore_signal_handlers(original_signal_handlers)

    outputs = _output_generator()
    if generator:
        return outputs
    outputs = list(outputs)
    return None if detached_and_canceled else outputs
