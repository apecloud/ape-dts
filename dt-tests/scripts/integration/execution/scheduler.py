"""Schedule suites within a runner, reserving host ports through Compose cleanup."""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

from integration.config import ConfigError
from integration.config.cluster import cluster_ports
from integration.config.topology import resolve_suite
from integration.reporting import suite_log


def host_ports(entry, topologies):
    resolved = resolve_suite(entry.config, topologies)
    ports = set()
    for name, (_, spec) in resolved.clusters.items():
        _, numbers = cluster_ports(name, spec)
        ports.update(numbers)
    return ports


def schedule(jobs, limit, topologies, execute):
    if limit == 1 or len(jobs) == 1:
        for job in jobs:
            execute(*job)
        return

    pending = []
    for entry, result in jobs:
        try:
            ports = host_ports(entry, topologies)
        except ConfigError:
            # Let normal suite preparation report invalid configurations.
            ports = set()
        pending.append((entry, result, ports))

    running = {}
    with suite_log.parallel_output(), ThreadPoolExecutor(max_workers=limit) as pool:
        while pending or running:
            reserved = set().union(*running.values())
            for job in pending.copy():
                if len(running) >= limit:
                    break
                entry, result, ports = job
                if reserved.isdisjoint(ports):
                    pending.remove(job)
                    reserved.update(ports)
                    running[pool.submit(execute, entry, result)] = ports

            finished, _ = wait(running, return_when=FIRST_COMPLETED)
            for future in finished:
                del running[future]
                # A fatal error stops admission. The pool waits for active suites to clean up.
                future.result()
