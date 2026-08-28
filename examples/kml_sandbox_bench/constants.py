WORKLOAD_CREATE_BASELINE = "create-baseline"
WORKLOAD_BURST_CREATE = "burst-create"
WORKLOAD_CREATE_UNDER_OCCUPANCY = "create-under-occupancy"
WORKLOAD_ACTIVE_SCALING = "active-scaling"
WORKLOAD_MIXED_INTERFERENCE = "mixed-interference"

WORKLOADS = (
    WORKLOAD_CREATE_BASELINE,
    WORKLOAD_BURST_CREATE,
    WORKLOAD_CREATE_UNDER_OCCUPANCY,
    WORKLOAD_ACTIVE_SCALING,
    WORKLOAD_MIXED_INTERFERENCE,
)

ONE_SHOT_WORKLOADS = {
    WORKLOAD_CREATE_BASELINE,
    WORKLOAD_BURST_CREATE,
    WORKLOAD_CREATE_UNDER_OCCUPANCY,
}

RESOURCE_LIMIT: dict[str, object] = {
    "cpu_request": "4",
    "cpu_limit": "4",
    "mem_request": "8Gi",
    "mem_limit": "8Gi",
    "disk_request": "10Gi",
    "disk_limit": "10Gi",
    "use_gpu": "",
    "gpu_num": 0,
}
