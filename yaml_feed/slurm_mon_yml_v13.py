#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Slurm cluster statistics collector.

Compatible with:
    Python 3.6+
    Python 3.13+

Requires:
    PyYAML


============================================================
SLURM COMMAND PATHS
============================================================

All Slurm commands use absolute paths.
"""

from __future__ import print_function

import argparse
import datetime
import re
import subprocess
import sys
import time

from collections import OrderedDict

import yaml


# ============================================================
# Absolute Slurm command paths
# ============================================================

SLURM_SCONTROL = (
    "/cm/shared/apps/slurm/current/bin/scontrol"
)

SLURM_SQUEUE = (
    "/cm/shared/apps/slurm/current/bin/squeue"
)

SLURM_SACCT = (
    "/cm/shared/apps/slurm/current/bin/sacct"
)

SLURM_SINFO = (
    "/cm/shared/apps/slurm/current/bin/sinfo"
)

DEFAULT_CONFIG = "partition_metadata.yml"
HISTORY_DAYS = 7

# Cluster-wide default for the is_phi YAML field.
# Set True for a PHI cluster; per-partition metadata can override this value.
DEFAULT_IS_PHI = True


# ============================================================
# High-memory threshold
# ============================================================

HIGH_MEMORY_THRESHOLD_GB = 800

HIGH_MEMORY_THRESHOLD_MB = (
    HIGH_MEMORY_THRESHOLD_GB * 1024
)


# ============================================================
# Slurm node states considered unavailable
# ============================================================

DOWN_STATES = set([
    "down",
    "drain",
    "drained",
    "draining",
    "fail",
    "failing",
    "future",
    "maint",
    "perfctrs",
    #"planned",
    "power_down",
    "power_up",
    #"reserved",
    "unknown"
])

DOWN_STATES_STRICT = set([
    "down",
    "fail",
    "failing",
    "future",
    "maint",
    "perfctrs",
    "power_down",
    "power_up",
    "unknown"
])

# ============================================================
# YAML support
# ============================================================

def represent_ordered_dict(dumper, data):

    return dumper.represent_dict(
        data.items()
    )


yaml.add_representer(
    OrderedDict,
    represent_ordered_dict,
    Dumper=yaml.SafeDumper
)



# ============================================================
# Run command
# ============================================================

def run_command(command):
    """
    Run a command and return stdout.

    Raises RuntimeError on failure.
    """

    try:

        process = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True
        )

        stdout, stderr = process.communicate()

    except OSError as exc:

        raise RuntimeError(
            "Unable to execute {}: {}".format(
                command[0],
                exc
            )
        )

    if process.returncode != 0:

        raise RuntimeError(
            "Command failed: {}\n{}".format(
                " ".join(command),
                stderr.strip()
            )
        )

    return stdout.strip()


# ============================================================
# Basic helpers
# ============================================================

def parse_number(value):
    """
    Extract the first integer.

    Examples:

        123
        123G
        123/456
    """

    if not value:
        return 0

    match = re.match(
        r"^\s*(\d+)",
        value
    )

    if match:

        return int(
            match.group(1)
        )

    return 0


def count_lines(output):
    """
    Count non-empty lines.
    """

    if not output:
        return 0

    return sum(
        1
        for line in output.splitlines()
        if line.strip()
    )


def normalize_gpu_type(gpu_type):
    """
    Normalize GPU type names.

    Examples:

        A100       -> a100
        H200       -> h200
        RTX6000    -> rtx6000
    """

    if not gpu_type:

        return "generic"

    if gpu_type == (
        "nvidia_rtx_pro_6000_blackwell"
    ):

        gpu_type = "6000"

    return gpu_type.strip().lower()


# ============================================================
# Parse scontrol key=value record
# ============================================================

def parse_key_value_record(record):
    """
    Parse one line from:

        scontrol show node -o
    """

    result = {}

    if not record:
        return result

    for item in record.split():

        if "=" not in item:
            continue

        key, value = item.split(
            "=",
            1
        )

        result[key] = value

    return result


# ============================================================
# Compute node filter
# ============================================================

def is_compute_node(node):
    """
    Determine whether a node is a compute node.

    A valid Partitions= field identifies compute nodes.
    """

    partitions = node.get(
        "Partitions",
        ""
    )

    if not partitions:
        return False

    partitions = partitions.strip()

    if partitions in (
        "",
        "(null)",
        "N/A",
        "None",
        "none",
        "-"
    ):

        return False

    return True


# ============================================================
# Parse GPU GRES
# ============================================================

def parse_gpu_gres(gres):
    """
    Parse GPU information from Gres or GresUsed.

    Examples:

        gpu:8
        gpu:a100:8
        gpu:h200:8
        gpu:rtx6000:4
        gpu:a100:4,gpu:h200:4
    """

    result = OrderedDict()

    if not gres:
        return result

    gres = gres.strip()

    if gres in (
        "",
        "(null)",
        "N/A",
        "None",
        "none",
        "-"
    ):

        return result

    for item in gres.split(","):

        item = item.strip()

        if not item:
            continue

        item = item.split(
            "(",
            1
        )[0]

        fields = item.split(":")

        # ----------------------------------------------------
        # gpu:8
        # ----------------------------------------------------

        if len(fields) == 2:

            if fields[0].lower() != "gpu":
                continue

            try:

                count = int(
                    fields[1]
                )

            except ValueError:

                continue

            if count > 0:

                result["generic"] = (
                    result.get(
                        "generic",
                        0
                    )
                    + count
                )

            continue

        # ----------------------------------------------------
        # gpu:a100:8
        # gpu:h200:8
        # ----------------------------------------------------

        if len(fields) >= 3:

            if fields[0].lower() != "gpu":
                continue

            gpu_type = normalize_gpu_type(
                fields[1]
            )

            try:

                count = int(
                    fields[2]
                )

            except ValueError:

                continue

            if count <= 0:
                continue

            result[gpu_type] = (
                result.get(
                    gpu_type,
                    0
                )
                + count
            )

    return result


# ============================================================
# GPU node test
# ============================================================

def is_gpu_node(gres):

    return bool(
        parse_gpu_gres(
            gres
        )
    )


# ============================================================
# Parse Slurm memory value
# ============================================================

def parse_slurm_real_memory(value):
    """
    Parse Slurm RealMemory.

    Slurm normally reports RealMemory in MB when there
    is no suffix.

    Examples:

        1024000       -> 1024000 MB
        1000G         -> 1024000 MB
        1T            -> 1048576 MB
    """

    if not value:
        return 0

    value = str(value).strip()

    if not value:
        return 0

    if re.match(
        r"^\d+$",
        value
    ):

        return int(value)

    match = re.match(
        r"^(\d+(?:\.\d+)?)([KMGTP])(?:B)?$",
        value,
        re.IGNORECASE
    )

    if not match:
        return 0

    number = float(
        match.group(1)
    )

    unit = match.group(2).upper()

    multipliers = {
        "K": 1.0 / 1024.0,
        "M": 1,
        "G": 1024,
        "T": 1024 * 1024,
        "P": 1024 * 1024 * 1024
    }

    return int(
        number * multipliers[unit]
    )


# ============================================================
# Format memory
# ============================================================

def format_memory_gb(memory_mb):

    return round(
        float(memory_mb) / 1024.0,
        2
    )


# ============================================================
# Human-readable wait time
# ============================================================

def format_duration(seconds):
    """
    Format wait time using the largest suitable unit.

    Examples:

        3.1 days
        2.0 hours
        0.1 hours
        45.0 minutes
        12.0 seconds
    """

    if seconds <= 0:

        return "0.0 seconds"

    if seconds >= 86400:

        return "{:.1f} days".format(
            float(seconds) / 86400.0
        )

    if seconds >= 3600:

        return "{:.1f} hours".format(
            float(seconds) / 3600.0
        )

    if seconds >= 60:

        return "{:.1f} minutes".format(
            float(seconds) / 60.0
        )

    return "{:.1f} seconds".format(
        float(seconds)
    )


# ============================================================
# Parse Slurm datetime
# ============================================================

def parse_slurm_datetime(value):
    """
    Parse squeue %V submission time.

    Expected:

        YYYY-MM-DDTHH:MM:SS
    """

    if not value:
        return 0

    value = value.strip()

    formats = [
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M"
    ]

    for fmt in formats:

        try:

            dt = datetime.datetime.strptime(
                value,
                fmt
            )

            return time.mktime(
                dt.timetuple()
            )

        except ValueError:

            continue

    return 0


# ============================================================
# Parse memory allocation from TRES
# ============================================================

def parse_memory_from_tres(value):
    """
    Extract memory allocation from AllocTRES.

    Examples:

        cpu=4,mem=256G,node=1
        cpu=8,mem=102400M
        mem=512G
        mem=1048576K

    Returns MB.
    """

    if not value:
        return 0

    match = re.search(
        r"(?:^|,)mem=([^,]+)",
        value
    )

    if not match:
        return 0

    return parse_slurm_real_memory(
        match.group(1)
    )


# ============================================================
# PART 2 OF 5
#
# GPU allocation
# Node discovery
# ============================================================


# ============================================================
# Parse GPU information from TRES
# ============================================================

def parse_gpu_tres(value):

    result = OrderedDict()

    if not value:
        return result

    value = value.strip()

    if not value:
        return result

    typed_pattern = re.compile(
        r"(?:gres/)?gpu:([^:=,]+)=(\d+)"
    )

    for match in typed_pattern.finditer(
        value
    ):

        gpu_type = normalize_gpu_type(
            match.group(1)
        )

        count = int(
            match.group(2)
        )

        if count <= 0:
            continue

        result[gpu_type] = (
            result.get(
                gpu_type,
                0
            )
            + count
        )

    if result:
        return result

    generic_match = re.search(
        r"(?:gres/)?gpu=(\d+)",
        value
    )

    if generic_match:

        count = int(
            generic_match.group(1)
        )

        if count > 0:

            result["generic"] = count

    return result


# ============================================================
# Resolve GPU allocation
# ============================================================

def resolve_gpu_allocation(
    total_gpu_info,
    allocated_gpu_info
):

    if not allocated_gpu_info:
        return {}

    result = OrderedDict()

    configured_types = [
        gpu_type
        for gpu_type in total_gpu_info
        if gpu_type != "generic"
    ]

    for gpu_type, count in (
        allocated_gpu_info.items()
    ):

        if count <= 0:
            continue

        if gpu_type != "generic":

            result[gpu_type] = (
                result.get(
                    gpu_type,
                    0
                )
                + count
            )

            continue

        if len(configured_types) == 1:

            real_gpu_type = (
                configured_types[0]
            )

            result[real_gpu_type] = (
                result.get(
                    real_gpu_type,
                    0
                )
                + count
            )

        else:

            result["generic"] = (
                result.get(
                    "generic",
                    0
                )
                + count
            )

    return result


# ============================================================
# Get compute nodes
# ============================================================

def get_node_info():

    output = run_command([
        SLURM_SCONTROL,
        "show",
        "node",
        "-o"
    ])

    nodes = []

    if not output:
        return nodes

    for line in output.splitlines():

        line = line.strip()

        if not line:
            continue

        record = parse_key_value_record(
            line
        )

        if not record:
            continue

        node_name = record.get(
            "NodeName"
        )

        if not node_name:
            continue

        if not is_compute_node(
            record
        ):
            continue

        nodes.append(
            record
        )

    return nodes


# ============================================================
# Node and CPU statistics
# ============================================================

def get_node_stats(nodes):

    stats = OrderedDict()

    stats["nodes"] = OrderedDict()

    stats["nodes"]["total"] = 0
    stats["nodes"]["idle"] = 0
    stats["nodes"]["allocated"] = 0
    stats["nodes"]["down"] = 0
    stats["nodes"]["available"] = 0

    stats["cpu"] = OrderedDict()

    stats["cpu"]["total"] = 0
    stats["cpu"]["allocated"] = 0
    stats["cpu"]["idle"] = 0
    stats["cpu"]["down"] = 0

    for node in nodes:

        stats["nodes"]["total"] += 1

        state = node.get(
            "State",
            ""
        ).lower()

        state_tokens = set(
            token.strip().lower()
            for token in state.split("+")
        )

        is_down = bool(
            state_tokens.intersection(
                DOWN_STATES
            )
        )

        # ----------------------------------------------------
        # Down takes priority.
        # ----------------------------------------------------

        if is_down:

            stats["nodes"]["down"] += 1

        elif (
            "allocated" in state_tokens
            or
            "alloc" in state_tokens
            or
            "mixed" in state_tokens
        ):

            stats["nodes"]["allocated"] += 1

        elif "idle" in state_tokens:

            stats["nodes"]["idle"] += 1

        if not is_down:

            stats["nodes"]["available"] += 1

        cpu_total = parse_number(
            node.get(
                "CPUTot",
                "0"
            )
        )

        cpu_allocated = parse_number(
            node.get(
                "CPUAlloc",
                "0"
            )
        )

        stats["cpu"]["total"] += (
            cpu_total
        )

        stats["cpu"]["allocated"] += (
            cpu_allocated
        )

        if is_down:

            stats["cpu"]["down"] += (
                cpu_total
            )

    stats["cpu"]["idle"] = max(
        0,
        stats["cpu"]["total"]
        -
        stats["cpu"]["allocated"]
    )

    return stats


# ============================================================
# Detailed node-state statistics
# ============================================================

def get_node_state_stats(nodes):

    stats = OrderedDict()

    stats["total"] = 0
    stats["idle"] = 0
    stats["mixed"] = 0
    stats["allocated"] = 0
    stats["draining"] = 0
    stats["planned"] = 0
    stats["reserved"] = 0
    stats["down"] = 0

    for node in nodes:

        stats["total"] += 1

        state = node.get(
            "State",
            ""
        ).lower()

        state_tokens = set(
            token.strip().lower()
            for token in state.split("+")
        )

        is_down = bool(
            state_tokens.intersection(
                DOWN_STATES_STRICT #DOWN_STATES
            )
        )

        # ----------------------------------------------------
        # Down has highest priority.
        # ----------------------------------------------------
        if is_down:

            stats["down"] += 1

        elif "planned" in state_tokens:

            stats["planned"] += 1

        elif "reserved" in state_tokens:

            stats["reserved"] += 1

        elif (
            "drain" in state_tokens
            or
            "draining" in state_tokens
            or
            "drained" in state_tokens
        ):

            stats["draining"] += 1

        elif "mixed" in state_tokens:

            stats["mixed"] += 1

        elif (
            "allocated" in state_tokens
            or
            "alloc" in state_tokens
        ):

            stats["allocated"] += 1

        elif "idle" in state_tokens:

            stats["idle"] += 1


    return stats


# ============================================================
# PART 3 OF 5
#
# GPU statistics
# ============================================================


def get_gpu_stats(nodes):
    """
    Calculate GPU statistics.

    GPU total:
        Gres=

    GPU allocation:
        GresUsed=

    Fallback:
        AllocTRES=

    Generic GPU allocation is resolved from the GPU type
    configured on the same node.
    """

    gpu = OrderedDict()

    gpu["total"] = 0
    gpu["allocated"] = 0
    gpu["idle"] = 0
    gpu["down"] = 0

    gpu["types"] = OrderedDict()

    for node in nodes:

        node_name = node.get(
            "NodeName",
            "unknown"
        )

        state = node.get(
            "State",
            ""
        ).lower()

        state_tokens = set(
            token.strip().lower()
            for token in state.split("+")
        )

        is_down = bool(
            state_tokens.intersection(
                DOWN_STATES
            )
        )

        gres = node.get(
            "Gres",
            ""
        )

        if not is_gpu_node(
            gres
        ):
            continue

        # ----------------------------------------------------
        # Total GPUs.
        # ----------------------------------------------------

        total_gpu_info = parse_gpu_gres(
            gres
        )

        # ----------------------------------------------------
        # Preferred allocation:
        #
        # GresUsed=
        # ----------------------------------------------------

        allocated_gpu_info = parse_gpu_gres(
            node.get(
                "GresUsed",
                ""
            )
        )

        # ----------------------------------------------------
        # Fallback:
        #
        # AllocTRES=
        # ----------------------------------------------------

        if not allocated_gpu_info:

            allocated_gpu_info = parse_gpu_tres(
                node.get(
                    "AllocTRES",
                    ""
                )
            )

        # ----------------------------------------------------
        # Resolve generic allocation.
        # ----------------------------------------------------

        allocated_gpu_info = (
            resolve_gpu_allocation(
                total_gpu_info,
                allocated_gpu_info
            )
        )

        # ====================================================
        # GPU totals.
        # ====================================================

        for gpu_type, count in (
            total_gpu_info.items()
        ):

            gpu_type = normalize_gpu_type(
                gpu_type
            )

            if gpu_type not in gpu["types"]:

                gpu["types"][gpu_type] = (
                    OrderedDict()
                )

                gpu["types"][gpu_type]["total"] = 0
                gpu["types"][gpu_type]["allocated"] = 0
                gpu["types"][gpu_type]["idle"] = 0
                gpu["types"][gpu_type]["down"] = 0

            gpu["types"][gpu_type]["total"] += (
                count
            )

            gpu["total"] += count

            if is_down:

                gpu["types"][gpu_type]["down"] += (
                    count
                )

                gpu["down"] += count

        # ====================================================
        # GPU allocations.
        # ====================================================

        for gpu_type, count in (
            allocated_gpu_info.items()
        ):

            gpu_type = normalize_gpu_type(
                gpu_type
            )

            if gpu_type not in gpu["types"]:

                gpu["types"][gpu_type] = (
                    OrderedDict()
                )

                gpu["types"][gpu_type]["total"] = 0
                gpu["types"][gpu_type]["allocated"] = 0
                gpu["types"][gpu_type]["idle"] = 0
                gpu["types"][gpu_type]["down"] = 0

            gpu["types"][gpu_type]["allocated"] += (
                count
            )

            gpu["allocated"] += count

        # ====================================================
        # Sanity check.
        # ====================================================

        total_node_gpus = sum(
            total_gpu_info.values()
        )

        allocated_node_gpus = sum(
            allocated_gpu_info.values()
        )

        if allocated_node_gpus > total_node_gpus:

            sys.stderr.write(
                "WARNING: node {} reports {} allocated "
                "GPUs but only {} total GPUs\n".format(
                    node_name,
                    allocated_node_gpus,
                    total_node_gpus
                )
            )

    # ========================================================
    # GPU idle per type.
    # ========================================================

    for gpu_type in gpu["types"]:

        data = gpu["types"][gpu_type]

        data["idle"] = max(
            0,
            data["total"]
            -
            data["allocated"]
        )

    # ========================================================
    # Overall GPU idle.
    # ========================================================

    gpu["idle"] = max(
        0,
        gpu["total"]
        -
        gpu["allocated"]
    )

    return gpu


# ============================================================
# PART 4 OF 5
#
# High-memory node statistics
# Partition/job statistics
# ============================================================


# ============================================================
# High-memory configuration
# ============================================================

HIGH_MEMORY_THRESHOLD_GB = 800

HIGH_MEMORY_THRESHOLD_MB = (
    HIGH_MEMORY_THRESHOLD_GB * 1024
)


# ============================================================
# Parse Slurm RealMemory
# ============================================================

def parse_slurm_real_memory(value):
    """
    Parse Slurm RealMemory.

    Slurm normally reports RealMemory in MB when no
    suffix is present.

    Examples:

        1024000       -> 1024000 MB
        1024000M      -> 1024000 MB
        1000G         -> 1024000 MB
        1T            -> 1048576 MB
    """

    if not value:
        return 0

    value = str(value).strip()

    if not value:
        return 0

    # --------------------------------------------------------
    # No suffix = MB.
    # --------------------------------------------------------

    if re.match(
        r"^\d+$",
        value
    ):

        return int(value)

    # --------------------------------------------------------
    # Explicit suffix.
    # --------------------------------------------------------

    match = re.match(
        r"^(\d+(?:\.\d+)?)([KMGTP])(?:B)?$",
        value,
        re.IGNORECASE
    )

    if not match:
        return 0

    number = float(
        match.group(1)
    )

    unit = match.group(2).upper()

    multipliers = {
        "K": 1.0 / 1024.0,
        "M": 1,
        "G": 1024,
        "T": 1024 * 1024,
        "P": 1024 * 1024 * 1024
    }

    return int(
        number * multipliers[unit]
    )


# ============================================================
# Parse memory allocation from AllocTRES
# ============================================================

def parse_memory_from_tres(value):
    """
    Extract allocated memory from AllocTRES.

    Examples:

        cpu=32,mem=500G
        cpu=64,mem=256000M
        cpu=16,gres/gpu=4,mem=128G

    Returns memory in MB.
    """

    if not value:
        return 0

    # --------------------------------------------------------
    # Find mem= value.
    # --------------------------------------------------------

    match = re.search(
        r"(?:^|,)mem=([^,]+)",
        value
    )

    if not match:
        return 0

    memory_value = (
        match.group(1).strip()
    )

    if not memory_value:
        return 0

    # --------------------------------------------------------
    # Parse memory with suffix.
    # --------------------------------------------------------

    return parse_slurm_real_memory(
        memory_value
    )


# ============================================================
# Format memory as GB
# ============================================================

def format_memory_gb(memory_mb):
    """
    Convert MB to GB.
    """

    return round(
        float(memory_mb) / 1024.0,
        2
    )


# ============================================================
# High-memory node statistics
# ============================================================

def get_high_memory_stats(nodes):
    """
    Calculate memory utilization for nodes with more than
    800 GB RAM.

    Physical memory:

        RealMemory=

    Allocated memory:

        AllocTRES=...mem=...

    Fallback:

        MemAlloc=

    Only nodes with:

        RealMemory > 800 GB

    are included.
    """

    stats = OrderedDict()

    stats["threshold_gb"] = (
        HIGH_MEMORY_THRESHOLD_GB
    )

    stats["nodes"] = OrderedDict()

    stats["nodes"]["total"] = 0
    stats["nodes"]["idle"] = 0
    stats["nodes"]["allocated"] = 0
    stats["nodes"]["mixed"] = 0
    stats["nodes"]["down"] = 0

    stats["memory"] = OrderedDict()

    stats["memory"]["total_gb"] = 0
    stats["memory"]["allocated_gb"] = 0
    stats["memory"]["idle_gb"] = 0
    stats["memory"]["down_gb"] = 0

    stats["nodes_detail"] = []

    # ========================================================
    # Process nodes.
    # ========================================================

    for node in nodes:

        real_memory_mb = (
            parse_slurm_real_memory(
                node.get(
                    "RealMemory",
                    "0"
                )
            )
        )

        # ----------------------------------------------------
        # Only nodes > 800 GB.
        # ----------------------------------------------------

        if real_memory_mb <= (
            HIGH_MEMORY_THRESHOLD_MB
        ):
            continue

        node_name = node.get(
            "NodeName",
            "unknown"
        )

        state = node.get(
            "State",
            ""
        ).lower()

        state_tokens = set(
            token.strip().lower()
            for token in state.split("+")
        )

        is_down = bool(
            state_tokens.intersection(
                DOWN_STATES
            )
        )

        # ----------------------------------------------------
        # Determine node state.
        # ----------------------------------------------------

        if is_down:

            node_state = "down"

        elif "mixed" in state_tokens:

            node_state = "mixed"

        elif (
            "allocated" in state_tokens
            or
            "alloc" in state_tokens
        ):

            node_state = "allocated"

        elif "idle" in state_tokens:

            node_state = "idle"

        else:

            node_state = "other"

        # ====================================================
        # Memory allocation.
        # ====================================================

        allocated_mb = (
            parse_memory_from_tres(
                node.get(
                    "AllocTRES",
                    ""
                )
            )
        )

        # ----------------------------------------------------
        # Fallback to MemAlloc.
        # ----------------------------------------------------

        if allocated_mb == 0:

            allocated_mb = (
                parse_slurm_real_memory(
                    node.get(
                        "MemAlloc",
                        "0"
                    )
                )
            )

        # ----------------------------------------------------
        # Do not allow allocation > physical memory.
        # ----------------------------------------------------

        allocated_mb = min(
            allocated_mb,
            real_memory_mb
        )

        idle_mb = max(
            0,
            real_memory_mb
            -
            allocated_mb
        )

        # ====================================================
        # Node totals.
        # ====================================================

        stats["nodes"]["total"] += 1

        if is_down:

            stats["nodes"]["down"] += 1

        elif node_state == "idle":

            stats["nodes"]["idle"] += 1

        elif node_state == "allocated":

            stats["nodes"]["allocated"] += 1

        elif node_state == "mixed":

            stats["nodes"]["mixed"] += 1

        # ====================================================
        # Memory totals.
        # ====================================================

        stats["memory"]["total_gb"] += (
            format_memory_gb(
                real_memory_mb
            )
        )

        stats["memory"]["allocated_gb"] += (
            format_memory_gb(
                allocated_mb
            )
        )

        if is_down:

            stats["memory"]["down_gb"] += (
                format_memory_gb(
                    real_memory_mb
                )
            )

        # ====================================================
        # Node detail.
        # ====================================================

        node_detail = OrderedDict()

        node_detail["node"] = node_name
        node_detail["state"] = node_state

        node_detail["memory_gb"] = (
            format_memory_gb(
                real_memory_mb
            )
        )

        node_detail["allocated_gb"] = (
            format_memory_gb(
                allocated_mb
            )
        )

        node_detail["idle_gb"] = (
            format_memory_gb(
                idle_mb
            )
        )

        if real_memory_mb > 0:

            node_detail[
                "utilization_percent"
            ] = round(
                (
                    float(allocated_mb)
                    /
                    float(real_memory_mb)
                )
                * 100.0,
                4
            )

        else:

            node_detail[
                "utilization_percent"
            ] = 0

        stats["nodes_detail"].append(
            node_detail
        )

    # ========================================================
    # Overall idle memory.
    # ========================================================

    stats["memory"]["idle_gb"] = max(
        0,
        round(
            stats["memory"]["total_gb"]
            -
            stats["memory"]["allocated_gb"]
            -
            stats["memory"]["down_gb"],
            2
        )
    )

    # --------------------------------------------------------
    # Round totals.
    # --------------------------------------------------------

    stats["memory"]["total_gb"] = round(
        stats["memory"]["total_gb"],
        2
    )

    stats["memory"]["allocated_gb"] = round(
        stats["memory"]["allocated_gb"],
        2
    )

    stats["memory"]["idle_gb"] = round(
        stats["memory"]["idle_gb"],
        2
    )

    stats["memory"]["down_gb"] = round(
        stats["memory"]["down_gb"],
        2
    )

    # --------------------------------------------------------
    # Overall memory utilization.
    # --------------------------------------------------------

    if stats["memory"]["total_gb"] > 0:

        stats["memory"]["utilization_percent"] = round(
            (
                float(
                    stats["memory"]["allocated_gb"]
                )
                /
                float(
                    stats["memory"]["total_gb"]
                )
            )
            * 100.0,
            2
        )

    else:

        stats["memory"]["utilization_percent"] = 0

    return stats


# ============================================================
# Parse Slurm submission time
# ============================================================

def parse_slurm_datetime(value):
    """
    Parse Slurm squeue %V submission time.

    Expected format:

        YYYY-MM-DDTHH:MM:SS

    Returns Unix timestamp.
    """

    if not value:
        return 0

    value = value.strip()

    formats = [
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M"
    ]

    for fmt in formats:

        try:

            dt = datetime.datetime.strptime(
                value,
                fmt
            )

            return time.mktime(
                dt.timetuple()
            )

        except ValueError:

            continue

    return 0


# ============================================================
# Format pending wait time
# ============================================================

def format_duration(seconds):
    """
    Format wait time using the largest useful unit.

    Examples:

        3.1 days
        2.0 hours
        0.1 hours
        45.0 minutes
        12.0 seconds
    """

    if seconds <= 0:
        return "0.0 seconds"

    if seconds >= 86400:

        return "{:.1f} days".format(
            float(seconds) / 86400.0
        )

    if seconds >= 3600:

        return "{:.1f} hours".format(
            float(seconds) / 3600.0
        )

    if seconds >= 60:

        return "{:.1f} minutes".format(
            float(seconds) / 60.0
        )

    return "{:.1f} seconds".format(
        float(seconds)
    )


# ============================================================
# Overall job statistics
# ============================================================

def get_job_stats():
    """Get cluster-wide job counts without duplicating multi-partition jobs."""

    job_format = "--Format=JobID:|,ArrayTaskID"

    total_output = run_command([SLURM_SQUEUE, "-a", "-h", job_format])
    running_output = run_command([
        SLURM_SQUEUE, "-a", "-h", "-t", "RUNNING", job_format
    ])
    # No -P here: cluster-wide counts must count each job/task only once.
    pending_output = run_command([
        SLURM_SQUEUE, "-a", "-h", "-t", "PENDING",
        "--Format=JobID:|,ArrayTaskID:|,EligibleTime:|,Reason"
    ])

    def count_task_rows(output):
        if not output:
            return 0
        count = 0
        for line in output.splitlines():
            fields = line.split("|", 2)
            if len(fields) >= 2:
                count += count_array_tasks(fields[1].strip())
        return count

    now = time.time()
    pending_counts = OrderedDict([
        ("eligible_pending_jobs", 0),
        ("dependency_pending_jobs_excluded", 0),
        ("held_pending_jobs_excluded", 0),
        ("array_task_limit_pending_jobs_excluded", 0),
        ("per_user_limit_pending_jobs_excluded", 0),
        ("per_account_limit_pending_jobs_excluded", 0),
        ("other_limit_pending_jobs_excluded", 0),
        ("begin_time_pending_jobs_excluded", 0),
        ("other_ineligible_pending_jobs_excluded", 0),
    ])
    if pending_output:
        for line in pending_output.splitlines():
            fields = line.split("|", 3)
            if len(fields) < 3:
                continue
            array_task_id = fields[1].strip()
            eligible_text = fields[2].strip()
            reason = fields[3].strip() if len(fields) > 3 else ""
            task_count = count_array_tasks(array_task_id)
            category = pending_reason_category(reason)
            if category:
                pending_counts[category] += task_count
                continue

            eligible_epoch = parse_slurm_datetime(eligible_text)
            if eligible_epoch > 0 and eligible_epoch <= now:
                pending_counts["eligible_pending_jobs"] += task_count
            else:
                # Keep the accounting exhaustive: pending tasks that are not
                # yet eligible (or have no usable EligibleTime) belong here.
                pending_counts["other_ineligible_pending_jobs_excluded"] += task_count

    jobs = OrderedDict()
    jobs["total"] = count_task_rows(total_output)
    jobs["running"] = count_task_rows(running_output)
    jobs["pending"] = count_task_rows(pending_output)
    for key, value in pending_counts.items():
        jobs[key] = value
    return jobs


# ============================================================
# Per-partition statistics
# ============================================================


def count_array_tasks(array_task_id):
    """
    Return the number of individual array tasks represented by squeue's
    ArrayTaskID field.

    Supports comma-separated task IDs and ranges, optionally with a stride:
        1
        1-3
        1,3,5
        1-9:2
    A non-array value (N/A, NO_VAL, empty) represents one ordinary job.
    """
    value = (array_task_id or "").strip()
    if not value or value.upper() in ("N/A", "NO_VAL", "NONE", "-"):
        return 1

    # A concurrency suffix is not normally part of ArrayTaskID, but if one
    # appears, it is not part of the task-index expression.
    value = value.split("%", 1)[0]
    total = 0

    try:
        for item in value.split(","):
            item = item.strip()
            if not item:
                continue

            if "-" not in item:
                int(item)
                total += 1
                continue

            range_part, stride_part = item.split("-", 1)
            stride = 1
            if ":" in stride_part:
                stride_part, stride_text = stride_part.split(":", 1)
                stride = int(stride_text)
                if stride <= 0:
                    raise ValueError("array task stride must be positive")

            first = int(range_part)
            last = int(stride_part)
            if last < first:
                raise ValueError("descending array task range")
            total += ((last - first) // stride) + 1

    except (TypeError, ValueError):
        # Fail safely: do not silently lose a queued scheduler record.
        return 1

    return total if total > 0 else 1


def pending_reason_category(reason):
    """Return the mutually exclusive accounting category for a pending reason.

    The returned YAML key is also used by cluster-wide and per-partition
    counters, so eligible plus all excluded categories add up to pending.
    """
    value = (reason or "").strip().lower().replace(" ", "")

    if value.startswith("dependency"):
        return "dependency_pending_jobs_excluded"
    if value.startswith(("jobhelduser", "jobheldadmin")):
        return "held_pending_jobs_excluded"
    if value.startswith("jobarraytasklimit"):
        return "array_task_limit_pending_jobs_excluded"
    if "peruser" in value or value.startswith((
        "maxjobsperuser", "maxsubmitjobsperuser"
    )):
        return "per_user_limit_pending_jobs_excluded"
    if "peraccount" in value or value.startswith((
        "maxjobsperaccount", "maxsubmitjobsperaccount"
    )):
        return "per_account_limit_pending_jobs_excluded"
    if value.startswith("begintime"):
        return "begin_time_pending_jobs_excluded"
    if "limit" in value:
        # Includes association-wide limits such as AssocMaxJobsLimit and
        # other limit reasons that are not explicitly user/account scoped.
        return "other_limit_pending_jobs_excluded"
    return None


def is_pending_wait_excluded(reason):
    """Whether a pending reason should be excluded from queue-wait metrics."""
    return pending_reason_category(reason) is not None


PENDING_EXCLUDED_COUNTERS = (
    "dependency_pending_jobs_excluded",
    "held_pending_jobs_excluded",
    "array_task_limit_pending_jobs_excluded",
    "per_user_limit_pending_jobs_excluded",
    "per_account_limit_pending_jobs_excluded",
    "other_limit_pending_jobs_excluded",
    "begin_time_pending_jobs_excluded",
    "other_ineligible_pending_jobs_excluded",
)


def weighted_median(values):
    """
    Median of (value, weight) pairs without expanding repeated samples.
    """
    weighted = [
        (float(value), int(weight))
        for value, weight in values
        if int(weight) > 0
    ]
    if not weighted:
        return None

    weighted.sort(key=lambda item: item[0])
    total_weight = sum(weight for _, weight in weighted)
    middle_left = (total_weight - 1) // 2
    middle_right = total_weight // 2

    cumulative = 0
    left_value = None
    right_value = None

    for value, weight in weighted:
        next_cumulative = cumulative + weight
        if left_value is None and middle_left < next_cumulative:
            left_value = value
        if middle_right < next_cumulative:
            right_value = value
            break
        cumulative = next_cumulative

    return (left_value + right_value) / 2.0


def get_partition_stats():
    """
    Get independent statistics for each Slurm partition. Pending wait is
    measured from EligibleTime to now, excluding pre-eligibility hold time.

    A job with:

        Partition=b40x4,b40x4-long,h200x4

    is counted independently in:

        b40x4
        b40x4-long
        h200x4

    It is NOT stored under the combined partition name.

    Output fields:

        total
        running
        pending
        longest_pending_wait_minutes
        longest_pending_job_id
        average_pending_wait_minutes
        median_pending_wait_minutes
    """

    # Use Slurm's EligibleTime field, not SubmitTime (%V).  EligibleTime
    # excludes time spent in a user/admin hold before the job became eligible.
    output = run_command([
        SLURM_SQUEUE,
        "-a",
        "-h",
        "-P",
        # The suffix "|" makes the long-format fields delimiter-separated.
        # This safely handles long partition names and Reason values with spaces.
        "--Format=JobID:|,ArrayJobID:|,ArrayTaskID:|,Partition:|,State:|,EligibleTime:|,Reason"
    ])

    partitions = OrderedDict()

    if not output:
        return partitions

    now = time.time()

    for line in output.splitlines():

        line = line.strip()

        if not line:
            continue

        # Each --Format field appends "|" as its suffix. Split on the
        # delimiter rather than whitespace; fields may be padded, and Reason
        # may contain spaces.
        fields = line.split("|", 6)

        if len(fields) < 6:
            continue
        job_id = fields[0].strip()
        array_job_id = fields[1].strip()
        array_task_id = fields[2].strip()
        task_count = count_array_tasks(array_task_id)
        partition_field = fields[3].strip()
        state = fields[4].strip().upper()
        eligible_time = fields[5].strip()
        reason = fields[6].strip() if len(fields) > 6 else ""

        if (
            array_job_id
            and array_task_id
            and array_task_id != "N/A"
            and array_task_id != "NO_VAL"
        ):

            job_id = "{}_[{}]".format(
             array_job_id,
                array_task_id
            )

#        job_id = fields[0].strip()
#        partition_field = fields[1].strip()
#        state = fields[2].strip().upper()
#        submit_time = fields[3].strip()

        if not partition_field:

            partition_field = "unknown"

        # ----------------------------------------------------
        # Split multi-partition jobs.
        # ----------------------------------------------------

        job_partitions = []

        for partition in (
            partition_field.split(",")
        ):

            partition = partition.strip()

            if not partition:
                continue

            if partition not in job_partitions:

                job_partitions.append(
                    partition
                )

        if not job_partitions:

            job_partitions = [
                "unknown"
            ]

        # ====================================================
        # Process each partition independently.
        # ====================================================

        for partition in job_partitions:

            if partition not in partitions:

                partitions[partition] = (
                    OrderedDict()
                )

                partitions[partition]["total"] = 0
                partitions[partition]["running"] = 0
                partitions[partition]["pending"] = 0
                partitions[partition]["eligible_pending_jobs"] = 0
                for counter_name in PENDING_EXCLUDED_COUNTERS:
                    partitions[partition][counter_name] = 0

                # ------------------------------------------------
                # Minute-based output fields.
                # ------------------------------------------------

                partitions[partition][
                    "longest_pending_wait_minutes"
                ] = 0.0

                partitions[partition][
                    "longest_pending_job_id"
                ] = ""

                partitions[partition][
                    "average_pending_wait_minutes"
                ] = 0.0

                partitions[partition][
                    "median_pending_wait_minutes"
                ] = 0.0

                # ------------------------------------------------
                # Internal calculation values.
                # These are removed before YAML output.
                # ------------------------------------------------

                partitions[partition][
                    "_longest_pending_wait_seconds"
                ] = 0

                partitions[partition][
                    "_pending_waits"
                ] = []

            data = partitions[partition]

            # ------------------------------------------------
            # Total.
            # ------------------------------------------------

            data["total"] += task_count

            # ------------------------------------------------
            # Running.
            # ------------------------------------------------

            if state in (
                "RUNNING",
                "COMPLETING"
            ):

                data["running"] += task_count

            # ------------------------------------------------
            # Pending.
            # ------------------------------------------------

            elif state == "PENDING":

                data["pending"] += task_count

                # Assign each pending task to exactly one category. The
                # excluded categories remain in pending but are omitted from
                # queue-wait calculations.
                category = pending_reason_category(reason)
                if category:
                    data[category] += task_count
                    continue

                eligible_epoch = parse_slurm_datetime(eligible_time)

                # If EligibleTime is invalid or still in the future, do not
                # fall back to SubmitTime; account for it separately so that
                # eligible + excluded categories exactly equal pending.
                if eligible_epoch <= 0 or eligible_epoch > now:
                    data["other_ineligible_pending_jobs_excluded"] += task_count
                    continue

                data["eligible_pending_jobs"] += task_count

                # Keep sub-minute precision. Slurm timestamps are generally
                # second-granularity; retain fractional seconds.
                wait_seconds = max(0.0, now - eligible_epoch)

                # Store a weighted sample: one wait value represents every
                # task in this compressed array row.
                data["_pending_waits"].append((wait_seconds, task_count))

                if wait_seconds > data["_longest_pending_wait_seconds"]:
                    data["_longest_pending_wait_seconds"] = wait_seconds
                    data["longest_pending_wait_minutes"] = round(
                        float(wait_seconds) / 60.0, 4
                    )
                    data["longest_pending_job_id"] = job_id

    # ========================================================
    # Calculate average / median.
    # ========================================================

    for partition in partitions:

        data = partitions[partition]

        waits = data[
            "_pending_waits"
        ]

        if waits:

            # ------------------------------------------------
            # Average pending wait.
            # ------------------------------------------------

            total_wait_weight = sum(weight for _, weight in waits)
            average_wait = (
                sum(value * weight for value, weight in waits)
                /
                float(total_wait_weight)
            )

            data[
                "average_pending_wait_minutes"
            ] = round(
                average_wait / 60.0,
                4
            )

            # ------------------------------------------------
            # Median pending wait.
            # ------------------------------------------------

            median_wait = weighted_median(waits)

            data[
                "median_pending_wait_minutes"
            ] = round(
                median_wait / 60.0,
                4
            )

        else:

            data[
                "average_pending_wait_minutes"
            ] = 0.0

            data[
                "median_pending_wait_minutes"
            ] = 0.0

        # ----------------------------------------------------
        # Remove internal fields.
        # ----------------------------------------------------

        # Keep _pending_waits until enrich_partition_stats() combines the
        # current pending queue with the recent started-job sample.
        del data[
            "_longest_pending_wait_seconds"
        ]

    return partitions


# ============================================================
# PART 5 OF 5
#
# Statistics assembly
# YAML output
# Main program
# ============================================================


# ============================================================
# Collect statistics
# ============================================================

def load_partition_metadata(filename):
    """Load optional static metadata (PHI and node type classification)."""
    try:
        with open(filename, "r") as stream:
            data = yaml.safe_load(stream) or {}
    except IOError:
        data = {}
    if not isinstance(data, dict):
        data = {}
    data.setdefault("partitions", {})
    data.setdefault("node_types", {})
    data.setdefault("cluster", None)
    return data


def expand_node_expression(expression):
    """Expand Slurm hostlist expressions using scontrol show hostnames."""
    if not expression or expression in ("(null)", "N/A", "None", "-"):
        return []
    try:
        output = run_command([
            SLURM_SCONTROL, "show", "hostnames", expression
        ])
        return [x.strip() for x in output.splitlines() if x.strip()]
    except RuntimeError:
        # Keep classification safe: an unexpanded expression must not
        # accidentally match a real node name.
        return []


def get_node_type_map(metadata):
    """Map each configured node to a logical node type (GPU/CPU/etc.)."""
    result = {}
    node_types = metadata.get("node_types", {}) or {}
    for node_type, definition in node_types.items():
        if isinstance(definition, dict):
            expressions = definition.get("nodes", [])
        else:
            expressions = definition
        if isinstance(expressions, str):
            expressions = [expressions]
        for expression in expressions or []:
            for node_name in expand_node_expression(expression):
                result[node_name] = node_type
    return result


def is_node_accepting_jobs(state):
    """Conservative eligibility based on Slurm node state and state flags."""
    tokens = set(x.strip().lower().rstrip("*") for x in (state or "").split("+"))
    unavailable = set([
        "down", "drain", "drained", "draining", "fail", "failing",
        "future", "maint", "perfctrs", "power_down", "power_up",
        "unknown", "no_respond", "not_responding"
    ])
    if tokens.intersection(unavailable):
        return False
    # IDLE and MIXED nodes can accept additional work. ALLOCATED nodes are
    # deliberately excluded from the "accepting jobs" capacity totals.
    return bool(tokens.intersection(set(["idle", "mixed"])))


def get_partition_configuration():
    """Read partition limits and membership from Slurm."""
    output = run_command([
        SLURM_SCONTROL, "show", "partition", "-o"
    ])
    result = OrderedDict()
    for line in output.splitlines():
        record = parse_key_value_record(line)
        name = record.get("PartitionName")
        if not name:
            continue
        result[name] = OrderedDict([
            ("max_time", record.get("MaxTime")),
            ("state", record.get("State", "UNKNOWN")),
            ("nodes_expression", record.get("Nodes", "")),
            ("default", record.get("Default", "NO").upper() == "YES"),
        ])
    return result


def parse_gpu_gres_detail(gres):
    """Parse GRES GPU counts while preserving the exact configured type name."""
    result = OrderedDict()
    if not gres or gres in ("(null)", "N/A", "None", "-"):
        return result
    for item in gres.split(","):
        item = item.strip().split("(", 1)[0]
        fields = item.split(":")
        if len(fields) == 2 and fields[0].lower() == "gpu":
            gpu_type, count_text = "generic", fields[1]
        elif len(fields) >= 3 and fields[0].lower() == "gpu":
            gpu_type, count_text = fields[1], fields[2]
        else:
            continue
        try:
            count = int(count_text)
        except ValueError:
            continue
        if count > 0:
            result[gpu_type] = result.get(gpu_type, 0) + count
    return result


def get_node_resource_details(nodes, node_type_map):
    """Return one map-friendly record per compute node."""
    details = []
    for node in nodes:
        name = node.get("NodeName", "unknown")
        state = node.get("State", "UNKNOWN")
        partitions = [p.rstrip("*") for p in node.get("Partitions", "").split(",") if p]
        cpu_total = parse_number(node.get("CPUTot", "0"))
        cpu_alloc = parse_number(node.get("CPUAlloc", "0"))
        mem_total = parse_slurm_real_memory(node.get("RealMemory", "0"))
        mem_alloc = parse_memory_from_tres(node.get("AllocTRES", ""))
        if mem_alloc == 0:
            mem_alloc = parse_slurm_real_memory(node.get("AllocMem", node.get("MemAlloc", "0")))
        mem_alloc = min(mem_alloc, mem_total) if mem_total else mem_alloc

        total_gpu = parse_gpu_gres_detail(node.get("Gres", ""))
        used_gpu = parse_gpu_gres_detail(node.get("GresUsed", ""))
        if not used_gpu:
            # AllocTRES may expose normalized typed names; preserve the raw
            # node GRES type when this node has exactly one configured type.
            used_gpu = parse_gpu_tres(node.get("AllocTRES", ""))
            if len(total_gpu) == 1 and "generic" in used_gpu:
                used_gpu = {list(total_gpu.keys())[0]: used_gpu["generic"]}
            elif len(total_gpu) == 1 and len(used_gpu) == 1:
                used_gpu = {list(total_gpu.keys())[0]: list(used_gpu.values())[0]}
            else:
                used_gpu = resolve_gpu_allocation(
                    OrderedDict((normalize_gpu_type(k), v) for k, v in total_gpu.items()),
                    used_gpu
                )
                used_gpu = OrderedDict((k, v) for k, v in used_gpu.items())
        if "generic" in used_gpu and len(total_gpu) == 1:
            generic_count = used_gpu.pop("generic")
            only_type = list(total_gpu.keys())[0]
            used_gpu[only_type] = used_gpu.get(only_type, 0) + generic_count
        gpu_by_type = OrderedDict()
        for gpu_type, total in total_gpu.items():
            allocated = used_gpu.get(gpu_type, 0)
            gpu_by_type[gpu_type] = OrderedDict([
                ("allocated", allocated),
                ("total", total),
                ("free", max(0, total - allocated)),
            ])
        details.append(OrderedDict([
            ("name", name),
            ("node_type", node_type_map.get(name, "GPU" if total_gpu else "CPU")),
            ("state", state),
            ("accepting_jobs", is_node_accepting_jobs(state)),
            ("partitions", partitions),
            ("cpu", OrderedDict([
                ("allocated", cpu_alloc),
                ("total", cpu_total),
                ("free", max(0, cpu_total - cpu_alloc)),
            ])),
            ("memory_mb", OrderedDict([
                ("allocated", mem_alloc),
                ("total", mem_total),
                ("free", max(0, mem_total - mem_alloc)),
            ])),
            ("gpus", OrderedDict([
                ("type", list(total_gpu.keys())[0] if len(total_gpu) == 1 else ("multiple" if total_gpu else None)),
                ("gres", node.get("Gres", "")),
                ("by_type", gpu_by_type),
                ("allocated", sum(used_gpu.values())),
                ("total", sum(total_gpu.values())),
                ("free", max(0, sum(total_gpu.values()) - sum(used_gpu.values()))),
            ])),
        ]))
    return details


def median_value(values):
    values = sorted(values)
    if not values:
        return None
    middle = len(values) // 2
    if len(values) % 2:
        return float(values[middle])
    return (float(values[middle - 1]) + float(values[middle])) / 2.0


def get_started_wait_stats(history_days):
    """Median eligible-to-start wait for recent starts plus all current jobs.

    Completed/otherwise-finished jobs are selected from sacct when they
    started within the last N days.  In addition, every job currently in the
    RUNNING state is included from squeue even if it started before that
    window.  This ensures long-running jobs remain represented in the
    operational wait metric.

    Eligible-to-start is used (not Submit-to-Start), so time spent held or
    waiting on dependencies before eligibility is not counted.  Current
    running jobs are de-duplicated against the sacct sample by JobID.
    """
    now = datetime.datetime.now()
    start = now - datetime.timedelta(days=history_days)
    start_text = start.strftime("%Y-%m-%dT%H:%M:%S")

    waits = OrderedDict()
    counts = OrderedDict()
    running_counts = OrderedDict()
    seen_job_ids = set()

    # Historical cohort: jobs whose Start timestamp falls in the last N days.
    # Do not pass -E: it can omit jobs that are still running (no End time).
    output = run_command([
        SLURM_SACCT, "-X", "-a", "-n", "-P", "-S", start_text,
        "-o", "JobID,Partition,Eligible,Start,State"
    ])

    for line in output.splitlines():
        fields = line.strip().split("|")
        if len(fields) < 5:
            continue
        job_id, partition_field, eligible_text, start_text_row, state = fields[:5]
        if "_[" in job_id and job_id.endswith("]"):
            continue
        eligible_epoch = parse_slurm_datetime(eligible_text)
        start_epoch = parse_slurm_datetime(start_text_row)
        if not job_id or not partition_field or not eligible_epoch or not start_epoch:
            continue
        start_dt = datetime.datetime.fromtimestamp(start_epoch)
        if start_dt < start or start_dt > now:
            continue
        seen_job_ids.add(job_id)
        wait_minutes = max(0.0, start_epoch - eligible_epoch) / 60.0
        for partition in set(p.strip() for p in partition_field.split(",") if p.strip()):
            waits.setdefault(partition, []).append(wait_minutes)
            counts[partition] = counts.get(partition, 0) + 1

    # Current-running cohort: include regardless of Submit/Start age. This is
    # deliberately a second query because the historical -S window cannot
    # guarantee inclusion of older, still-running jobs.
    running_output = run_command([
        SLURM_SQUEUE, "-a", "-h", "-t", "RUNNING",
        # Running jobs are already assigned to one partition, so do not use -P.
        "--Format=JobID:|,ArrayJobID:|,ArrayTaskID:|,Partition:|,EligibleTime:|,StartTime"
    ])

    for line in running_output.splitlines():
        fields = line.split("|", 5)
        if len(fields) < 6:
            continue
        job_id, array_job_id, array_task_id, partition_field, eligible_text, start_text_row = [
            field.strip() for field in fields[:6]
        ]

        # Use the array task's stable ID when squeue provides it.
        if array_job_id and array_task_id and array_task_id not in ("N/A", "NO_VAL"):
            job_id = "{}_[{}]".format(array_job_id, array_task_id)

        if not job_id or job_id in seen_job_ids or not partition_field:
            continue
        eligible_epoch = parse_slurm_datetime(eligible_text)
        start_epoch = parse_slurm_datetime(start_text_row)
        if not eligible_epoch or not start_epoch:
            continue

        seen_job_ids.add(job_id)
        wait_minutes = max(0.0, start_epoch - eligible_epoch) / 60.0
        for partition in set(p.strip() for p in partition_field.split(",") if p.strip()):
            waits.setdefault(partition, []).append(wait_minutes)
            counts[partition] = counts.get(partition, 0) + 1
            running_counts[partition] = running_counts.get(partition, 0) + 1

    result = OrderedDict()
    for partition in set(list(waits.keys()) + list(counts.keys())):
        result[partition] = OrderedDict([
            ("median_started_wait_last_{}_days_minutes".format(history_days),
             round(median_value(waits.get(partition, [])), 4) if waits.get(partition) else None),
            # Backward-compatible field name. Count includes last-N-day starts
            # plus all jobs that are currently RUNNING, regardless of age.
            ("started_jobs_last_{}_days".format(history_days), counts.get(partition, 0)),
            ("currently_running_jobs_included", running_counts.get(partition, 0)),
            ("_started_wait_minutes", list(waits.get(partition, []))),
        ])
    return result


def enrich_partition_stats(partition_stats, partition_config, node_details,
                           metadata, started_wait_stats):
    """Attach partition configuration, availability, and historical waits."""
    static_partitions = metadata.get("partitions", {}) or {}
    partition_rules = metadata.get("partition_rules", []) or []
    # Include partitions even when they currently have no queued/running jobs.
    for partition_name in partition_config:
        if partition_name not in partition_stats:
            partition_stats[partition_name] = OrderedDict([
                ("total", 0), ("running", 0), ("pending", 0),
                ("eligible_pending_jobs", 0),
                ("dependency_pending_jobs_excluded", 0),
                ("held_pending_jobs_excluded", 0),
                ("array_task_limit_pending_jobs_excluded", 0),
                ("per_user_limit_pending_jobs_excluded", 0),
                ("per_account_limit_pending_jobs_excluded", 0),
                ("other_limit_pending_jobs_excluded", 0),
                ("begin_time_pending_jobs_excluded", 0),
                ("other_ineligible_pending_jobs_excluded", 0),
                ("longest_pending_wait_minutes", 0.0),
                ("longest_pending_job_id", ""),
                ("average_pending_wait_minutes", 0.0),
                ("median_pending_wait_minutes", 0.0),
            ])
    for name, data in partition_stats.items():
        cfg = static_partitions.get(name, {}) or {}
        pconf = partition_config.get(name, {}) or {}
        effective_cfg = dict(cfg)
        for rule in partition_rules:
            if not isinstance(rule, dict):
                continue
            prefix = rule.get("name_prefix")
            if prefix and name.startswith(prefix):
                for key, value in rule.items():
                    if key != "name_prefix" and key not in effective_cfg:
                        effective_cfg[key] = value
        members = [n for n in node_details if name in n["partitions"]]
        eligible = [n for n in members if n["accepting_jobs"] and str(pconf.get("state", "UP")).upper() == "UP"]
        cpu_totals = sorted(set(n["cpu"]["total"] for n in members))
        mem_totals = sorted(set(n["memory_mb"]["total"] for n in members))
        gpu_totals = sorted(set(n["gpus"]["total"] for n in members))
        def scalar_or_range(values):
            if not values:
                return None
            if len(values) == 1:
                return values[0]
            return OrderedDict([("min", values[0]), ("max", values[-1])])

        gpu_jobs_allowed = bool(effective_cfg.get("gpu_jobs_allowed", True))
        data["max_time"] = pconf.get("max_time")
        data["partition_state"] = pconf.get("state")
        # Per-partition metadata/rules override the cluster-wide default.
        data["is_phi"] = bool(effective_cfg.get("is_phi", DEFAULT_IS_PHI))
        data["gpu_jobs_allowed"] = gpu_jobs_allowed
        data["node_types"] = effective_cfg.get("node_types", [])
        data["cores_per_node"] = scalar_or_range(cpu_totals)
        data["memory_per_node_mb"] = scalar_or_range(mem_totals)
        data["availability"] = OrderedDict([
            ("eligible_nodes", len(eligible)),
            ("idle_nodes", sum(1 for n in eligible if "idle" in n["state"].lower().split("+"))),
            ("free_cores", sum(n["cpu"]["free"] for n in eligible)),
            ("free_memory_mb", sum(n["memory_mb"]["free"] for n in eligible)),
        ])

        # A CPU-only partition can share physical GPU-equipped nodes. Keep the
        # partition's policy flag, but omit GPU hardware/availability fields so
        # its YAML describes only resources that belong in its dashboard view.
        if gpu_jobs_allowed:
            gpu_totals = sorted(set(n["gpus"]["total"] for n in members))
            gpu_types = sorted(set(g for n in members for g in n["gpus"]["by_type"].keys()))
            gpu_summary = OrderedDict()
            for gpu_type in gpu_types:
                total = sum(n["gpus"]["by_type"].get(gpu_type, {}).get("total", 0) for n in members)
                allocated = sum(n["gpus"]["by_type"].get(gpu_type, {}).get("allocated", 0) for n in members)
                free = sum(n["gpus"]["by_type"].get(gpu_type, {}).get("free", 0) for n in eligible)
                nodes_free = sum(1 for n in eligible if n["gpus"]["by_type"].get(gpu_type, {}).get("free", 0) > 0)
                gpu_summary[gpu_type] = OrderedDict([
                    ("total", total), ("allocated", allocated),
                    ("free_on_eligible_nodes", free),
                    ("free_schedulable", free),
                    ("nodes_with_free_gpus", nodes_free),
                ])
            data["gpus_per_node"] = scalar_or_range(gpu_totals)
            data["gpu_types"] = gpu_types
            data["availability"]["free_gpus"] = sum(n["gpus"]["free"] for n in eligible)
            data["availability"]["free_gpus_schedulable"] = sum(
                n["gpus"]["free"] for n in eligible
            )
            data["gpu_availability"] = gpu_summary
        else:
            for key in ("gpus_per_node", "gpu_types", "gpu_availability"):
                data.pop(key, None)
        if name in started_wait_stats:
            data.update(started_wait_stats[name])
        else:
            data["median_started_wait_last_{}_days_minutes".format(HISTORY_DAYS)] = None
            data["started_jobs_last_{}_days".format(HISTORY_DAYS)] = 0
            data["currently_running_jobs_included"] = 0
            data["_started_wait_minutes"] = []

        # This deliberately combines two distinct populations: jobs that
        # started during the historical window, plus jobs pending right now.
        # Pending jobs are measured from EligibleTime to now; started jobs
        # are measured from Eligible to Start. Keep the metric name explicit
        # so it is not mistaken for a strict historical-window cohort.
        pending_waits = [
            (float(value) / 60.0, int(weight))
            for value, weight in data.pop("_pending_waits", [])
        ]
        started_waits = data.pop("_started_wait_minutes", [])
        combined_waits = [(float(value), 1) for value in started_waits]
        combined_waits.extend(pending_waits)
        combined_median = weighted_median(combined_waits)
        data["median_wait_including_current_pending_minutes"] = (
            round(combined_median, 4) if combined_median is not None else None
        )
        data["wait_samples_in_combined_median"] = (
            sum(weight for _, weight in combined_waits)
        )
        data["pending_jobs_in_combined_median"] = (
            sum(weight for _, weight in pending_waits)
        )
    return partition_stats


def collect_stats(config_file=DEFAULT_CONFIG, history_days=HISTORY_DAYS):
    """Collect legacy cluster statistics plus partition and per-node detail."""
    global HISTORY_DAYS
    HISTORY_DAYS = history_days
    metadata = load_partition_metadata(config_file)
    nodes = get_node_info()
    node_stats = get_node_stats(nodes)
    node_state_stats = get_node_state_stats(nodes)
    gpu_stats = get_gpu_stats(nodes)
    high_memory_stats = get_high_memory_stats(nodes)
    job_stats = get_job_stats()
    partition_stats = get_partition_stats()
    partition_config = get_partition_configuration()
    node_type_map = get_node_type_map(metadata)
    node_details = get_node_resource_details(nodes, node_type_map)
    started_wait_stats = get_started_wait_stats(history_days)
    partition_stats = enrich_partition_stats(
        partition_stats, partition_config, node_details,
        metadata, started_wait_stats
    )

    stats = OrderedDict()
    stats["timestamp"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stats["cluster"] = metadata.get("cluster")
    stats["nodes"] = node_stats["nodes"]
    stats["node_states"] = node_state_stats
    stats["cpu"] = node_stats["cpu"]
    stats["gpu"] = gpu_stats
    stats["high_memory"] = high_memory_stats
    stats["jobs"] = job_stats
    stats["partitions"] = partition_stats
    stats["nodes_detail"] = node_details
    stats["metadata"] = OrderedDict([
        ("format_version", 2),
        ("history_days", history_days),
        ("memory_allocation_source", "Slurm AllocTRES mem (fallback AllocMem); scheduler-accounted, not measured physical usage"),
        ("availability_definition", "IDLE/MIXED/ALLOCATED nodes without DOWN/DRAIN/FAIL/MAINT flags in UP partitions"),
    ])
    return stats


# ============================================================
# Write YAML
# ============================================================

def write_yaml(
    data,
    filename
):
    """
    Write statistics to YAML.
    """

    with open(
        filename,
        "w"
    ) as output:

        yaml.safe_dump(
            data,
            output,
            default_flow_style=False
        )


# ============================================================
# Main
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="Collect Slurm cluster statistics and write YAML."
    )
    parser.add_argument("-o", "--output", default="slurm_stats.yaml",
                        help="Output YAML file (default: slurm_stats.yaml)")
    parser.add_argument("--config", default=DEFAULT_CONFIG,
                        help="Static partition/node metadata YAML")
    parser.add_argument("--history-days", type=int, default=7,
                        help="Historical started-job wait window (default: 7)")
    args = parser.parse_args()
    if args.history_days < 1:
        parser.error("--history-days must be >= 1")
    try:
        stats = collect_stats(args.config, args.history_days)
        write_yaml(stats, args.output)
        print("Slurm statistics written to {}".format(args.output))
    except RuntimeError as exc:
        print("ERROR: {}".format(exc), file=sys.stderr)
        sys.exit(1)


# ============================================================
# Program entry point
# ============================================================

if __name__ == "__main__":

    main()
