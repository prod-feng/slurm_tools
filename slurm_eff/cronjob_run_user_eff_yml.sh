#!/usr/bin/env bash
set -euo pipefail

#
export PATH="/cm/shared/apps/slurm/current/bin:$PATH"
export LD_LIBRARY_PATH="/cm/shared/apps/slurm/current/lib64:/cm/shared/apps/slurm/current/lib64/slurm:${LD_LIBRARY_PATH:-}"
export SLURM_CONF="/cm/shared/apps/slurm/var/etc/slurm/slurm.conf"

# Configure directories
DIR1="/xxx/slurm_tool/slurm_eff"
DIR2="/xxx/slurm_tool/slurm_data"

# Cluster configuration
CLUSTER="slurm"  #many times,Slurm's cluster name is "slurm", if not set up
CLUSTERNAME="xxx"

# Calculate the date range: last 30 days, ending yesterday
END=$(date -d "yesterday" +%Y-%m-%d)
START=$(date -d "$END -29 days" +%Y-%m-%d)

# Create output directory if needed
mkdir -p "$DIR2"

# Final output and temporary output
OUTPUT="$DIR2/${CLUSTERNAME}_slurm_eff.yaml"
TMP_OUTPUT=$(mktemp "$DIR2/.${CLUSTERNAME}_slurm_eff.XXXXXX.yaml")

# Clean up temporary file on exit
trap 'rm -f "$TMP_OUTPUT"' EXIT

echo "Resource efficiency collection"
echo "Cluster: $CLUSTERNAME"
echo "Date range: $START to $END"
echo "Output: $OUTPUT"
echo

# Run collection into a temporary file
if "$DIR1/standalone_resource_efficiency.py" \
    --from-sacct \
    --cluster "$CLUSTER" \
    --start "$START" \
    --end "$END" \
    --output "$TMP_OUTPUT"; then

    echo "Collection command succeeded."

    # Update the cluster name in the temporary YAML
    if sed -i "s/^cluster: slurm$/cluster: ${CLUSTERNAME}/" "$TMP_OUTPUT"; then

        # Ensure the temporary output is not empty
        if [[ -s "$TMP_OUTPUT" ]]; then
            # Atomically replace the previous output on the same filesystem
            mv -f "$TMP_OUTPUT" "$OUTPUT"

            echo "Successfully updated: $OUTPUT"
        else
            echo "ERROR: Temporary output is empty. Keeping previous output." >&2
            exit 1
        fi

    else
        echo "ERROR: Failed to update cluster name. Keeping previous output." >&2
        exit 1
    fi

else
    echo "ERROR: Resource efficiency collection failed." >&2
    echo "Keeping previous output: $OUTPUT" >&2
    exit 1
fi

echo "Completed: $CLUSTERNAME"

