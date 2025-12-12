#!/bin/bash
# Collect evidence for validation report
# Gathers kubectl outputs, logs, and metrics

set -e

JOB_NAME="${1:-deltacat-compaction-test}"
NAMESPACE="${2:-default}"
OUTPUT_DIR="${3:-validation/reports/evidence-$(date +%Y%m%d-%H%M%S)}"

mkdir -p "$OUTPUT_DIR"

echo "📦 Collecting Validation Evidence"
echo "================================================================================"
echo "Job Name: $JOB_NAME"
echo "Namespace: $NAMESPACE"
echo "Output Directory: $OUTPUT_DIR"
echo ""

# Collect RayJob details
echo "📋 Collecting RayJob details..."
kubectl get rayjob "$JOB_NAME" -n "$NAMESPACE" -o yaml > "$OUTPUT_DIR/rayjob.yaml" 2>/dev/null || echo "RayJob not found"
kubectl describe rayjob "$JOB_NAME" -n "$NAMESPACE" > "$OUTPUT_DIR/rayjob-describe.txt" 2>/dev/null || echo "RayJob not found"

# Get RayCluster name
RAY_CLUSTER=$(kubectl get rayjob "$JOB_NAME" -n "$NAMESPACE" -o jsonpath='{.status.rayClusterName}' 2>/dev/null || echo "")

if [ -n "$RAY_CLUSTER" ]; then
    echo "📋 Collecting RayCluster details..."
    kubectl get raycluster "$RAY_CLUSTER" -n "$NAMESPACE" -o yaml > "$OUTPUT_DIR/raycluster.yaml" 2>/dev/null
    kubectl describe raycluster "$RAY_CLUSTER" -n "$NAMESPACE" > "$OUTPUT_DIR/raycluster-describe.txt" 2>/dev/null
fi

# Collect pod information
echo "📋 Collecting pod information..."
kubectl get pods -n "$NAMESPACE" -l ray.io/node-type -o wide > "$OUTPUT_DIR/pods.txt" 2>/dev/null
kubectl get pods -n "$NAMESPACE" -l ray.io/node-type -o yaml > "$OUTPUT_DIR/pods.yaml" 2>/dev/null

# Collect logs from head pod
echo "📋 Collecting head pod logs..."
HEAD_POD=$(kubectl get pods -n "$NAMESPACE" -l ray.io/node-type=head -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
if [ -n "$HEAD_POD" ]; then
    kubectl logs "$HEAD_POD" -n "$NAMESPACE" > "$OUTPUT_DIR/head-pod-logs.txt" 2>/dev/null || echo "Could not get head pod logs"
    kubectl logs "$HEAD_POD" -n "$NAMESPACE" --previous > "$OUTPUT_DIR/head-pod-logs-previous.txt" 2>/dev/null || true
fi

# Collect logs from worker pods
echo "📋 Collecting worker pod logs..."
WORKER_PODS=($(kubectl get pods -n "$NAMESPACE" -l ray.io/node-type=worker -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || echo ""))
for i in "${!WORKER_PODS[@]}"; do
    POD="${WORKER_PODS[$i]}"
    kubectl logs "$POD" -n "$NAMESPACE" > "$OUTPUT_DIR/worker-pod-${i}-logs.txt" 2>/dev/null || echo "Could not get worker pod logs"
done

# Collect events
echo "📋 Collecting events..."
kubectl get events -n "$NAMESPACE" --sort-by='.lastTimestamp' > "$OUTPUT_DIR/events.txt" 2>/dev/null

# Collect resource usage (if metrics server available)
echo "📋 Collecting resource usage..."
kubectl top pods -n "$NAMESPACE" > "$OUTPUT_DIR/pod-metrics.txt" 2>/dev/null || echo "Metrics server not available"
kubectl top nodes > "$OUTPUT_DIR/node-metrics.txt" 2>/dev/null || echo "Metrics server not available"

# Collect job status
echo "📋 Collecting job status..."
kubectl get rayjob "$JOB_NAME" -n "$NAMESPACE" -o json > "$OUTPUT_DIR/job-status.json" 2>/dev/null || echo "{}" > "$OUTPUT_DIR/job-status.json"

# Create summary
cat > "$OUTPUT_DIR/summary.txt" << EOF
Validation Evidence Collection Summary
======================================
Job Name: $JOB_NAME
Namespace: $NAMESPACE
Collection Time: $(date)
RayCluster: ${RAY_CLUSTER:-N/A}
Head Pod: ${HEAD_POD:-N/A}
Worker Pods: ${#WORKER_PODS[@]}

Files Collected:
- rayjob.yaml: RayJob manifest
- rayjob-describe.txt: RayJob description
- raycluster.yaml: RayCluster manifest (if exists)
- pods.txt: Pod list
- pods.yaml: Pod manifests
- head-pod-logs.txt: Head pod logs
- worker-pod-*-logs.txt: Worker pod logs
- events.txt: Kubernetes events
- pod-metrics.txt: Pod resource usage (if available)
- node-metrics.txt: Node resource usage (if available)
- job-status.json: Job status JSON
EOF

echo ""
echo "✅ Evidence collected in: $OUTPUT_DIR"
echo ""
cat "$OUTPUT_DIR/summary.txt"

