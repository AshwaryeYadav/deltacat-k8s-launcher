#!/bin/bash
# Control-plane validation script
# Validates that RayJob lifecycle works correctly

set -e

JOB_NAME="${1:-deltacat-compaction-test}"
NAMESPACE="${2:-default}"
TIMEOUT="${3:-600}"  # 10 minutes default

echo "🔍 Control-Plane Validation: RayJob Lifecycle"
echo "================================================================================"
echo "Job Name: $JOB_NAME"
echo "Namespace: $NAMESPACE"
echo "Timeout: ${TIMEOUT}s"
echo ""

# Function to check if resource exists
check_exists() {
    local resource=$1
    local name=$2
    kubectl get "$resource" "$name" -n "$NAMESPACE" &>/dev/null
}

# Function to get status
get_status() {
    local resource=$1
    local name=$2
    kubectl get "$resource" "$name" -n "$NAMESPACE" -o jsonpath='{.status}' 2>/dev/null || echo "{}"
}

# Track validation results
VALIDATION_RESULTS=()
PASSED=true

echo "📋 Step 1: Check RayJob Creation"
echo "--------------------------------------------------------------------------------"
if check_exists rayjob "$JOB_NAME"; then
    echo "✅ RayJob '$JOB_NAME' exists"
    VALIDATION_RESULTS+=("✅ RayJob created")
else
    echo "❌ RayJob '$JOB_NAME' not found"
    VALIDATION_RESULTS+=("❌ RayJob not created")
    PASSED=false
fi

echo ""
echo "📋 Step 2: Check RayCluster Creation"
echo "--------------------------------------------------------------------------------"
RAY_CLUSTER=$(kubectl get rayjob "$JOB_NAME" -n "$NAMESPACE" -o jsonpath='{.status.rayClusterName}' 2>/dev/null || echo "")
if [ -n "$RAY_CLUSTER" ]; then
    echo "✅ RayCluster '$RAY_CLUSTER' created"
    VALIDATION_RESULTS+=("✅ RayCluster created: $RAY_CLUSTER")
    
    # Check cluster status
    CLUSTER_STATUS=$(kubectl get raycluster "$RAY_CLUSTER" -n "$NAMESPACE" -o jsonpath='{.status.state}' 2>/dev/null || echo "Unknown")
    echo "   Cluster State: $CLUSTER_STATUS"
else
    echo "⚠️  RayCluster name not found in RayJob status"
    VALIDATION_RESULTS+=("⚠️  RayCluster name not found")
fi

echo ""
echo "📋 Step 3: Check Pod Creation"
echo "--------------------------------------------------------------------------------"
HEAD_PODS=$(kubectl get pods -n "$NAMESPACE" -l ray.io/node-type=head --field-selector=status.phase=Running -o name 2>/dev/null | wc -l | tr -d ' ')
WORKER_PODS=$(kubectl get pods -n "$NAMESPACE" -l ray.io/node-type=worker --field-selector=status.phase=Running -o name 2>/dev/null | wc -l | tr -d ' ')

echo "   Head Pods (Running): $HEAD_PODS"
echo "   Worker Pods (Running): $WORKER_PODS"

if [ "$HEAD_PODS" -gt 0 ] && [ "$WORKER_PODS" -gt 0 ]; then
    echo "✅ Pods created and running"
    VALIDATION_RESULTS+=("✅ Pods running: $HEAD_PODS head, $WORKER_PODS workers")
else
    echo "⚠️  Pods not all running yet"
    VALIDATION_RESULTS+=("⚠️  Pods: $HEAD_PODS head, $WORKER_PODS workers")
fi

echo ""
echo "📋 Step 4: Monitor Job Status"
echo "--------------------------------------------------------------------------------"
START_TIME=$(date +%s)
ELAPSED=0

while [ $ELAPSED -lt $TIMEOUT ]; do
    JOB_STATUS=$(kubectl get rayjob "$JOB_NAME" -n "$NAMESPACE" -o jsonpath='{.status.jobStatus}' 2>/dev/null || echo "UNKNOWN")
    DEPLOYMENT_STATUS=$(kubectl get rayjob "$JOB_NAME" -n "$NAMESPACE" -o jsonpath='{.status.jobDeploymentStatus}' 2>/dev/null || echo "UNKNOWN")
    
    echo "   [${ELAPSED}s] Job Status: $JOB_STATUS, Deployment: $DEPLOYMENT_STATUS"
    
    if [ "$JOB_STATUS" = "SUCCEEDED" ]; then
        echo "✅ Job completed successfully!"
        VALIDATION_RESULTS+=("✅ Job status: SUCCEEDED")
        break
    elif [ "$JOB_STATUS" = "FAILED" ]; then
        echo "❌ Job failed!"
        VALIDATION_RESULTS+=("❌ Job status: FAILED")
        PASSED=false
        break
    fi
    
    sleep 10
    ELAPSED=$(($(date +%s) - START_TIME))
done

if [ $ELAPSED -ge $TIMEOUT ]; then
    echo "⏱️  Timeout waiting for job completion"
    VALIDATION_RESULTS+=("⏱️  Timeout after ${TIMEOUT}s")
    PASSED=false
fi

echo ""
echo "📋 Step 5: Check Cleanup"
echo "--------------------------------------------------------------------------------"
sleep 5  # Wait a bit for cleanup

# Check if RayCluster is cleaned up
if [ -n "$RAY_CLUSTER" ]; then
    if check_exists raycluster "$RAY_CLUSTER"; then
        echo "⚠️  RayCluster '$RAY_CLUSTER' still exists (may be intentional)"
        VALIDATION_RESULTS+=("⚠️  RayCluster not cleaned up")
    else
        echo "✅ RayCluster cleaned up"
        VALIDATION_RESULTS+=("✅ RayCluster cleaned up")
    fi
fi

# Check for orphaned pods
ORPHANED_PODS=$(kubectl get pods -n "$NAMESPACE" -l ray.io/node-type --field-selector=status.phase!=Terminating -o name 2>/dev/null | wc -l | tr -d ' ')
if [ "$ORPHANED_PODS" -eq 0 ]; then
    echo "✅ No orphaned pods"
    VALIDATION_RESULTS+=("✅ No orphaned pods")
else
    echo "⚠️  Found $ORPHANED_PODS pods still running"
    VALIDATION_RESULTS+=("⚠️  $ORPHANED_PODS pods still running")
fi

echo ""
echo "================================================================================"
echo "📊 Validation Summary"
echo "================================================================================"
for result in "${VALIDATION_RESULTS[@]}"; do
    echo "   $result"
done

echo ""
if [ "$PASSED" = true ]; then
    echo "✅ Control-plane validation PASSED"
    exit 0
else
    echo "❌ Control-plane validation FAILED"
    exit 1
fi

