#!/usr/bin/env python3
"""
Sizing correctness validator.

Validates that cluster sizing recommendations are sensible and stable.
"""

import json
import sys
from typing import Dict, List, Optional
from pathlib import Path

from deltacat_k8s_launcher.config import JobSpec, JobType, SLAConfig, OptimizationObjective
from deltacat_k8s_launcher.sizing import DatasetProfile, HeuristicSizer


def validate_sizing_monotonicity():
    """Test that doubling dataset size doesn't recommend fewer resources."""
    print("🔍 Testing Monotonicity...")
    
    sizer = HeuristicSizer()
    sla_config = SLAConfig(objective=OptimizationObjective.BALANCED)
    
    # Small dataset
    small_profile = DatasetProfile(
        total_bytes=10_000_000_000,  # 10GB
        num_files=100,
        num_partitions=1,
        schema_cols=10,
    )
    
    # Large dataset (2x)
    large_profile = DatasetProfile(
        total_bytes=20_000_000_000,  # 20GB
        num_files=200,
        num_partitions=1,
        schema_cols=10,
    )
    
    job_spec = JobSpec(
        job_type=JobType.COMPACTION,
        input_path="s3://test/input/",
        output_path="s3://test/output/",
        primary_keys=["id"],
    )
    
    small_plan = sizer.recommend(job_spec, small_profile, sla_config)
    large_plan = sizer.recommend(job_spec, large_profile, sla_config)
    
    # Check monotonicity
    small_resources = small_plan.num_workers * small_plan.worker_memory_gb
    large_resources = large_plan.num_workers * large_plan.worker_memory_gb
    
    passed = large_resources >= small_resources
    
    result = {
        "passed": passed,
        "small_resources": small_resources,
        "large_resources": large_resources,
        "small_plan": {
            "workers": small_plan.num_workers,
            "memory_gb": small_plan.worker_memory_gb,
            "nodes": small_plan.initial_nodes,
        },
        "large_plan": {
            "workers": large_plan.num_workers,
            "memory_gb": large_plan.worker_memory_gb,
            "nodes": large_plan.initial_nodes,
        },
    }
    
    if not passed:
        result["error"] = f"Monotonicity violated: {small_resources} -> {large_resources}"
        print(f"❌ {result['error']}")
    else:
        print(f"✅ Monotonicity: {small_resources} -> {large_resources}")
    
    return result


def validate_resource_consistency():
    """Test that resource requests are consistent with node capacity."""
    print("🔍 Testing Resource Consistency...")
    
    sizer = HeuristicSizer()
    sla_config = SLAConfig(objective=OptimizationObjective.BALANCED)
    
    profile = DatasetProfile(
        total_bytes=100_000_000_000,  # 100GB
        num_files=1000,
        num_partitions=10,
        schema_cols=20,
    )
    
    job_spec = JobSpec(
        job_type=JobType.COMPACTION,
        input_path="s3://test/input/",
        output_path="s3://test/output/",
        primary_keys=["id"],
    )
    
    plan = sizer.recommend(job_spec, profile, sla_config)
    
    # Get instance specs
    instance_spec = sizer.INSTANCE_SPECS.get(plan.instance_type, {})
    node_cpu = instance_spec.get("cpu", 0)
    node_memory_gb = instance_spec.get("memory_gb", 0)
    
    # Calculate resources per node
    workers_per_node = plan.num_workers // plan.initial_nodes if plan.initial_nodes > 0 else plan.num_workers
    cpu_per_node = workers_per_node * plan.worker_cpu + plan.head_cpu
    memory_per_node = workers_per_node * plan.worker_memory_gb + plan.head_memory_gb
    
    # Check consistency
    cpu_ok = cpu_per_node <= node_cpu
    memory_ok = memory_per_node <= node_memory_gb
    
    passed = cpu_ok and memory_ok
    
    result = {
        "passed": passed,
        "instance_type": plan.instance_type,
        "node_capacity": {"cpu": node_cpu, "memory_gb": node_memory_gb},
        "requested_per_node": {"cpu": cpu_per_node, "memory_gb": memory_per_node},
        "workers_per_node": workers_per_node,
        "cpu_check": {"passed": cpu_ok, "requested": cpu_per_node, "available": node_cpu},
        "memory_check": {"passed": memory_ok, "requested": memory_per_node, "available": node_memory_gb},
    }
    
    if not passed:
        errors = []
        if not cpu_ok:
            errors.append(f"CPU: {cpu_per_node} > {node_cpu}")
        if not memory_ok:
            errors.append(f"Memory: {memory_per_node}GB > {node_memory_gb}GB")
        result["error"] = "; ".join(errors)
        print(f"❌ {result['error']}")
    else:
        print(f"✅ Resource consistency: {cpu_per_node}/{node_cpu} CPU, {memory_per_node}/{node_memory_gb}GB memory")
    
    return result


def validate_no_absurd_requests():
    """Test that recommendations don't have absurd values."""
    print("🔍 Testing for Absurd Requests...")
    
    sizer = HeuristicSizer()
    sla_config = SLAConfig(objective=OptimizationObjective.BALANCED)
    
    profile = DatasetProfile(
        total_bytes=1_000_000_000_000,  # 1TB
        num_files=10000,
        num_partitions=100,
        schema_cols=50,
    )
    
    job_spec = JobSpec(
        job_type=JobType.COMPACTION,
        input_path="s3://test/input/",
        output_path="s3://test/output/",
        primary_keys=["id"],
    )
    
    plan = sizer.recommend(job_spec, profile, sla_config)
    
    # Define "absurd" thresholds
    MAX_WORKERS = 1000
    MAX_MEMORY_GB = 512
    MAX_NODES = 100
    MIN_WORKERS = 1
    MIN_MEMORY_GB = 1
    MIN_NODES = 1
    
    checks = {
        "workers_in_range": MIN_WORKERS <= plan.num_workers <= MAX_WORKERS,
        "memory_in_range": MIN_MEMORY_GB <= plan.worker_memory_gb <= MAX_MEMORY_GB,
        "nodes_in_range": MIN_NODES <= plan.initial_nodes <= MAX_NODES,
        "positive_cpu": plan.worker_cpu > 0,
        "positive_head_resources": plan.head_cpu > 0 and plan.head_memory_gb > 0,
    }
    
    passed = all(checks.values())
    
    result = {
        "passed": passed,
        "plan": {
            "workers": plan.num_workers,
            "worker_memory_gb": plan.worker_memory_gb,
            "worker_cpu": plan.worker_cpu,
            "nodes": plan.initial_nodes,
            "head_cpu": plan.head_cpu,
            "head_memory_gb": plan.head_memory_gb,
        },
        "checks": checks,
    }
    
    if not passed:
        failed_checks = [k for k, v in checks.items() if not v]
        result["error"] = f"Absurd values detected: {failed_checks}"
        print(f"❌ {result['error']}")
    else:
        print(f"✅ No absurd requests: workers={plan.num_workers}, memory={plan.worker_memory_gb}GB, nodes={plan.initial_nodes}")
    
    return result


def main():
    """Run all sizing validation checks."""
    print("=" * 80)
    print("Sizing Correctness Validation")
    print("=" * 80)
    print()
    
    results = {
        "monotonicity": validate_sizing_monotonicity(),
        "resource_consistency": validate_resource_consistency(),
        "no_absurd_requests": validate_no_absurd_requests(),
    }
    
    # Aggregate
    all_passed = all(r["passed"] for r in results.values())
    
    print()
    print("=" * 80)
    print("Summary")
    print("=" * 80)
    for name, result in results.items():
        status = "✅" if result["passed"] else "❌"
        print(f"{status} {name}: {'PASSED' if result['passed'] else 'FAILED'}")
        if not result["passed"] and "error" in result:
            print(f"   Error: {result['error']}")
    
    # Save results
    output_file = Path("validation/reports/sizing_validation.json")
    output_file.parent.mkdir(parents=True, exist_ok=True)
    with open(output_file, "w") as f:
        json.dump(results, f, indent=2, default=str)
    
    print()
    print(f"📄 Results saved to: {output_file}")
    
    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())

