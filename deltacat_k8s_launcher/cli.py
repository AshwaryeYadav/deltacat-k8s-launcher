"""
Command-line interface for DeltaCAT Kubernetes launcher.

Provides commands: recommend, run, status, cleanup
"""

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Optional

from deltacat_k8s_launcher.launcher import DeltaCATLauncher
from deltacat_k8s_launcher.config import (
    JobSpec,
    JobType,
    TableFormat,
    SLAConfig,
    OptimizationObjective,
    ClusterPlan,
)


def cmd_recommend(args):
    """Recommend cluster plan."""
    # Build job spec
    job_spec = JobSpec(
        job_type=JobType(args.job),
        input_path=args.input,
        output_path=args.output,
        primary_keys=args.primary_keys.split(",") if args.primary_keys else [],
        sort_keys=args.sort_keys.split(",") if args.sort_keys else None,
        table_format=TableFormat(args.table_format) if args.table_format else TableFormat.DELTACAT,
        estimated_file_count=args.estimated_files,
        estimated_total_bytes=args.estimated_bytes,
        estimated_row_count=args.estimated_rows,
        iceberg_catalog_uri=args.iceberg_catalog_uri,
        iceberg_table_name=args.iceberg_table,
    )
    
    # Build SLA config
    sla_config = SLAConfig(
        target_runtime_minutes=args.target_runtime_min,
        max_runtime_minutes=args.max_runtime_min,
        max_cost_usd=args.max_cost,
        objective=OptimizationObjective(args.optimize),
        auto_scale=args.auto_scale,
        min_workers=args.min_workers,
        max_workers=args.max_workers,
    )
    
    # Create launcher
    launcher = DeltaCATLauncher(
        image_uri=args.image_uri or os.getenv("DELTACAT_IMAGE_URI", ""),
        namespace=args.namespace,
    )
    
    # Get recommendation
    plan = launcher.recommend(job_spec, sla_config, profile_dataset=not args.no_profile)
    
    # Output
    if args.output_format == "json":
        print(json.dumps(plan.to_dict(), indent=2))
    else:
        print("\n" + "=" * 80)
        print("CLUSTER RECOMMENDATION")
        print("=" * 80)
        print(plan.explanation)
        print("\nPlan Details:")
        print(json.dumps(plan.to_dict(), indent=2))


def cmd_run(args):
    """Run a job."""
    # Build job spec
    job_spec = JobSpec(
        job_type=JobType(args.job),
        job_id=args.job_id,
        input_path=args.input,
        output_path=args.output,
        primary_keys=args.primary_keys.split(",") if args.primary_keys else [],
        sort_keys=args.sort_keys.split(",") if args.sort_keys else None,
        table_format=TableFormat(args.table_format) if args.table_format else TableFormat.DELTACAT,
        iceberg_catalog_uri=args.iceberg_catalog_uri,
        iceberg_table_name=args.iceberg_table,
    )
    
    # Build SLA config
    sla_config = SLAConfig(
        target_runtime_minutes=args.target_runtime_min,
        max_runtime_minutes=args.max_runtime_min,
        max_cost_usd=args.max_cost,
        objective=OptimizationObjective(args.optimize),
        auto_scale=args.auto_scale,
        auto_provision=args.auto_provision,
        provision_strategy=args.provision_strategy,
        min_workers=args.min_workers,
        max_workers=args.max_workers,
    )
    
    # Create launcher
    launcher = DeltaCATLauncher(
        image_uri=args.image_uri or os.getenv("DELTACAT_IMAGE_URI", ""),
        namespace=args.namespace,
        runs_dir=args.runs_dir,
        s3_runs_path=args.s3_runs_path,
    )
    
    # Get or use provided cluster plan
    if args.cluster_plan_file:
        with open(args.cluster_plan_file) as f:
            plan_data = json.load(f)
            cluster_plan = ClusterPlan.from_dict(plan_data)
    else:
        # Generate recommendation first
        cluster_plan = launcher.recommend(job_spec, sla_config)
    
    # Run job
    run_record = launcher.run(job_spec, cluster_plan, sla_config, dry_run=args.dry_run)
    
    # Output
    if args.output_format == "json":
        print(json.dumps(run_record.to_dict(), indent=2, default=str))
    else:
        print(f"\n✅ Run ID: {run_record.run_id}")
        print(f"   Status: {run_record.status.value}")
        if run_record.runtime_seconds:
            print(f"   Runtime: {run_record.runtime_seconds:.1f}s")
        if run_record.cost_usd:
            print(f"   Cost: ${run_record.cost_usd:.2f}")


def cmd_status(args):
    """Get status of a run."""
    launcher = DeltaCATLauncher(
        image_uri="",  # Not needed for status
        namespace=args.namespace,
        runs_dir=args.runs_dir,
    )
    
    run_record = launcher.get_status(args.run_id)
    
    if not run_record:
        print(f"❌ Run not found: {args.run_id}")
        sys.exit(1)
    
    if args.output_format == "json":
        print(json.dumps(run_record.to_dict(), indent=2, default=str))
    else:
        print(f"\nRun ID: {run_record.run_id}")
        print(f"Status: {run_record.status.value}")
        print(f"Created: {run_record.created_at}")
        if run_record.started_at:
            print(f"Started: {run_record.started_at}")
        if run_record.completed_at:
            print(f"Completed: {run_record.completed_at}")
        if run_record.runtime_seconds:
            print(f"Runtime: {run_record.runtime_seconds:.1f}s")


def cmd_cleanup(args):
    """Clean up job resources."""
    launcher = DeltaCATLauncher(
        image_uri="",  # Not needed for cleanup
        namespace=args.namespace,
    )
    
    launcher.cleanup(args.job_id, delete_cluster=args.delete_cluster)


def main():
    """Main CLI entry point."""
    import os
    
    parser = argparse.ArgumentParser(
        description="DeltaCAT Kubernetes Auto-Scaling Launcher",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    
    subparsers = parser.add_subparsers(dest="command", help="Command to run")
    
    # Common arguments
    def add_common_args(parser):
        parser.add_argument("--namespace", default="default", help="Kubernetes namespace")
        parser.add_argument("--image-uri", help="Docker image URI (or set DELTACAT_IMAGE_URI)")
        parser.add_argument("--output-format", choices=["text", "json"], default="text")
    
    # Recommend command
    recommend_parser = subparsers.add_parser("recommend", help="Recommend cluster plan")
    add_common_args(recommend_parser)
    recommend_parser.add_argument("--job", choices=["compaction", "conversion"], required=True)
    recommend_parser.add_argument("--input", required=True, help="Input path")
    recommend_parser.add_argument("--output", required=True, help="Output path")
    recommend_parser.add_argument("--primary-keys", help="Comma-separated primary keys")
    recommend_parser.add_argument("--sort-keys", help="Comma-separated sort keys")
    recommend_parser.add_argument("--table-format", choices=["iceberg", "delta", "deltacat"])
    recommend_parser.add_argument("--estimated-files", type=int, help="Estimated file count")
    recommend_parser.add_argument("--estimated-bytes", type=int, help="Estimated total bytes")
    recommend_parser.add_argument("--estimated-rows", type=int, help="Estimated row count")
    recommend_parser.add_argument("--iceberg-catalog-uri", help="Iceberg catalog URI")
    recommend_parser.add_argument("--iceberg-table", help="Iceberg table name")
    recommend_parser.add_argument("--target-runtime-min", type=int, help="Target runtime (minutes)")
    recommend_parser.add_argument("--max-runtime-min", type=int, help="Max runtime (minutes)")
    recommend_parser.add_argument("--max-cost", type=float, help="Max cost (USD)")
    recommend_parser.add_argument("--optimize", choices=["minimize_cost", "minimize_runtime", "balanced"], default="balanced")
    recommend_parser.add_argument("--min-workers", type=int, default=2)
    recommend_parser.add_argument("--max-workers", type=int, default=100)
    recommend_parser.add_argument("--auto-scale", action="store_true", default=True)
    recommend_parser.add_argument("--no-profile", action="store_true", help="Don't profile dataset")
    recommend_parser.set_defaults(func=cmd_recommend)
    
    # Run command
    run_parser = subparsers.add_parser("run", help="Run a job")
    add_common_args(run_parser)
    run_parser.add_argument("--job", choices=["compaction", "conversion"], required=True)
    run_parser.add_argument("--job-id", help="Job ID (auto-generated if not provided)")
    run_parser.add_argument("--input", required=True, help="Input path")
    run_parser.add_argument("--output", required=True, help="Output path")
    run_parser.add_argument("--primary-keys", help="Comma-separated primary keys")
    run_parser.add_argument("--sort-keys", help="Comma-separated sort keys")
    run_parser.add_argument("--table-format", choices=["iceberg", "delta", "deltacat"])
    run_parser.add_argument("--iceberg-catalog-uri", help="Iceberg catalog URI")
    run_parser.add_argument("--iceberg-table", help="Iceberg table name")
    run_parser.add_argument("--target-runtime-min", type=int, help="Target runtime (minutes)")
    run_parser.add_argument("--max-runtime-min", type=int, help="Max runtime (minutes)")
    run_parser.add_argument("--max-cost", type=float, help="Max cost (USD)")
    run_parser.add_argument("--optimize", choices=["minimize_cost", "minimize_runtime", "balanced"], default="balanced")
    run_parser.add_argument("--min-workers", type=int, default=2)
    run_parser.add_argument("--max-workers", type=int, default=100)
    run_parser.add_argument("--auto-scale", action="store_true", default=True)
    run_parser.add_argument("--auto-provision", action="store_true", help="Auto-provision cluster")
    run_parser.add_argument("--provision-strategy", choices=["nodegroup", "karpenter"], default="nodegroup")
    run_parser.add_argument("--cluster-plan-file", help="Use pre-computed cluster plan JSON")
    run_parser.add_argument("--runs-dir", default="runs", help="Directory for run records")
    run_parser.add_argument("--s3-runs-path", help="S3 path for run records")
    run_parser.add_argument("--dry-run", action="store_true", help="Don't actually submit")
    run_parser.set_defaults(func=cmd_run)
    
    # Status command
    status_parser = subparsers.add_parser("status", help="Get run status")
    status_parser.add_argument("run_id", help="Run ID")
    status_parser.add_argument("--namespace", default="default")
    status_parser.add_argument("--runs-dir", default="runs")
    status_parser.add_argument("--output-format", choices=["text", "json"], default="text")
    status_parser.set_defaults(func=cmd_status)
    
    # Cleanup command
    cleanup_parser = subparsers.add_parser("cleanup", help="Clean up job resources")
    cleanup_parser.add_argument("job_id", help="Job ID")
    cleanup_parser.add_argument("--namespace", default="default")
    cleanup_parser.add_argument("--delete-cluster", action="store_true", help="Also delete cluster")
    cleanup_parser.set_defaults(func=cmd_cleanup)
    
    # Parse and execute
    args = parser.parse_args()
    
    if not hasattr(args, "func"):
        parser.print_help()
        sys.exit(1)
    
    args.func(args)


if __name__ == "__main__":
    main()

