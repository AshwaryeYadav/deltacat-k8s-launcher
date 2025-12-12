"""
Main launcher orchestration.

Coordinates sizing, provisioning, submission, and monitoring.
"""

import json
import os
from datetime import datetime
from pathlib import Path
from typing import Optional
import logging

from deltacat_k8s_launcher.config import (
    JobSpec,
    ClusterPlan,
    SLAConfig,
    RunRecord,
    RunStatus,
)
from deltacat_k8s_launcher.sizing import DatasetProfile, HeuristicSizer
from deltacat_k8s_launcher.sizing.profiler_s3 import S3Profiler
from deltacat_k8s_launcher.runner import RayJobBuilder, JobSubmitter, JobMonitor, MetricsCollector
from deltacat_k8s_launcher.provision.base import ClusterProvisioner

logger = logging.getLogger(__name__)


class DeltaCATLauncher:
    """
    Main launcher orchestrator.
    
    Coordinates the entire job lifecycle:
    1. Profile dataset
    2. Size cluster
    3. Provision cluster (if needed)
    4. Submit job
    5. Monitor execution
    6. Collect metrics
    7. Store run record
    """
    
    def __init__(
        self,
        image_uri: str,
        namespace: str = "default",
        runs_dir: str = "runs",
        s3_runs_path: Optional[str] = None,
    ):
        """
        Initialize launcher.
        
        Args:
            image_uri: Docker image URI for Ray cluster
            namespace: Kubernetes namespace
            runs_dir: Local directory for run records
            s3_runs_path: Optional S3 path for run records
        """
        self.image_uri = image_uri
        self.namespace = namespace
        self.runs_dir = Path(runs_dir)
        self.s3_runs_path = s3_runs_path
        
        # Initialize components
        self.sizer = HeuristicSizer()
        self.profiler = S3Profiler()
        self.builder = RayJobBuilder()
        self.submitter = JobSubmitter(namespace=namespace)
        self.monitor = JobMonitor(submitter=self.submitter)
        self.provisioner: Optional[ClusterProvisioner] = None  # Lazy init
    
    def recommend(
        self,
        job_spec: JobSpec,
        sla_config: SLAConfig,
        profile_dataset: bool = True,
    ) -> ClusterPlan:
        """
        Recommend a cluster plan without executing.
        
        Args:
            job_spec: Job specification
            sla_config: SLA configuration
            profile_dataset: Whether to profile dataset (or use job_spec estimates)
        
        Returns:
            Recommended ClusterPlan
        """
        logger.info("🔍 Generating cluster recommendation...")
        
        # Profile dataset if needed
        if profile_dataset and job_spec.input_path.startswith("s3://"):
            logger.info(f"📊 Profiling dataset: {job_spec.input_path}")
            dataset_profile = self.profiler.profile(job_spec.input_path)
            
            # Update job_spec with profiled data
            if not job_spec.estimated_file_count:
                job_spec.estimated_file_count = dataset_profile.num_files
            if not job_spec.estimated_total_bytes:
                job_spec.estimated_total_bytes = dataset_profile.total_bytes
        else:
            # Create profile from job_spec estimates
            dataset_profile = DatasetProfile(
                total_bytes=job_spec.estimated_total_bytes or 0,
                num_files=job_spec.estimated_file_count or 0,
                num_partitions=0,
                schema_cols=0,
                estimated_row_count=job_spec.estimated_row_count,
                key_cardinality_hint=job_spec.key_cardinality_hint,
                primary_key_cols=job_spec.primary_keys,
                schema_complexity=job_spec.schema_complexity or "medium",
            )
        
        # Get recommendation
        plan = self.sizer.recommend(job_spec, dataset_profile, sla_config)
        
        logger.info("✅ Recommendation generated")
        logger.info(plan.explanation)
        
        return plan
    
    def run(
        self,
        job_spec: JobSpec,
        cluster_plan: ClusterPlan,
        sla_config: SLAConfig,
        dry_run: bool = False,
    ) -> RunRecord:
        """
        Run a job with the given cluster plan.
        
        Args:
            job_spec: Job specification
            cluster_plan: Cluster configuration
            sla_config: SLA configuration
            dry_run: If True, don't actually submit
        
        Returns:
            RunRecord with execution details
        """
        # Create run record
        run_id = f"{job_spec.job_id}-{datetime.now().strftime('%Y%m%d-%H%M%S')}"
        run_record = RunRecord(
            run_id=run_id,
            job_id=job_spec.job_id,
            created_at=datetime.now(),
            job_spec=job_spec.to_dict(),
            cluster_plan=cluster_plan.to_dict(),
            sla_config=sla_config.to_dict(),
            kubernetes_namespace=self.namespace,
        )
        
        logger.info(f"🚀 Starting job run: {run_id}")
        
        if dry_run:
            logger.info("🔍 DRY RUN - Not actually submitting")
            run_record.status = RunStatus.PENDING
            self._save_run_record(run_record)
            return run_record
        
        try:
            # Provision cluster if needed
            if sla_config.auto_provision:
                logger.info("🏗️  Provisioning cluster...")
                if not self.provisioner:
                    from deltacat_k8s_launcher.provision.eks_nodegroup import EKSNodeGroupProvisioner
                    self.provisioner = EKSNodeGroupProvisioner()
                
                self.provisioner.ensure_cluster_ready(cluster_plan)
            
            # Build RayJob manifest
            logger.info("📝 Building RayJob manifest...")
            manifest = self.builder.build(job_spec, cluster_plan, self.image_uri, self.namespace)
            run_record.ray_job_name = job_spec.job_id
            
            # Submit job
            logger.info(f"📤 Submitting RayJob: {job_spec.job_id}")
            success = self.submitter.submit(manifest)
            
            if not success:
                run_record.status = RunStatus.FAILED
                run_record.error_message = "Failed to submit RayJob"
                self._save_run_record(run_record)
                return run_record
            
            run_record.status = RunStatus.RUNNING
            run_record.started_at = datetime.now()
            self._save_run_record(run_record)
            
            # Start metrics collection
            metrics_collector = MetricsCollector(job_spec.job_id, self.namespace)
            
            # Monitor job
            def progress_callback(status_dict: dict):
                """Callback for progress updates."""
                snapshot = metrics_collector.collect_snapshot()
                run_record.metric_snapshots.append(snapshot)
                self._save_run_record(run_record)
            
            final_status = self.monitor.wait_for_completion(
                job_spec.job_id,
                timeout_minutes=sla_config.max_runtime_minutes,
                progress_callback=progress_callback,
            )
            
            run_record.status = final_status
            run_record.completed_at = datetime.now()
            
            # Calculate final metrics
            if run_record.started_at and run_record.completed_at:
                runtime_seconds = (
                    run_record.completed_at - run_record.started_at
                ).total_seconds()
                run_record.runtime_seconds = runtime_seconds
                run_record.node_hours = (
                    runtime_seconds / 3600 * cluster_plan.initial_nodes
                )
                
                # Estimate cost
                if cluster_plan.estimated_cost_usd:
                    run_record.cost_usd = (
                        cluster_plan.estimated_cost_usd
                        * (runtime_seconds / 3600)
                        / (cluster_plan.estimated_runtime_minutes or 60 / 60)
                    )
            
            # Get peak metrics
            peak_metrics = metrics_collector.get_peak_metrics()
            run_record.peak_cpu_utilization = peak_metrics.get("peak_cpu_utilization")
            run_record.peak_memory_gb = peak_metrics.get("peak_memory_utilization")
            run_record.final_metrics = peak_metrics
            
            # Save final record
            self._save_run_record(run_record)
            
            logger.info(f"✅ Job run complete: {run_id}")
            logger.info(f"   Status: {final_status.value}")
            logger.info(f"   Runtime: {run_record.runtime_seconds:.1f}s")
            
        except Exception as e:
            logger.error(f"❌ Job run failed: {e}", exc_info=True)
            run_record.status = RunStatus.FAILED
            run_record.error_message = str(e)
            run_record.error_traceback = str(e.__traceback__)
            run_record.completed_at = datetime.now()
            self._save_run_record(run_record)
        
        return run_record
    
    def get_status(self, run_id: str) -> Optional[RunRecord]:
        """Get status of a run."""
        run_path = self.runs_dir / run_id / "run.json"
        if not run_path.exists():
            return None
        
        with open(run_path) as f:
            data = json.load(f)
            return RunRecord.from_dict(data)
    
    def cleanup(self, job_id: str, delete_cluster: bool = False):
        """Clean up job resources."""
        logger.info(f"🧹 Cleaning up job: {job_id}")
        
        # Delete RayJob
        self.submitter.delete(job_id)
        
        # Optionally delete cluster
        if delete_cluster and self.provisioner:
            logger.info("🗑️  Deleting cluster...")
            self.provisioner.teardown()
    
    def _save_run_record(self, run_record: RunRecord):
        """Save run record to disk and optionally S3."""
        # Save locally
        run_dir = self.runs_dir / run_record.run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        
        run_path = run_dir / "run.json"
        with open(run_path, "w") as f:
            json.dump(run_record.to_dict(), f, indent=2)
        
        # Optionally save to S3
        if self.s3_runs_path:
            try:
                import boto3
                s3_client = boto3.client("s3")
                s3_key = f"{self.s3_runs_path}/{run_record.run_id}/run.json"
                s3_path_parts = s3_key.replace("s3://", "").split("/", 1)
                s3_client.put_object(
                    Bucket=s3_path_parts[0],
                    Key=s3_path_parts[1],
                    Body=json.dumps(run_record.to_dict(), indent=2),
                )
            except Exception as e:
                logger.warning(f"Failed to save to S3: {e}")

