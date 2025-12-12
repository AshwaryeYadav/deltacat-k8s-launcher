"""
Run record dataclass.

Tracks job execution metadata, metrics, and outcomes.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional, Dict, Any, List
from datetime import datetime


class RunStatus(str, Enum):
    """Status of a job run."""
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass
class MetricSnapshot:
    """A snapshot of metrics at a point in time."""
    timestamp: datetime
    cpu_utilization: Optional[float] = None  # 0.0-1.0
    memory_utilization: Optional[float] = None  # 0.0-1.0
    object_store_usage_gb: Optional[float] = None
    active_tasks: Optional[int] = None
    queued_tasks: Optional[int] = None
    bytes_processed: Optional[int] = None
    files_processed: Optional[int] = None
    custom_metrics: Dict[str, Any] = field(default_factory=dict)


@dataclass
class RunRecord:
    """
    Complete record of a job run.
    
    This is written to disk/S3 and used for learning and analysis.
    """
    # Identification
    run_id: str
    job_id: str
    
    # Timestamps
    created_at: datetime
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    
    # Status
    status: RunStatus = RunStatus.PENDING
    
    # Configuration
    job_spec: Optional[Dict[str, Any]] = None
    cluster_plan: Optional[Dict[str, Any]] = None
    sla_config: Optional[Dict[str, Any]] = None
    
    # Execution details
    ray_job_name: Optional[str] = None
    kubernetes_namespace: str = "default"
    
    # Metrics
    metric_snapshots: List[MetricSnapshot] = field(default_factory=list)
    final_metrics: Dict[str, Any] = field(default_factory=dict)
    
    # Outcomes
    runtime_seconds: Optional[float] = None
    node_hours: Optional[float] = None
    cost_usd: Optional[float] = None
    peak_memory_gb: Optional[float] = None
    peak_cpu_utilization: Optional[float] = None
    
    # Errors
    error_message: Optional[str] = None
    error_traceback: Optional[str] = None
    
    # Artifacts
    log_path: Optional[str] = None
    output_path: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for JSON serialization."""
        return {
            "run_id": self.run_id,
            "job_id": self.job_id,
            "created_at": self.created_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "status": self.status.value,
            "job_spec": self.job_spec,
            "cluster_plan": self.cluster_plan,
            "sla_config": self.sla_config,
            "ray_job_name": self.ray_job_name,
            "kubernetes_namespace": self.kubernetes_namespace,
            "metric_snapshots": [
                {
                    "timestamp": m.timestamp.isoformat(),
                    "cpu_utilization": m.cpu_utilization,
                    "memory_utilization": m.memory_utilization,
                    "object_store_usage_gb": m.object_store_usage_gb,
                    "active_tasks": m.active_tasks,
                    "queued_tasks": m.queued_tasks,
                    "bytes_processed": m.bytes_processed,
                    "files_processed": m.files_processed,
                    "custom_metrics": m.custom_metrics,
                }
                for m in self.metric_snapshots
            ],
            "final_metrics": self.final_metrics,
            "runtime_seconds": self.runtime_seconds,
            "node_hours": self.node_hours,
            "cost_usd": self.cost_usd,
            "peak_memory_gb": self.peak_memory_gb,
            "peak_cpu_utilization": self.peak_cpu_utilization,
            "error_message": self.error_message,
            "error_traceback": self.error_traceback,
            "log_path": self.log_path,
            "output_path": self.output_path,
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "RunRecord":
        """Create from dictionary."""
        return cls(
            run_id=data["run_id"],
            job_id=data["job_id"],
            created_at=datetime.fromisoformat(data["created_at"]),
            started_at=datetime.fromisoformat(data["started_at"]) if data.get("started_at") else None,
            completed_at=datetime.fromisoformat(data["completed_at"]) if data.get("completed_at") else None,
            status=RunStatus(data.get("status", "pending")),
            job_spec=data.get("job_spec"),
            cluster_plan=data.get("cluster_plan"),
            sla_config=data.get("sla_config"),
            ray_job_name=data.get("ray_job_name"),
            kubernetes_namespace=data.get("kubernetes_namespace", "default"),
            metric_snapshots=[
                MetricSnapshot(
                    timestamp=datetime.fromisoformat(m["timestamp"]),
                    cpu_utilization=m.get("cpu_utilization"),
                    memory_utilization=m.get("memory_utilization"),
                    object_store_usage_gb=m.get("object_store_usage_gb"),
                    active_tasks=m.get("active_tasks"),
                    queued_tasks=m.get("queued_tasks"),
                    bytes_processed=m.get("bytes_processed"),
                    files_processed=m.get("files_processed"),
                    custom_metrics=m.get("custom_metrics", {}),
                )
                for m in data.get("metric_snapshots", [])
            ],
            final_metrics=data.get("final_metrics", {}),
            runtime_seconds=data.get("runtime_seconds"),
            node_hours=data.get("node_hours"),
            cost_usd=data.get("cost_usd"),
            peak_memory_gb=data.get("peak_memory_gb"),
            peak_cpu_utilization=data.get("peak_cpu_utilization"),
            error_message=data.get("error_message"),
            error_traceback=data.get("error_traceback"),
            log_path=data.get("log_path"),
            output_path=data.get("output_path"),
        )

