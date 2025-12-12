"""
Cluster plan dataclass.

Defines the recommended cluster configuration (instance types, node counts, resources).
"""

from dataclasses import dataclass, field
from typing import List, Optional, Dict, Any


@dataclass
class ClusterPlan:
    """
    Recommended cluster configuration for a job.
    
    This is the output of the sizing engine and input to the provisioner.
    """
    # Instance configuration
    instance_type: str  # e.g., "m5.2xlarge"
    instance_types: Optional[List[str]] = None  # For mixed instance groups
    
    # Node counts
    min_nodes: int = 1
    max_nodes: int = 10
    initial_nodes: int = 2
    
    # Ray worker configuration
    num_workers: int = 2
    worker_cpu: int = 2  # CPUs per worker
    worker_memory_gb: int = 4  # Memory per worker in GB
    
    # Ray head configuration
    head_cpu: int = 1
    head_memory_gb: int = 2
    
    # Object store configuration
    object_store_memory_gb: Optional[int] = None  # Per node
    
    # Storage configuration
    ephemeral_storage_gb: Optional[int] = None
    spill_to_disk: bool = True
    spill_path: Optional[str] = None
    
    # Estimated metrics
    estimated_runtime_minutes: Optional[float] = None
    estimated_cost_usd: Optional[float] = None
    estimated_node_hours: Optional[float] = None
    
    # Explanation (for explainability)
    explanation: Optional[str] = None
    sizing_metadata: Dict[str, Any] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            "instance_type": self.instance_type,
            "instance_types": self.instance_types,
            "min_nodes": self.min_nodes,
            "max_nodes": self.max_nodes,
            "initial_nodes": self.initial_nodes,
            "num_workers": self.num_workers,
            "worker_cpu": self.worker_cpu,
            "worker_memory_gb": self.worker_memory_gb,
            "head_cpu": self.head_cpu,
            "head_memory_gb": self.head_memory_gb,
            "object_store_memory_gb": self.object_store_memory_gb,
            "ephemeral_storage_gb": self.ephemeral_storage_gb,
            "spill_to_disk": self.spill_to_disk,
            "spill_path": self.spill_path,
            "estimated_runtime_minutes": self.estimated_runtime_minutes,
            "estimated_cost_usd": self.estimated_cost_usd,
            "estimated_node_hours": self.estimated_node_hours,
            "explanation": self.explanation,
            "sizing_metadata": self.sizing_metadata,
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ClusterPlan":
        """Create from dictionary."""
        return cls(
            instance_type=data["instance_type"],
            instance_types=data.get("instance_types"),
            min_nodes=data.get("min_nodes", 1),
            max_nodes=data.get("max_nodes", 10),
            initial_nodes=data.get("initial_nodes", 2),
            num_workers=data.get("num_workers", 2),
            worker_cpu=data.get("worker_cpu", 2),
            worker_memory_gb=data.get("worker_memory_gb", 4),
            head_cpu=data.get("head_cpu", 1),
            head_memory_gb=data.get("head_memory_gb", 2),
            object_store_memory_gb=data.get("object_store_memory_gb"),
            ephemeral_storage_gb=data.get("ephemeral_storage_gb"),
            spill_to_disk=data.get("spill_to_disk", True),
            spill_path=data.get("spill_path"),
            estimated_runtime_minutes=data.get("estimated_runtime_minutes"),
            estimated_cost_usd=data.get("estimated_cost_usd"),
            estimated_node_hours=data.get("estimated_node_hours"),
            explanation=data.get("explanation"),
            sizing_metadata=data.get("sizing_metadata", {}),
        )

