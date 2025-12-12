"""
SLA and optimization configuration.

Defines target runtime, cost constraints, and optimization objectives.
"""

from dataclasses import dataclass
from enum import Enum
from typing import Optional


class OptimizationObjective(str, Enum):
    """Optimization objective for cluster sizing."""
    MINIMIZE_COST = "minimize_cost"
    MINIMIZE_RUNTIME = "minimize_runtime"
    BALANCED = "balanced"


@dataclass
class SLAConfig:
    """
    Service Level Agreement and optimization configuration.
    
    Defines constraints and objectives for job execution.
    """
    # Time constraints
    target_runtime_minutes: Optional[int] = None  # Target completion time
    max_runtime_minutes: Optional[int] = None  # Hard deadline
    
    # Cost constraints
    max_cost_usd: Optional[float] = None  # Maximum cost budget
    cost_per_node_hour_usd: Optional[float] = None  # For cost estimation
    
    # Optimization objective
    objective: OptimizationObjective = OptimizationObjective.BALANCED
    
    # Autoscaling settings
    auto_scale: bool = True
    min_workers: int = 2
    max_workers: int = 100
    scale_up_cooldown_seconds: int = 60
    scale_down_cooldown_seconds: int = 300
    
    # Provisioning settings
    auto_provision: bool = False  # Auto-create/resize cluster
    provision_strategy: str = "nodegroup"  # "nodegroup" or "karpenter"
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return {
            "target_runtime_minutes": self.target_runtime_minutes,
            "max_runtime_minutes": self.max_runtime_minutes,
            "max_cost_usd": self.max_cost_usd,
            "cost_per_node_hour_usd": self.cost_per_node_hour_usd,
            "objective": self.objective.value,
            "auto_scale": self.auto_scale,
            "min_workers": self.min_workers,
            "max_workers": self.max_workers,
            "scale_up_cooldown_seconds": self.scale_up_cooldown_seconds,
            "scale_down_cooldown_seconds": self.scale_down_cooldown_seconds,
            "auto_provision": self.auto_provision,
            "provision_strategy": self.provision_strategy,
        }
    
    @classmethod
    def from_dict(cls, data: dict) -> "SLAConfig":
        """Create from dictionary."""
        return cls(
            target_runtime_minutes=data.get("target_runtime_minutes"),
            max_runtime_minutes=data.get("max_runtime_minutes"),
            max_cost_usd=data.get("max_cost_usd"),
            cost_per_node_hour_usd=data.get("cost_per_node_hour_usd"),
            objective=OptimizationObjective(data.get("objective", "balanced")),
            auto_scale=data.get("auto_scale", True),
            min_workers=data.get("min_workers", 2),
            max_workers=data.get("max_workers", 100),
            scale_up_cooldown_seconds=data.get("scale_up_cooldown_seconds", 60),
            scale_down_cooldown_seconds=data.get("scale_down_cooldown_seconds", 300),
            auto_provision=data.get("auto_provision", False),
            provision_strategy=data.get("provision_strategy", "nodegroup"),
        )

