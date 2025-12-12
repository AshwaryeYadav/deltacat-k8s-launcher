"""
Base cluster provisioner interface.

Defines the interface for cluster lifecycle management.
"""

from abc import ABC, abstractmethod
from typing import Optional
from dataclasses import dataclass
from deltacat_k8s_launcher.config.cluster_plan import ClusterPlan


@dataclass
class ClusterHandle:
    """Handle to a provisioned cluster."""
    cluster_name: str
    region: str
    nodegroup_name: Optional[str] = None
    karpenter_provisioner: Optional[str] = None


class ClusterProvisioner(ABC):
    """Abstract base class for cluster provisioners."""
    
    @abstractmethod
    def ensure_cluster_ready(self, plan: ClusterPlan) -> ClusterHandle:
        """
        Ensure cluster is ready with the specified plan.
        
        Creates or resizes cluster as needed.
        
        Args:
            plan: Cluster plan with desired configuration
        
        Returns:
            ClusterHandle for the provisioned cluster
        """
        pass
    
    @abstractmethod
    def scale(self, handle: ClusterHandle, plan: ClusterPlan):
        """
        Scale cluster to match plan.
        
        Args:
            handle: Cluster handle
            plan: New cluster plan
        """
        pass
    
    @abstractmethod
    def teardown(self, handle: Optional[ClusterHandle] = None):
        """
        Tear down cluster.
        
        Args:
            handle: Optional cluster handle (if None, tears down default)
        """
        pass

