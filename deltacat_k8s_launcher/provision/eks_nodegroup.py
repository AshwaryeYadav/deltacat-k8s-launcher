"""
EKS Node Group provisioner.

Manages EKS clusters using managed node groups.
"""

import subprocess
import time
import logging
from typing import Optional

from deltacat_k8s_launcher.provision.base import ClusterProvisioner, ClusterHandle
from deltacat_k8s_launcher.config.cluster_plan import ClusterPlan

logger = logging.getLogger(__name__)


class EKSNodeGroupProvisioner(ClusterProvisioner):
    """EKS cluster provisioner using managed node groups."""
    
    def __init__(
        self,
        cluster_name: str = "deltacat-cluster",
        region: str = "us-east-1",
    ):
        """
        Initialize EKS provisioner.
        
        Args:
            cluster_name: EKS cluster name
            region: AWS region
        """
        self.cluster_name = cluster_name
        self.region = region
        self.handle: Optional[ClusterHandle] = None
    
    def ensure_cluster_ready(self, plan: ClusterPlan) -> ClusterHandle:
        """Ensure cluster is ready with the specified plan."""
        logger.info(f"🏗️  Ensuring cluster ready: {self.cluster_name}")
        
        # Check if cluster exists
        if not self._cluster_exists():
            logger.info("📦 Creating EKS cluster...")
            self._create_cluster(plan)
        else:
            logger.info("✅ Cluster exists, checking node group...")
            self._ensure_nodegroup(plan)
        
        # Wait for nodes to be ready
        logger.info("⏳ Waiting for nodes to be ready...")
        self._wait_for_nodes_ready(plan.initial_nodes)
        
        # Ensure KubeRay operator
        self._ensure_kuberay_operator()
        
        self.handle = ClusterHandle(
            cluster_name=self.cluster_name,
            region=self.region,
            nodegroup_name=f"{self.cluster_name}-nodegroup",
        )
        
        return self.handle
    
    def scale(self, handle: ClusterHandle, plan: ClusterPlan):
        """Scale cluster to match plan."""
        logger.info(f"📈 Scaling cluster to {plan.initial_nodes} nodes...")
        
        # Update node group size
        subprocess.run(
            [
                "eksctl", "scale", "nodegroup",
                "--cluster", handle.cluster_name,
                "--name", handle.nodegroup_name or f"{handle.cluster_name}-nodegroup",
                "--nodes", str(plan.initial_nodes),
                "--region", handle.region,
            ],
            check=True,
        )
        
        # Wait for scaling
        self._wait_for_nodes_ready(plan.initial_nodes)
    
    def teardown(self, handle: Optional[ClusterHandle] = None):
        """Tear down cluster."""
        cluster_name = (handle.cluster_name if handle else self.cluster_name) or self.cluster_name
        
        logger.info(f"🗑️  Tearing down cluster: {cluster_name}")
        
        subprocess.run(
            [
                "eksctl", "delete", "cluster",
                "--name", cluster_name,
                "--region", self.region,
            ],
            check=False,  # Don't fail if cluster doesn't exist
        )
    
    def _cluster_exists(self) -> bool:
        """Check if cluster exists."""
        try:
            result = subprocess.run(
                ["eksctl", "get", "cluster", "--name", self.cluster_name, "--region", self.region],
                capture_output=True,
                check=False,
            )
            return result.returncode == 0
        except FileNotFoundError:
            logger.warning("eksctl not found - assuming cluster exists")
            return True
    
    def _create_cluster(self, plan: ClusterPlan):
        """Create EKS cluster."""
        cmd = [
            "eksctl", "create", "cluster",
            "--name", self.cluster_name,
            "--region", self.region,
            "--node-type", plan.instance_type,
            "--nodes", str(plan.initial_nodes),
            "--nodes-min", str(plan.min_nodes),
            "--nodes-max", str(plan.max_nodes),
            "--with-oidc",
            "--managed",
        ]
        
        subprocess.run(cmd, check=True)
        
        # Update kubeconfig
        subprocess.run(
            ["aws", "eks", "update-kubeconfig", "--name", self.cluster_name, "--region", self.region],
            check=True,
        )
    
    def _ensure_nodegroup(self, plan: ClusterPlan):
        """Ensure node group exists with correct size."""
        nodegroup_name = f"{self.cluster_name}-nodegroup"
        
        # Check if nodegroup exists
        try:
            subprocess.run(
                ["eksctl", "get", "nodegroup", "--cluster", self.cluster_name, "--name", nodegroup_name, "--region", self.region],
                capture_output=True,
                check=True,
            )
            # Nodegroup exists, scale if needed
            self.scale(
                ClusterHandle(cluster_name=self.cluster_name, region=self.region, nodegroup_name=nodegroup_name),
                plan,
            )
        except subprocess.CalledProcessError:
            # Nodegroup doesn't exist, create it
            subprocess.run(
                [
                    "eksctl", "create", "nodegroup",
                    "--cluster", self.cluster_name,
                    "--name", nodegroup_name,
                    "--node-type", plan.instance_type,
                    "--nodes", str(plan.initial_nodes),
                    "--nodes-min", str(plan.min_nodes),
                    "--nodes-max", str(plan.max_nodes),
                    "--region", self.region,
                ],
                check=True,
            )
    
    def _wait_for_nodes_ready(self, expected_nodes: int, timeout_minutes: int = 15):
        """Wait for nodes to be ready."""
        import subprocess
        import time
        
        start_time = time.time()
        timeout_seconds = timeout_minutes * 60
        
        while time.time() - start_time < timeout_seconds:
            try:
                result = subprocess.run(
                    ["kubectl", "get", "nodes", "--no-headers"],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                
                ready_nodes = sum(1 for line in result.stdout.split("\n") if "Ready" in line)
                
                if ready_nodes >= expected_nodes:
                    logger.info(f"✅ {ready_nodes} nodes ready")
                    return
                
                logger.info(f"⏳ {ready_nodes}/{expected_nodes} nodes ready...")
                time.sleep(10)
            except Exception as e:
                logger.warning(f"Error checking nodes: {e}")
                time.sleep(10)
        
        raise TimeoutError(f"Nodes not ready after {timeout_minutes} minutes")
    
    def _ensure_kuberay_operator(self):
        """Ensure KubeRay operator is installed."""
        import subprocess
        
        # Check if operator exists
        try:
            subprocess.run(
                ["kubectl", "get", "crd", "rayjobs.ray.io"],
                capture_output=True,
                check=True,
            )
            logger.info("✅ KubeRay operator already installed")
            return
        except subprocess.CalledProcessError:
            pass
        
        # Install operator
        logger.info("📦 Installing KubeRay operator...")
        subprocess.run(
            [
                "kubectl", "create", "-f",
                "https://raw.githubusercontent.com/ray-project/kuberay/master/ray-operator/config/default/bases/ray-operator.yaml",
            ],
            check=True,
        )
        
        # Wait for operator to be ready
        import time
        for _ in range(30):
            try:
                subprocess.run(
                    ["kubectl", "wait", "--for=condition=ready", "pod", "-l", "app.kubernetes.io/name=kuberay-operator", "-n", "ray-system", "--timeout=90s"],
                    check=True,
                )
                logger.info("✅ KubeRay operator ready")
                return
            except subprocess.CalledProcessError:
                time.sleep(2)
        
        logger.warning("⚠️  KubeRay operator installation may not be complete")

