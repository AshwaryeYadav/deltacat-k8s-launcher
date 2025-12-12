"""
Metrics collector.

Collects metrics from Ray, Kubernetes, and application levels.
"""

import time
from datetime import datetime
from typing import Dict, Any, List, Optional
from deltacat_k8s_launcher.config.run_record import MetricSnapshot
import logging

logger = logging.getLogger(__name__)


class MetricsCollector:
    """Collects metrics from multiple sources."""
    
    def __init__(self, job_id: str, namespace: str = "default"):
        """
        Initialize metrics collector.
        
        Args:
            job_id: Job identifier
            namespace: Kubernetes namespace
        """
        self.job_id = job_id
        self.namespace = namespace
        self.snapshots: List[MetricSnapshot] = []
    
    def collect_snapshot(self) -> MetricSnapshot:
        """
        Collect a metrics snapshot from all sources.
        
        Returns:
            MetricSnapshot with current metrics
        """
        snapshot = MetricSnapshot(timestamp=datetime.now())
        
        # Collect Kubernetes metrics
        k8s_metrics = self._collect_kubernetes_metrics()
        snapshot.cpu_utilization = k8s_metrics.get("cpu_utilization")
        snapshot.memory_utilization = k8s_metrics.get("memory_utilization")
        
        # Collect Ray metrics
        ray_metrics = self._collect_ray_metrics()
        snapshot.object_store_usage_gb = ray_metrics.get("object_store_usage_gb")
        snapshot.active_tasks = ray_metrics.get("active_tasks")
        snapshot.queued_tasks = ray_metrics.get("queued_tasks")
        
        # Collect application metrics
        app_metrics = self._collect_application_metrics()
        snapshot.bytes_processed = app_metrics.get("bytes_processed")
        snapshot.files_processed = app_metrics.get("files_processed")
        snapshot.custom_metrics = app_metrics.get("custom_metrics", {})
        
        self.snapshots.append(snapshot)
        return snapshot
    
    def _collect_kubernetes_metrics(self) -> Dict[str, Any]:
        """Collect metrics from Kubernetes."""
        try:
            from kubernetes import client, config
            
            try:
                config.load_kube_config()
            except:
                config.load_incluster_config()
            
            core_api = client.CoreV1Api()
            metrics_api = client.CustomObjectsApi()
            
            # Get pods for this job
            pods = core_api.list_namespaced_pod(
                namespace=self.namespace,
                label_selector=f"ray.io/job-id={self.job_id}",
            )
            
            if not pods.items:
                return {}
            
            # Aggregate CPU and memory usage
            total_cpu_request = 0
            total_memory_request = 0
            total_cpu_usage = 0
            total_memory_usage = 0
            
            for pod in pods.items:
                # Get resource requests
                for container in pod.spec.containers:
                    if container.resources and container.resources.requests:
                        if "cpu" in container.resources.requests:
                            cpu_str = container.resources.requests["cpu"]
                            total_cpu_request += self._parse_cpu(cpu_str)
                        if "memory" in container.resources.requests:
                            mem_str = container.resources.requests["memory"]
                            total_memory_request += self._parse_memory(mem_str)
            
            # Calculate utilization (simplified - would need metrics server for real usage)
            cpu_util = (
                total_cpu_usage / total_cpu_request
                if total_cpu_request > 0
                else None
            )
            mem_util = (
                total_memory_usage / total_memory_request
                if total_memory_request > 0
                else None
            )
            
            return {
                "cpu_utilization": cpu_util,
                "memory_utilization": mem_util,
            }
        except Exception as e:
            logger.warning(f"Failed to collect Kubernetes metrics: {e}")
            return {}
    
    def _collect_ray_metrics(self) -> Dict[str, Any]:
        """Collect metrics from Ray (if accessible)."""
        try:
            import ray
            
            if not ray.is_initialized():
                return {}
            
            # Get cluster resources
            cluster_resources = ray.cluster_resources()
            available_resources = ray.available_resources()
            
            object_store_total = cluster_resources.get("object_store_memory", 0)
            object_store_available = available_resources.get("object_store_memory", 0)
            object_store_used = object_store_total - object_store_available
            
            return {
                "object_store_usage_gb": object_store_used / (1024 ** 3),
                "active_tasks": None,  # Would need Ray State API
                "queued_tasks": None,  # Would need Ray State API
            }
        except Exception as e:
            logger.warning(f"Failed to collect Ray metrics: {e}")
            return {}
    
    def _collect_application_metrics(self) -> Dict[str, Any]:
        """Collect application-level metrics."""
        # This would be populated by the job entrypoint
        # For now, return empty
        return {}
    
    def _parse_cpu(self, cpu_str: str) -> float:
        """Parse CPU string to float."""
        if cpu_str.endswith("m"):
            return float(cpu_str[:-1]) / 1000
        return float(cpu_str)
    
    def _parse_memory(self, mem_str: str) -> float:
        """Parse memory string to bytes."""
        multipliers = {
            "Ki": 1024,
            "Mi": 1024 ** 2,
            "Gi": 1024 ** 3,
            "Ti": 1024 ** 4,
        }
        
        for suffix, multiplier in multipliers.items():
            if mem_str.endswith(suffix):
                return float(mem_str[:-2]) * multiplier
        
        # Assume bytes if no suffix
        return float(mem_str)
    
    def get_all_snapshots(self) -> List[MetricSnapshot]:
        """Get all collected snapshots."""
        return self.snapshots
    
    def get_peak_metrics(self) -> Dict[str, Any]:
        """Calculate peak metrics from all snapshots."""
        if not self.snapshots:
            return {}
        
        return {
            "peak_cpu_utilization": max(
                (s.cpu_utilization for s in self.snapshots if s.cpu_utilization),
                default=None,
            ),
            "peak_memory_utilization": max(
                (s.memory_utilization for s in self.snapshots if s.memory_utilization),
                default=None,
            ),
            "peak_object_store_gb": max(
                (s.object_store_usage_gb for s in self.snapshots if s.object_store_usage_gb),
                default=None,
            ),
        }

