"""
RayJob manifest builder.

Builds RayJob CRD manifests from job specs and cluster plans.
"""

from typing import Dict, Any
from deltacat_k8s_launcher.config.job_spec import JobSpec
from deltacat_k8s_launcher.config.cluster_plan import ClusterPlan


class RayJobBuilder:
    """Builds RayJob CRD manifests."""
    
    def build(
        self,
        job_spec: JobSpec,
        cluster_plan: ClusterPlan,
        image_uri: str,
        namespace: str = "default",
    ) -> Dict[str, Any]:
        """
        Build a RayJob CRD manifest.
        
        Args:
            job_spec: Job specification
            cluster_plan: Cluster configuration
            image_uri: Docker image URI
            namespace: Kubernetes namespace
        
        Returns:
            RayJob CRD manifest dictionary
        """
        # Build command based on job type
        command = self._build_command(job_spec)
        
        # Build Ray cluster spec
        ray_cluster_spec = {
            "rayVersion": "2.9.0",
            "headGroupSpec": {
                "rayStartParams": {"dashboard-host": "0.0.0.0"},
                "template": {
                    "spec": {
                        "containers": [
                            {
                                "name": "ray-head",
                                "image": image_uri,
                                "resources": {
                                    "requests": {
                                        "cpu": str(cluster_plan.head_cpu),
                                        "memory": f"{cluster_plan.head_memory_gb}Gi",
                                    },
                                    "limits": {
                                        "cpu": str(cluster_plan.head_cpu),
                                        "memory": f"{cluster_plan.head_memory_gb}Gi",
                                    },
                                },
                            }
                        ],
                    }
                },
            },
            "workerGroupSpecs": [
                {
                    "replicas": cluster_plan.num_workers,
                    "minReplicas": cluster_plan.num_workers,
                    "maxReplicas": cluster_plan.max_nodes * 4,  # Allow autoscaling
                    "groupName": "worker-group",
                    "rayStartParams": {},
                    "template": {
                        "spec": {
                            "containers": [
                                {
                                    "name": "ray-worker",
                                    "image": image_uri,
                                    "resources": {
                                        "requests": {
                                            "cpu": str(cluster_plan.worker_cpu),
                                            "memory": f"{cluster_plan.worker_memory_gb}Gi",
                                        },
                                        "limits": {
                                            "cpu": str(cluster_plan.worker_cpu),
                                            "memory": f"{cluster_plan.worker_memory_gb}Gi",
                                        },
                                    },
                                }
                            ],
                        }
                    },
                }
            ],
        }
        
        # Add object store memory if specified
        if cluster_plan.object_store_memory_gb:
            # Object store memory is typically configured via Ray start params
            # This would need to be passed through rayStartParams
        
        # Build complete manifest
        manifest = {
            "apiVersion": "ray.io/v1",
            "kind": "RayJob",
            "metadata": {
                "name": job_spec.job_id,
                "namespace": namespace,
                "labels": {
                    "job-type": job_spec.job_type.value,
                    "managed-by": "deltacat-k8s-launcher",
                },
            },
            "spec": {
                "shutdownAfterJobFinishes": True,
                "entrypoint": command,
                "rayClusterSpec": ray_cluster_spec,
            },
        }
        
        return manifest
    
    def _build_command(self, job_spec: JobSpec) -> str:
        """Build the command to execute in the Ray cluster."""
        if job_spec.job_type.value == "compaction":
            return self._build_compaction_command(job_spec)
        elif job_spec.job_type.value == "conversion":
            return self._build_conversion_command(job_spec)
        else:
            raise ValueError(f"Unknown job type: {job_spec.job_type}")
    
    def _build_compaction_command(self, job_spec: JobSpec) -> str:
        """Build compaction command."""
        cmd_parts = [
            "python -m deltacat_k8s_launcher.jobs.compaction_entrypoint",
            f"--input {job_spec.input_path}",
            f"--output {job_spec.output_path}",
        ]
        
        if job_spec.primary_keys:
            cmd_parts.append(f"--primary-keys {','.join(job_spec.primary_keys)}")
        
        if job_spec.sort_keys:
            cmd_parts.append(f"--sort-keys {','.join(job_spec.sort_keys)}")
        
        if job_spec.partition_keys:
            cmd_parts.append(f"--partition-keys {','.join(job_spec.partition_keys)}")
        
        return " ".join(cmd_parts)
    
    def _build_conversion_command(self, job_spec: JobSpec) -> str:
        """Build conversion command."""
        cmd_parts = [
            "python -m deltacat_k8s_launcher.jobs.conversion_entrypoint",
            f"--input {job_spec.input_path}",
            f"--output {job_spec.output_path}",
        ]
        
        if job_spec.primary_keys:
            cmd_parts.append(f"--primary-keys {','.join(job_spec.primary_keys)}")
        
        if job_spec.table_format:
            cmd_parts.append(f"--table-format {job_spec.table_format.value}")
        
        if job_spec.iceberg_catalog_uri:
            cmd_parts.append(f"--iceberg-catalog-uri {job_spec.iceberg_catalog_uri}")
        
        if job_spec.iceberg_table_name:
            cmd_parts.append(f"--iceberg-table {job_spec.iceberg_table_name}")
        
        return " ".join(cmd_parts)

