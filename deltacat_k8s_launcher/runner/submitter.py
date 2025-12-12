"""
Job submitter.

Submits RayJob CRDs to Kubernetes and manages job lifecycle.
"""

from kubernetes import client, config
from kubernetes.client.rest import ApiException
from typing import Optional
import logging

logger = logging.getLogger(__name__)


class JobSubmitter:
    """Submits and manages RayJobs in Kubernetes."""
    
    def __init__(self, namespace: str = "default"):
        """
        Initialize job submitter.
        
        Args:
            namespace: Kubernetes namespace
        """
        self.namespace = namespace
        
        # Load kube config
        try:
            config.load_kube_config()
        except config.ConfigException:
            config.load_incluster_config()
        
        self.custom_api = client.CustomObjectsApi()
        self.core_api = client.CoreV1Api()
    
    def submit(self, manifest: dict) -> bool:
        """
        Submit a RayJob to Kubernetes.
        
        Args:
            manifest: RayJob CRD manifest
        
        Returns:
            True if submission successful
        """
        try:
            self.custom_api.create_namespaced_custom_object(
                group="ray.io",
                version="v1",
                namespace=self.namespace,
                plural="rayjobs",
                body=manifest,
            )
            logger.info(f"✅ Submitted RayJob: {manifest['metadata']['name']}")
            return True
        except ApiException as e:
            logger.error(f"❌ Failed to submit RayJob: {e}")
            return False
    
    def get_status(self, job_id: str) -> Optional[dict]:
        """
        Get current status of a RayJob.
        
        Args:
            job_id: Job identifier
        
        Returns:
            Status dictionary or None if not found
        """
        try:
            resource = self.custom_api.get_namespaced_custom_object(
                group="ray.io",
                version="v1",
                namespace=self.namespace,
                plural="rayjobs",
                name=job_id,
            )
            return resource.get("status", {})
        except ApiException as e:
            logger.warning(f"Failed to get status for {job_id}: {e}")
            return None
    
    def delete(self, job_id: str) -> bool:
        """
        Delete a RayJob.
        
        Args:
            job_id: Job identifier
        
        Returns:
            True if deletion successful
        """
        try:
            self.custom_api.delete_namespaced_custom_object(
                group="ray.io",
                version="v1",
                namespace=self.namespace,
                plural="rayjobs",
                name=job_id,
            )
            logger.info(f"✅ Deleted RayJob: {job_id}")
            return True
        except ApiException as e:
            logger.error(f"❌ Failed to delete RayJob: {e}")
            return False

