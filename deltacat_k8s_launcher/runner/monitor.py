"""
Job monitor.

Monitors RayJob execution and collects status updates.
"""

import time
from typing import Optional, Callable
from deltacat_k8s_launcher.config.run_record import RunStatus
from deltacat_k8s_launcher.runner.submitter import JobSubmitter
import logging

logger = logging.getLogger(__name__)


class JobMonitor:
    """Monitors RayJob execution."""
    
    def __init__(self, submitter: JobSubmitter, poll_interval: int = 10):
        """
        Initialize job monitor.
        
        Args:
            submitter: Job submitter instance
            poll_interval: Polling interval in seconds
        """
        self.submitter = submitter
        self.poll_interval = poll_interval
    
    def wait_for_completion(
        self,
        job_id: str,
        timeout_minutes: Optional[int] = None,
        progress_callback: Optional[Callable[[dict], None]] = None,
    ) -> RunStatus:
        """
        Wait for job to complete.
        
        Args:
            job_id: Job identifier
            timeout_minutes: Maximum wait time (None = no timeout)
            progress_callback: Optional callback for status updates
        
        Returns:
            Final RunStatus
        """
        start_time = time.time()
        timeout_seconds = timeout_minutes * 60 if timeout_minutes else None
        
        logger.info(f"⏳ Monitoring job {job_id}...")
        
        while True:
            # Check timeout
            if timeout_seconds and (time.time() - start_time) > timeout_seconds:
                logger.warning(f"⏱️  Timeout waiting for job {job_id}")
                return RunStatus.FAILED
            
            # Get status
            status = self.submitter.get_status(job_id)
            if not status:
                logger.warning(f"⚠️  Could not get status for {job_id}")
                time.sleep(self.poll_interval)
                continue
            
            # Extract job status
            job_status = status.get("jobStatus", "UNKNOWN")
            deployment_status = status.get("jobDeploymentStatus", "UNKNOWN")
            
            # Call progress callback if provided
            if progress_callback:
                progress_callback({
                    "job_status": job_status,
                    "deployment_status": deployment_status,
                    "status": status,
                })
            
            logger.info(
                f"   Status: {job_status} (Cluster: {deployment_status})"
            )
            
            # Check for completion
            if job_status == "SUCCEEDED":
                logger.info(f"✅ Job {job_id} completed successfully")
                return RunStatus.SUCCEEDED
            elif job_status == "FAILED":
                logger.error(f"❌ Job {job_id} failed")
                return RunStatus.FAILED
            
            # Wait before next poll
            time.sleep(self.poll_interval)

