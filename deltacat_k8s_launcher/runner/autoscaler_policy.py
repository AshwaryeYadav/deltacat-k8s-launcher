"""
Autoscaling policy implementation.

Implements dynamic scaling policies based on metrics.
"""

from typing import Dict, Any, Optional
from datetime import datetime, timedelta
from deltacat_k8s_launcher.config.run_record import MetricSnapshot
import logging

logger = logging.getLogger(__name__)


class AutoscalingPolicy:
    """
    Autoscaling policy for dynamic worker adjustment.
    
    Implements simple feedback loop:
    - Scale up if backlog high and CPU low
    - Scale down if idle for cooldown period
    """
    
    def __init__(
        self,
        min_workers: int = 2,
        max_workers: int = 100,
        scale_up_cooldown_seconds: int = 60,
        scale_down_cooldown_seconds: int = 300,
        backlog_threshold: int = 100,
        cpu_threshold: float = 0.7,
        idle_threshold: float = 0.5,
    ):
        """
        Initialize autoscaling policy.
        
        Args:
            min_workers: Minimum number of workers
            max_workers: Maximum number of workers
            scale_up_cooldown_seconds: Cooldown before scaling up again
            scale_down_cooldown_seconds: Cooldown before scaling down
            backlog_threshold: Task backlog threshold for scale-up
            cpu_threshold: CPU utilization threshold (scale up if below)
            idle_threshold: Idle worker ratio threshold (scale down if above)
        """
        self.min_workers = min_workers
        self.max_workers = max_workers
        self.scale_up_cooldown = timedelta(seconds=scale_up_cooldown_seconds)
        self.scale_down_cooldown = timedelta(seconds=scale_down_cooldown_seconds)
        self.backlog_threshold = backlog_threshold
        self.cpu_threshold = cpu_threshold
        self.idle_threshold = idle_threshold
        
        self.last_scale_up = None
        self.last_scale_down = None
        self.current_workers = min_workers
    
    def decide(
        self,
        snapshots: list[MetricSnapshot],
        current_workers: int,
    ) -> Optional[int]:
        """
        Decide on new worker count based on metrics.
        
        Args:
            snapshots: Recent metric snapshots
            current_workers: Current number of workers
        
        Returns:
            New worker count (None if no change)
        """
        if not snapshots:
            return None
        
        # Use most recent snapshot
        latest = snapshots[-1]
        
        # Check scale-up conditions
        if self._should_scale_up(latest, current_workers):
            new_count = min(self.max_workers, current_workers + self._scale_step(current_workers))
            if new_count != current_workers:
                self.last_scale_up = datetime.now()
                self.current_workers = new_count
                logger.info(f"📈 Scaling up: {current_workers} -> {new_count} workers")
                return new_count
        
        # Check scale-down conditions
        if self._should_scale_down(latest, current_workers, snapshots):
            new_count = max(self.min_workers, current_workers - self._scale_step(current_workers))
            if new_count != current_workers:
                self.last_scale_down = datetime.now()
                self.current_workers = new_count
                logger.info(f"📉 Scaling down: {current_workers} -> {new_count} workers")
                return new_count
        
        return None
    
    def _should_scale_up(self, snapshot: MetricSnapshot, current_workers: int) -> bool:
        """Check if should scale up."""
        # Cooldown check
        if self.last_scale_up:
            if datetime.now() - self.last_scale_up < self.scale_up_cooldown:
                return False
        
        # Check backlog
        if snapshot.queued_tasks and snapshot.queued_tasks > self.backlog_threshold:
            # Check CPU - scale up if CPU not saturated
            if snapshot.cpu_utilization is None or snapshot.cpu_utilization < self.cpu_threshold:
                return True
        
        return False
    
    def _should_scale_down(
        self,
        snapshot: MetricSnapshot,
        current_workers: int,
        snapshots: list[MetricSnapshot],
    ) -> bool:
        """Check if should scale down."""
        # Cooldown check
        if self.last_scale_down:
            if datetime.now() - self.last_scale_down < self.scale_down_cooldown:
                return False
        
        # Can't scale below minimum
        if current_workers <= self.min_workers:
            return False
        
        # Check if idle for cooldown period
        if len(snapshots) < 3:  # Need some history
            return False
        
        # Check recent snapshots for idle pattern
        recent = snapshots[-3:]
        all_idle = all(
            s.queued_tasks is not None
            and s.queued_tasks == 0
            and (s.cpu_utilization is None or s.cpu_utilization < 0.3)
            for s in recent
        )
        
        if all_idle:
            # Check if idle period is long enough
            if len(snapshots) >= 2:
                time_span = (snapshots[-1].timestamp - snapshots[-3].timestamp).total_seconds()
                if time_span >= self.scale_down_cooldown.total_seconds():
                    return True
        
        return False
    
    def _scale_step(self, current_workers: int) -> int:
        """Calculate scaling step size."""
        # Scale by 25% of current, minimum 1
        return max(1, int(current_workers * 0.25))

