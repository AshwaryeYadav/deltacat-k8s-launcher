"""
Heuristic-based cluster sizing engine.

Provides initial cluster size recommendations based on dataset characteristics
and job requirements without requiring ML models.
"""

from typing import Dict, Any
from deltacat_k8s_launcher.config.cluster_plan import ClusterPlan
from deltacat_k8s_launcher.config.job_spec import JobSpec
from deltacat_k8s_launcher.config.sla_config import SLAConfig, OptimizationObjective
from deltacat_k8s_launcher.sizing.profile import DatasetProfile


class HeuristicSizer:
    """
    Heuristic-based cluster sizing engine.
    
    Uses rule-based logic to recommend cluster configurations based on:
    - Dataset size and characteristics
    - Job type (compaction vs conversion)
    - SLA requirements (runtime, cost)
    - Optimization objective
    """
    
    # Instance type families and their characteristics
    INSTANCE_FAMILIES = {
        "m": {"cpu": 2, "memory_gb": 8, "balanced": True},
        "c": {"cpu": 2, "memory_gb": 4, "compute_optimized": True},
        "r": {"cpu": 2, "memory_gb": 16, "memory_optimized": True},
    }
    
    # Instance type specs (CPU, memory in GB, approximate cost per hour)
    INSTANCE_SPECS = {
        "t3.medium": {"cpu": 2, "memory_gb": 4, "cost_per_hour": 0.0416},
        "t3.large": {"cpu": 2, "memory_gb": 8, "cost_per_hour": 0.0832},
        "m5.large": {"cpu": 2, "memory_gb": 8, "cost_per_hour": 0.096},
        "m5.xlarge": {"cpu": 4, "memory_gb": 16, "cost_per_hour": 0.192},
        "m5.2xlarge": {"cpu": 8, "memory_gb": 32, "cost_per_hour": 0.384},
        "m5.4xlarge": {"cpu": 16, "memory_gb": 64, "cost_per_hour": 0.768},
        "c5.xlarge": {"cpu": 4, "memory_gb": 8, "cost_per_hour": 0.17},
        "c5.2xlarge": {"cpu": 8, "memory_gb": 16, "cost_per_hour": 0.34},
        "r5.xlarge": {"cpu": 4, "memory_gb": 32, "cost_per_hour": 0.252},
        "r5.2xlarge": {"cpu": 8, "memory_gb": 64, "cost_per_hour": 0.504},
        "r6i.4xlarge": {"cpu": 16, "memory_gb": 128, "cost_per_hour": 1.008},
    }
    
    def recommend(
        self,
        job_spec: JobSpec,
        dataset_profile: DatasetProfile,
        sla_config: SLAConfig,
    ) -> ClusterPlan:
        """
        Recommend a cluster plan based on job and dataset characteristics.
        
        Args:
            job_spec: Job specification
            dataset_profile: Dataset characteristics
            sla_config: SLA and optimization requirements
        
        Returns:
            ClusterPlan with recommended configuration
        """
        # Step 1: Determine parallelism target
        target_tasks = self._calculate_target_tasks(dataset_profile, job_spec)
        
        # Step 2: Estimate per-task memory requirements
        per_task_memory_gb = self._estimate_per_task_memory(
            job_spec, dataset_profile
        )
        
        # Step 3: Choose instance type family
        instance_family = self._choose_instance_family(
            per_task_memory_gb, sla_config.objective
        )
        
        # Step 4: Select specific instance type
        instance_type = self._select_instance_type(
            instance_family,
            per_task_memory_gb,
            target_tasks,
            sla_config,
        )
        
        # Step 5: Calculate worker count
        num_workers = self._calculate_worker_count(
            target_tasks, instance_type, sla_config
        )
        
        # Step 6: Calculate node count
        nodes = self._calculate_node_count(num_workers, instance_type)
        
        # Step 7: Calculate resource per worker
        worker_cpu, worker_memory_gb = self._calculate_worker_resources(
            instance_type, num_workers, nodes
        )
        
        # Step 8: Estimate runtime and cost
        estimated_runtime, estimated_cost = self._estimate_metrics(
            dataset_profile, nodes, instance_type, sla_config
        )
        
        # Step 9: Generate explanation
        explanation = self._generate_explanation(
            instance_type,
            nodes,
            num_workers,
            target_tasks,
            per_task_memory_gb,
            estimated_runtime,
            estimated_cost,
        )
        
        return ClusterPlan(
            instance_type=instance_type,
            min_nodes=max(1, nodes // 2),
            max_nodes=nodes * 2,
            initial_nodes=nodes,
            num_workers=num_workers,
            worker_cpu=worker_cpu,
            worker_memory_gb=worker_memory_gb,
            head_cpu=1,
            head_memory_gb=2,
            object_store_memory_gb=self._calculate_object_store_memory(
                instance_type
            ),
            estimated_runtime_minutes=estimated_runtime,
            estimated_cost_usd=estimated_cost,
            estimated_node_hours=estimated_runtime / 60 * nodes,
            explanation=explanation,
            sizing_metadata={
                "target_tasks": target_tasks,
                "per_task_memory_gb": per_task_memory_gb,
                "instance_family": instance_family,
            },
        )
    
    def _calculate_target_tasks(
        self, profile: DatasetProfile, job_spec: JobSpec
    ) -> int:
        """Calculate target number of parallel tasks."""
        # Base parallelism on file count
        files_per_task = 10  # Process ~10 files per task
        target = max(200, min(5000, profile.num_files // files_per_task))
        
        # Adjust based on job type
        if job_spec.job_type.value == "conversion":
            # Conversion may need more parallelism for joins
            target = int(target * 1.5)
        
        return target
    
    def _estimate_per_task_memory(
        self, job_spec: JobSpec, profile: DatasetProfile
    ) -> float:
        """Estimate memory needed per task in GB."""
        # Base memory from file size
        if profile.avg_file_size:
            # Assume we need 2-3x file size in memory for processing
            base_memory_bytes = profile.avg_file_size * 2.5
        else:
            # Fallback: estimate from total size / files
            base_memory_bytes = (profile.total_bytes / max(profile.num_files, 1)) * 2.5
        
        # Adjust for job type
        if job_spec.job_type.value == "compaction":
            # Compaction needs memory for merging
            multiplier = 1.5
        elif job_spec.job_type.value == "conversion":
            # Conversion needs memory for joins/deduplication
            multiplier = 2.0
        else:
            multiplier = 1.0
        
        # Adjust for schema complexity
        if profile.schema_complexity == "complex":
            multiplier *= 1.3
        elif profile.schema_complexity == "simple":
            multiplier *= 0.8
        
        memory_gb = (base_memory_bytes * multiplier) / (1024 ** 3)
        
        # Clamp to reasonable range
        return max(1.0, min(64.0, memory_gb))
    
    def _choose_instance_family(
        self, per_task_memory_gb: float, objective: OptimizationObjective
    ) -> str:
        """Choose instance family based on memory needs and objective."""
        if per_task_memory_gb > 32:
            return "r"  # Memory-optimized
        elif objective == OptimizationObjective.MINIMIZE_COST:
            return "c"  # Compute-optimized (cheaper)
        elif objective == OptimizationObjective.MINIMIZE_RUNTIME:
            return "m"  # Balanced (good for parallelism)
        else:
            return "m"  # Balanced default
    
    def _select_instance_type(
        self,
        family: str,
        per_task_memory_gb: float,
        target_tasks: int,
        sla_config: SLAConfig,
    ) -> str:
        """Select specific instance type."""
        # Filter by family
        candidates = {
            k: v
            for k, v in self.INSTANCE_SPECS.items()
            if k.startswith(family) or (family == "m" and k.startswith("t3"))
        }
        
        # Find instance that can handle memory requirements
        # Each worker needs per_task_memory_gb
        # Assume we can run 2-4 workers per node (depending on instance)
        suitable = []
        for inst_type, spec in candidates.items():
            workers_per_node = min(
                4, spec["memory_gb"] // max(per_task_memory_gb, 1)
            )
            if workers_per_node >= 1:
                suitable.append((inst_type, spec, workers_per_node))
        
        if not suitable:
            # Fallback to largest available
            return "m5.4xlarge"
        
        # Choose based on objective
        if sla_config.objective == OptimizationObjective.MINIMIZE_COST:
            # Choose smallest suitable instance
            suitable.sort(key=lambda x: x[1]["cost_per_hour"])
            return suitable[0][0]
        elif sla_config.objective == OptimizationObjective.MINIMIZE_RUNTIME:
            # Choose larger instance for more parallelism
            suitable.sort(key=lambda x: x[1]["cpu"], reverse=True)
            return suitable[0][0]
        else:
            # Balanced: choose mid-range
            suitable.sort(key=lambda x: x[1]["cpu"])
            mid = len(suitable) // 2
            return suitable[mid][0]
    
    def _calculate_worker_count(
        self, target_tasks: int, instance_type: str, sla_config: SLAConfig
    ) -> int:
        """Calculate number of Ray workers needed."""
        spec = self.INSTANCE_SPECS[instance_type]
        
        # Assume each worker can handle ~10 concurrent tasks
        tasks_per_worker = 10
        workers = max(
            sla_config.min_workers,
            min(sla_config.max_workers, (target_tasks // tasks_per_worker) + 1),
        )
        
        return workers
    
    def _calculate_node_count(self, num_workers: int, instance_type: str) -> int:
        """Calculate number of nodes needed."""
        spec = self.INSTANCE_SPECS[instance_type]
        
        # Assume 2-4 workers per node (depending on instance size)
        workers_per_node = min(4, max(2, spec["cpu"] // 2))
        nodes = max(1, (num_workers // workers_per_node) + 1)
        
        return nodes
    
    def _calculate_worker_resources(
        self, instance_type: str, num_workers: int, num_nodes: int
    ) -> tuple[int, int]:
        """Calculate CPU and memory per worker."""
        spec = self.INSTANCE_SPECS[instance_type]
        
        # Distribute resources across workers
        workers_per_node = num_workers // num_nodes if num_nodes > 0 else num_workers
        workers_per_node = max(1, workers_per_node)
        
        # Reserve some resources for system/head
        available_cpu = spec["cpu"] - 1  # Reserve 1 CPU for system
        available_memory = spec["memory_gb"] - 2  # Reserve 2GB for system
        
        worker_cpu = max(1, available_cpu // workers_per_node)
        worker_memory = max(1, int(available_memory // workers_per_node))
        
        return worker_cpu, worker_memory
    
    def _calculate_object_store_memory(self, instance_type: str) -> int:
        """Calculate object store memory per node in GB."""
        spec = self.INSTANCE_SPECS[instance_type]
        # Allocate ~30% of memory to object store
        return int(spec["memory_gb"] * 0.3)
    
    def _estimate_metrics(
        self,
        profile: DatasetProfile,
        nodes: int,
        instance_type: str,
        sla_config: SLAConfig,
    ) -> tuple[float, float]:
        """Estimate runtime and cost."""
        spec = self.INSTANCE_SPECS[instance_type]
        
        # Simple heuristic: assume processing rate based on instance type
        # This is a placeholder - would be improved with historical data
        bytes_per_second_per_node = spec["cpu"] * 100_000_000  # 100MB/s per CPU
        total_throughput = bytes_per_second_per_node * nodes
        
        runtime_seconds = profile.total_bytes / total_throughput if total_throughput > 0 else 3600
        runtime_minutes = runtime_seconds / 60
        
        # Cost = nodes * cost_per_hour * hours
        hours = runtime_minutes / 60
        cost = nodes * spec["cost_per_hour"] * hours
        
        return runtime_minutes, cost
    
    def _generate_explanation(
        self,
        instance_type: str,
        nodes: int,
        num_workers: int,
        target_tasks: int,
        per_task_memory_gb: float,
        estimated_runtime: float,
        estimated_cost: float,
    ) -> str:
        """Generate human-readable explanation of the recommendation."""
        return f"""Cluster Sizing Recommendation:

Instance Type: {instance_type}
  - Selected for {per_task_memory_gb:.1f}GB per-task memory requirement
  - Provides {self.INSTANCE_SPECS[instance_type]['cpu']} CPUs and {self.INSTANCE_SPECS[instance_type]['memory_gb']}GB memory per node

Cluster Configuration:
  - Nodes: {nodes}
  - Ray Workers: {num_workers}
  - Target Parallelism: {target_tasks} tasks

Estimated Metrics:
  - Runtime: {estimated_runtime:.1f} minutes
  - Cost: ${estimated_cost:.2f} USD
  - Node-hours: {estimated_runtime / 60 * nodes:.2f}

Rationale:
  - Target {target_tasks} parallel tasks based on dataset characteristics
  - Each task requires ~{per_task_memory_gb:.1f}GB memory
  - {instance_type} instances provide sufficient resources
  - {num_workers} workers across {nodes} nodes to achieve target parallelism
"""

