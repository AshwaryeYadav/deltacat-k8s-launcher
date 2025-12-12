"""
Benchmark suite for DeltaCAT jobs.

Defines scenarios and runs benchmarks to validate sizing and performance.
"""

import json
from pathlib import Path
from typing import List, Dict, Any
from datetime import datetime

from deltacat_k8s_launcher.launcher import DeltaCATLauncher
from deltacat_k8s_launcher.config import JobSpec, JobType, SLAConfig, OptimizationObjective


class BenchmarkScenario:
    """A single benchmark scenario."""
    
    def __init__(
        self,
        name: str,
        job_type: JobType,
        input_path: str,
        output_path: str,
        primary_keys: List[str],
        estimated_files: int,
        estimated_bytes: int,
        description: str = "",
    ):
        self.name = name
        self.job_type = job_type
        self.input_path = input_path
        self.output_path = output_path
        self.primary_keys = primary_keys
        self.estimated_files = estimated_files
        self.estimated_bytes = estimated_bytes
        self.description = description


class BenchmarkSuite:
    """Runs a suite of benchmarks."""
    
    # Predefined scenarios
    SCENARIOS = [
        BenchmarkScenario(
            name="compaction_small",
            job_type=JobType.COMPACTION,
            input_path="s3://bucket/compaction/small/",
            output_path="s3://bucket/compaction/small/output/",
            primary_keys=["id"],
            estimated_files=100,
            estimated_bytes=10_000_000_000,  # 10GB
            description="Small compaction: 100 files, 10GB",
        ),
        BenchmarkScenario(
            name="compaction_medium",
            job_type=JobType.COMPACTION,
            input_path="s3://bucket/compaction/medium/",
            output_path="s3://bucket/compaction/medium/output/",
            primary_keys=["id"],
            estimated_files=1000,
            estimated_bytes=100_000_000_000,  # 100GB
            description="Medium compaction: 1000 files, 100GB",
        ),
        BenchmarkScenario(
            name="compaction_large",
            job_type=JobType.COMPACTION,
            input_path="s3://bucket/compaction/large/",
            output_path="s3://bucket/compaction/large/output/",
            primary_keys=["id"],
            estimated_files=10000,
            estimated_bytes=1_000_000_000_000,  # 1TB
            description="Large compaction: 10000 files, 1TB",
        ),
        BenchmarkScenario(
            name="conversion_small",
            job_type=JobType.CONVERSION,
            input_path="s3://bucket/conversion/small/",
            output_path="s3://bucket/conversion/small/output/",
            primary_keys=["user_id"],
            estimated_files=100,
            estimated_bytes=10_000_000_000,
            description="Small conversion: 100 files, 10GB",
        ),
        BenchmarkScenario(
            name="conversion_medium",
            job_type=JobType.CONVERSION,
            input_path="s3://bucket/conversion/medium/",
            output_path="s3://bucket/conversion/medium/output/",
            primary_keys=["user_id"],
            estimated_files=1000,
            estimated_bytes=100_000_000_000,
            description="Medium conversion: 1000 files, 100GB",
        ),
        BenchmarkScenario(
            name="conversion_large_high_cardinality",
            job_type=JobType.CONVERSION,
            input_path="s3://bucket/conversion/large/",
            output_path="s3://bucket/conversion/large/output/",
            primary_keys=["user_id"],
            estimated_files=10000,
            estimated_bytes=1_000_000_000_000,
            description="Large conversion with high cardinality keys",
        ),
    ]
    
    def __init__(
        self,
        launcher: DeltaCATLauncher,
        output_dir: str = "benchmark_results",
    ):
        """
        Initialize benchmark suite.
        
        Args:
            launcher: DeltaCAT launcher instance
            output_dir: Directory for benchmark results
        """
        self.launcher = launcher
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
    
    def run_all(
        self,
        scenarios: List[BenchmarkScenario] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """
        Run all benchmark scenarios.
        
        Args:
            scenarios: List of scenarios (defaults to SCENARIOS)
            dry_run: If True, don't actually run jobs
        
        Returns:
            Dictionary with benchmark results
        """
        if scenarios is None:
            scenarios = self.SCENARIOS
        
        results = []
        
        for scenario in scenarios:
            print(f"\n{'='*80}")
            print(f"Running benchmark: {scenario.name}")
            print(f"Description: {scenario.description}")
            print(f"{'='*80}\n")
            
            try:
                result = self._run_scenario(scenario, dry_run)
                results.append(result)
            except Exception as e:
                print(f"❌ Benchmark failed: {e}")
                results.append({
                    "scenario": scenario.name,
                    "status": "failed",
                    "error": str(e),
                })
        
        # Generate report
        report = self._generate_report(results)
        
        # Save results
        report_path = self.output_dir / f"benchmark_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(report_path, "w") as f:
            json.dump(report, f, indent=2, default=str)
        
        print(f"\n✅ Benchmark suite complete")
        print(f"   Results saved to: {report_path}")
        
        return report
    
    def _run_scenario(
        self,
        scenario: BenchmarkScenario,
        dry_run: bool,
    ) -> Dict[str, Any]:
        """Run a single benchmark scenario."""
        # Build job spec
        job_spec = JobSpec(
            job_type=scenario.job_type,
            input_path=scenario.input_path,
            output_path=scenario.output_path,
            primary_keys=scenario.primary_keys,
            estimated_file_count=scenario.estimated_files,
            estimated_total_bytes=scenario.estimated_bytes,
        )
        
        # Build SLA config (balanced optimization)
        sla_config = SLAConfig(
            objective=OptimizationObjective.BALANCED,
            auto_scale=True,
        )
        
        # Get recommendation
        plan = self.launcher.recommend(job_spec, sla_config, profile_dataset=False)
        
        # Run job
        run_record = self.launcher.run(job_spec, plan, sla_config, dry_run=dry_run)
        
        return {
            "scenario": scenario.name,
            "description": scenario.description,
            "status": run_record.status.value,
            "cluster_plan": plan.to_dict(),
            "runtime_seconds": run_record.runtime_seconds,
            "node_hours": run_record.node_hours,
            "cost_usd": run_record.cost_usd,
            "peak_memory_gb": run_record.peak_memory_gb,
            "peak_cpu_utilization": run_record.peak_cpu_utilization,
            "run_id": run_record.run_id,
        }
    
    def _generate_report(self, results: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Generate benchmark report."""
        return {
            "timestamp": datetime.now().isoformat(),
            "total_scenarios": len(results),
            "succeeded": sum(1 for r in results if r.get("status") == "succeeded"),
            "failed": sum(1 for r in results if r.get("status") == "failed"),
            "results": results,
            "summary": {
                "avg_runtime_seconds": self._avg(results, "runtime_seconds"),
                "avg_node_hours": self._avg(results, "node_hours"),
                "avg_cost_usd": self._avg(results, "cost_usd"),
                "total_cost_usd": sum(r.get("cost_usd", 0) or 0 for r in results),
            },
        }
    
    def _avg(self, results: List[Dict[str, Any]], key: str) -> float:
        """Calculate average of a key across results."""
        values = [r.get(key) for r in results if r.get(key) is not None]
        return sum(values) / len(values) if values else 0.0

