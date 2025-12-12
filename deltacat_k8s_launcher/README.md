# DeltaCAT Kubernetes Auto-Scaling Launcher

A production-grade system for automatically provisioning and managing DeltaCAT compaction and conversion jobs on AWS EKS with intelligent cluster sizing and autoscaling.

## Features

- **Intelligent Cluster Sizing**: Heuristic-based recommendations based on dataset characteristics and SLA requirements
- **Auto-Provisioning**: Automatically creates and manages EKS clusters and node groups
- **Dynamic Autoscaling**: Adjusts worker count based on workload metrics
- **Metrics Collection**: Comprehensive metrics from Ray, Kubernetes, and application levels
- **Run Records**: Complete audit trail of all job executions
- **Iceberg Integration**: Native support for Iceberg table profiling and conversion
- **Benchmarking Suite**: Built-in benchmarks for validating sizing and performance

## Quick Start

### Installation

```bash
pip install -e .
```

### Prerequisites

- AWS Account with EKS/S3/ECR access
- AWS CLI configured
- `kubectl` installed
- `eksctl` installed (for cluster provisioning)
- Docker installed

### Basic Usage

#### 1. Recommend a cluster plan

```bash
deltacat-launch recommend \
  --job compaction \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id \
  --target-runtime-min 90 \
  --optimize balanced
```

#### 2. Run a job

```bash
deltacat-launch run \
  --job compaction \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id \
  --image-uri <your-ecr-image-uri> \
  --auto-provision
```

#### 3. Check status

```bash
deltacat-launch status <run-id>
```

#### 4. Cleanup

```bash
deltacat-launch cleanup <job-id>
```

## Architecture

The launcher consists of several key components:

- **CLI** (`cli.py`): Command-line interface for all operations
- **Launcher** (`launcher.py`): Main orchestration logic
- **Sizing Engine** (`sizing/`): Heuristic-based cluster sizing
- **Provisioner** (`provision/`): EKS cluster lifecycle management
- **Runner** (`runner/`): RayJob submission, monitoring, and metrics
- **Jobs** (`jobs/`): Actual DeltaCAT compaction/conversion entrypoints

## Configuration

### Environment Variables

- `DELTACAT_IMAGE_URI`: Docker image URI (defaults to empty)
- `DELTACAT_BUCKET`: S3 bucket for data (optional)

### Job Specification

Jobs are specified using `JobSpec` which includes:
- Job type (compaction or conversion)
- Input/output paths
- Primary keys
- Dataset estimates (optional, will be profiled if not provided)

### SLA Configuration

SLA configuration includes:
- Target runtime
- Maximum cost
- Optimization objective (minimize_cost, minimize_runtime, balanced)
- Autoscaling settings

## Advanced Features

### Auto-Provisioning

Enable automatic cluster provisioning:

```bash
deltacat-launch run \
  --auto-provision \
  --provision-strategy nodegroup \
  ...
```

### Custom Cluster Plans

Use a pre-computed cluster plan:

```bash
deltacat-launch recommend ... > plan.json
deltacat-launch run --cluster-plan-file plan.json ...
```

### Metrics Collection

Metrics are automatically collected during job execution and stored in run records. Access them via:

```bash
deltacat-launch status <run-id> --output-format json
```

### Benchmarking

Run the benchmark suite:

```python
from deltacat_k8s_launcher.benchmark import BenchmarkSuite
from deltacat_k8s_launcher.launcher import DeltaCATLauncher

launcher = DeltaCATLauncher(image_uri="...")
suite = BenchmarkSuite(launcher)
results = suite.run_all(dry_run=False)
```

## Development

### Project Structure

```
deltacat_k8s_launcher/
  cli.py                 # CLI entry point
  launcher.py            # Main orchestration
  config/                # Configuration dataclasses
  sizing/                # Cluster sizing engine
  provision/             # Cluster provisioning
  runner/                # Job execution
  jobs/                  # Job entrypoints
  benchmark/             # Benchmarking suite
```

### Running Tests

```bash
pytest tests/
```

## License

Apache 2.0

