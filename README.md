# DeltaCAT Kubernetes Auto-Scaling Launcher

A production-grade system for automatically provisioning and managing DeltaCAT compaction and conversion jobs on AWS EKS with intelligent cluster sizing and autoscaling.

## Features

- **Intelligent Cluster Sizing**: Heuristic-based recommendations based on dataset characteristics
- **Auto-Provisioning**: Automatically creates and manages EKS clusters
- **Dynamic Autoscaling**: Adjusts worker count based on workload metrics
- **Metrics Collection**: Comprehensive metrics from Ray, Kubernetes, and application levels
- **DeltaCAT Integration**: Full integration with DeltaCAT compaction and conversion APIs

## Quick Start

### Prerequisites

- AWS Account with EKS/S3/ECR access
- AWS CLI configured (`aws configure`)
- `kubectl` installed
- `eksctl` installed (for cluster provisioning)
- Docker installed
- Python 3.10+

### Installation

```bash
pip install -e .
```

### Configuration

1. **Set AWS Account ID:**
   ```bash
   export AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
   ```

2. **Set AWS Region:**
   ```bash
   export AWS_DEFAULT_REGION="us-east-1"
   ```

3. **Create S3 Warehouse:**
   ```bash
   ./scripts/deployment/setup_s3_warehouse.sh
   export DELTACAT_BUCKET="deltacat-warehouse-xxxx"  # Use output bucket name
   ```

4. **Create EKS Cluster:**
   ```bash
   eksctl create cluster \
     --name deltacat-cluster \
     --region us-east-1 \
     --node-type t3.medium \
     --nodes 2 \
     --with-oidc \
     --managed
   
   aws eks update-kubeconfig --name deltacat-cluster --region us-east-1
   ```

5. **Install KubeRay Operator:**
   ```bash
   kubectl create -f https://raw.githubusercontent.com/ray-project/kuberay/master/ray-operator/config/default/bases/ray-operator.yaml
   ```

6. **Build and Push Docker Image:**
   ```bash
   export ECR_REGISTRY="${AWS_ACCOUNT_ID}.dkr.ecr.us-east-1.amazonaws.com"
   aws ecr create-repository --repository-name deltacat-project --region us-east-1 || true
   aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin $ECR_REGISTRY
   docker build -f <path-to-dockerfile> -t deltacat-project:latest .
   docker tag deltacat-project:latest $ECR_REGISTRY/deltacat-project:latest
   docker push $ECR_REGISTRY/deltacat-project:latest
   export DELTACAT_IMAGE_URI="$ECR_REGISTRY/deltacat-project:latest"
   ```

## Usage

### Get a Cluster Recommendation

```bash
deltacat-launch recommend \
  --job compaction \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id \
  --target-runtime-min 90 \
  --optimize balanced
```

### Run a Job

```bash
deltacat-launch run \
  --job compaction \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id \
  --image-uri $DELTACAT_IMAGE_URI \
  --auto-provision
```

### Check Job Status

```bash
deltacat-launch status <run-id>
```

### Cleanup

```bash
deltacat-launch cleanup <job-id>
```

## Architecture

```
deltacat_k8s_launcher/
├── cli.py                 # CLI entry point
├── launcher.py            # Main orchestration
├── config/                # Configuration dataclasses
├── sizing/                # Cluster sizing engine
├── provision/             # Cluster provisioning
├── runner/                # Job execution
├── jobs/                   # Job entrypoints (compaction/conversion)
└── benchmark/             # Benchmarking suite
```

## Configuration

### Environment Variables

- `AWS_ACCOUNT_ID`: Your AWS account ID (12 digits)
- `AWS_DEFAULT_REGION`: AWS region (default: us-east-1)
- `DELTACAT_IMAGE_URI`: Docker image URI for Ray cluster
- `DELTACAT_BUCKET`: S3 bucket for data warehouse

### AWS Credentials

Configure using `aws configure` or environment variables:
- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`
- `AWS_DEFAULT_REGION`

## IAM Permissions Required

Your AWS user/role needs permissions for:
- EKS cluster operations
- S3 read/write
- ECR push/pull
- EC2 instance management

See AWS documentation for detailed IAM policies.

## Development

```bash
# Install in development mode
pip install -e ".[dev]"

# Run tests
pytest tests/
```

## License

Apache 2.0

## Contributing

Contributions welcome! Please open an issue or submit a pull request.
