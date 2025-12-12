# Setup Instructions

## 1. Configure AWS

```bash
# Configure AWS credentials
aws configure

# Get your AWS Account ID
export AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
export AWS_DEFAULT_REGION="us-east-1"
```

## 2. Install Package

```bash
pip install -e .
```

## 3. Create S3 Warehouse

```bash
./scripts/deployment/setup_s3_warehouse.sh
export DELTACAT_BUCKET="<bucket-name-from-output>"
```

## 4. Create EKS Cluster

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

## 5. Install KubeRay

```bash
kubectl create -f https://raw.githubusercontent.com/ray-project/kuberay/master/ray-operator/config/default/bases/ray-operator.yaml
kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=kuberay-operator -n ray-system --timeout=90s
```

## 6. Build and Push Docker Image

```bash
export ECR_REGISTRY="${AWS_ACCOUNT_ID}.dkr.ecr.us-east-1.amazonaws.com"
aws ecr create-repository --repository-name deltacat-project --region us-east-1 || true
aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin $ECR_REGISTRY

# Build your Docker image (adjust path as needed)
docker build -f <path-to-dockerfile> -t deltacat-project:latest .
docker tag deltacat-project:latest $ECR_REGISTRY/deltacat-project:latest
docker push $ECR_REGISTRY/deltacat-project:latest

export DELTACAT_IMAGE_URI="$ECR_REGISTRY/deltacat-project:latest"
```

## 7. Run a Job

```bash
deltacat-launch recommend \
  --job compaction \
  --input s3://$DELTACAT_BUCKET/input/ \
  --output s3://$DELTACAT_BUCKET/output/ \
  --primary-keys id

deltacat-launch run \
  --job compaction \
  --input s3://$DELTACAT_BUCKET/input/ \
  --output s3://$DELTACAT_BUCKET/output/ \
  --primary-keys id \
  --image-uri $DELTACAT_IMAGE_URI
```
