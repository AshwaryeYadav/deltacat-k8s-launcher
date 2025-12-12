#!/bin/bash
# Week 3: Infrastructure Setup - S3 Warehouse Creation
# This script creates the S3 bucket and folder structure for DeltaCAT warehouse

set -e

# Set your preferred bucket name (must be globally unique)
BUCKET_NAME="deltacat-warehouse-$(uuidgen | tr '[:upper:]' '[:lower:]' | cut -c1-8)"

echo "🚀 Creating S3 warehouse bucket..."
echo "   Bucket name: $BUCKET_NAME"

# Create the bucket in us-east-1
aws s3api create-bucket \
    --bucket "$BUCKET_NAME" \
    --region us-east-1 \
    --acl private

echo "✅ Bucket created successfully"

# Create the folder structure
echo "📁 Creating folder structure..."
aws s3api put-object --bucket "$BUCKET_NAME" --key warehouse/
aws s3api put-object --bucket "$BUCKET_NAME" --key scripts/

echo "✅ Folder structure created"
echo ""
echo "📝 Next steps:"
echo "   1. Save this bucket name: $BUCKET_NAME"
echo "   2. Update run_demo_job.py with this bucket name"
echo "   3. Ensure your EKS cluster has IAM permissions to access this bucket"
echo ""
echo "💡 To verify bucket creation:"
echo "   aws s3 ls s3://$BUCKET_NAME/"


