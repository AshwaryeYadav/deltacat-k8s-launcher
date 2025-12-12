"""
S3 dataset profiler.

Profiles datasets stored in S3 by listing files and reading metadata.
"""

import boto3
from typing import Optional
from deltacat_k8s_launcher.sizing.profile import DatasetProfile


class S3Profiler:
    """Profiles datasets stored in S3."""
    
    def __init__(self, s3_client=None):
        """Initialize with optional S3 client."""
        self.s3_client = s3_client or boto3.client('s3')
    
    def profile(self, s3_path: str, sample_files: int = 100) -> DatasetProfile:
        """
        Profile a dataset in S3.
        
        Args:
            s3_path: S3 path (e.g., s3://bucket/prefix/)
            sample_files: Number of files to sample for metadata (0 = all)
        
        Returns:
            DatasetProfile with estimated characteristics
        """
        # Parse S3 path
        if not s3_path.startswith("s3://"):
            raise ValueError(f"Invalid S3 path: {s3_path}")
        
        path_parts = s3_path[5:].split("/", 1)
        bucket = path_parts[0]
        prefix = path_parts[1] if len(path_parts) > 1 else ""
        
        # List files
        total_bytes = 0
        num_files = 0
        file_sizes = []
        
        paginator = self.s3_client.get_paginator('list_objects_v2')
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            if 'Contents' not in page:
                continue
            
            for obj in page['Contents']:
                if obj['Key'].endswith('/'):  # Skip directories
                    continue
                
                size = obj['Size']
                total_bytes += size
                num_files += 1
                file_sizes.append(size)
                
                # Sample files for detailed analysis if needed
                if sample_files > 0 and num_files >= sample_files:
                    break
            
            if sample_files > 0 and num_files >= sample_files:
                break
        
        # Estimate partitions (count distinct partition prefixes)
        # This is a heuristic - assumes partition structure in path
        num_partitions = self._estimate_partitions(bucket, prefix)
        
        # Estimate schema complexity from file count and size
        schema_complexity = self._estimate_complexity(num_files, total_bytes)
        
        return DatasetProfile(
            total_bytes=total_bytes,
            num_files=num_files,
            avg_file_size=total_bytes // num_files if num_files > 0 else 0,
            num_partitions=num_partitions,
            schema_cols=0,  # Would need to read parquet metadata
            schema_complexity=schema_complexity,
            format="parquet",  # Assume parquet for now
        )
    
    def _estimate_partitions(self, bucket: str, prefix: str) -> int:
        """Estimate number of partitions from S3 structure."""
        # Simple heuristic: count distinct directory levels
        # This could be improved by reading table metadata
        try:
            paginator = self.s3_client.get_paginator('list_objects_v2')
            prefixes = set()
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter='/'):
                if 'CommonPrefixes' in page:
                    for cp in page['CommonPrefixes']:
                        prefixes.add(cp['Prefix'])
            return len(prefixes) if prefixes else 1
        except Exception:
            return 1  # Default to 1 partition if we can't determine
    
    def _estimate_complexity(self, num_files: int, total_bytes: int) -> str:
        """Estimate schema complexity from dataset characteristics."""
        if num_files < 10 and total_bytes < 1_000_000_000:  # < 1GB
            return "simple"
        elif num_files < 1000 and total_bytes < 100_000_000_000:  # < 100GB
            return "medium"
        else:
            return "complex"

