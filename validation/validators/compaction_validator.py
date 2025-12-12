"""
Compaction correctness validator.

Validates that compaction preserves table semantics and improves file structure.
"""

import json
import pyarrow.parquet as pq
import pyarrow as pa
from pathlib import Path
from typing import Dict, List, Optional, Set
import logging

logger = logging.getLogger(__name__)


class CompactionValidator:
    """Validates compaction correctness."""
    
    def __init__(self, input_path: str, output_path: str, primary_keys: List[str]):
        """
        Initialize validator.
        
        Args:
            input_path: Path to input data (S3 or local)
            output_path: Path to output data (S3 or local)
            primary_keys: List of primary key column names
        """
        self.input_path = input_path
        self.output_path = output_path
        self.primary_keys = primary_keys
        self.results = {}
    
    def validate(self) -> Dict:
        """
        Run all validation checks.
        
        Returns:
            Dictionary with validation results
        """
        logger.info("🔍 Starting compaction validation...")
        
        results = {
            "input_path": self.input_path,
            "output_path": self.output_path,
            "primary_keys": self.primary_keys,
            "checks": {},
            "passed": True,
            "errors": [],
        }
        
        try:
            # Load data
            input_data = self._load_data(self.input_path)
            output_data = self._load_data(self.output_path)
            
            # Run checks
            results["checks"]["row_count_invariance"] = self._check_row_count_invariance(
                input_data, output_data
            )
            results["checks"]["key_invariance"] = self._check_key_invariance(
                input_data, output_data
            )
            results["checks"]["schema_compatibility"] = self._check_schema_compatibility(
                input_data, output_data
            )
            results["checks"]["file_improvement"] = self._check_file_improvement(
                self.input_path, self.output_path
            )
            results["checks"]["partition_invariance"] = self._check_partition_invariance(
                self.input_path, self.output_path
            )
            
            # Aggregate results
            for check_name, check_result in results["checks"].items():
                if not check_result.get("passed", False):
                    results["passed"] = False
                    results["errors"].append(
                        f"{check_name}: {check_result.get('error', 'Failed')}"
                    )
            
        except Exception as e:
            logger.error(f"Validation failed: {e}", exc_info=True)
            results["passed"] = False
            results["errors"].append(str(e))
        
        self.results = results
        return results
    
    def _load_data(self, path: str) -> pa.Table:
        """Load data from path (S3 or local)."""
        if path.startswith("s3://"):
            import s3fs
            fs = s3fs.S3FileSystem()
            dataset = pq.ParquetDataset(path, filesystem=fs)
        else:
            dataset = pq.ParquetDataset(path)
        
        return dataset.read()
    
    def _check_row_count_invariance(
        self, input_data: pa.Table, output_data: pa.Table
    ) -> Dict:
        """Check that row count is preserved (unless compaction changes semantics)."""
        input_count = len(input_data)
        output_count = len(output_data)
        
        passed = input_count == output_count
        result = {
            "passed": passed,
            "input_row_count": input_count,
            "output_row_count": output_count,
        }
        
        if not passed:
            result["error"] = f"Row count mismatch: {input_count} != {output_count}"
            logger.warning(f"⚠️  {result['error']}")
        else:
            logger.info(f"✅ Row count invariant: {input_count} == {output_count}")
        
        return result
    
    def _check_key_invariance(
        self, input_data: pa.Table, output_data: pa.Table
    ) -> Dict:
        """Check that primary keys are preserved."""
        if not self.primary_keys:
            return {"passed": True, "skipped": "No primary keys specified"}
        
        # Extract key columns
        input_keys = self._extract_keys(input_data, self.primary_keys)
        output_keys = self._extract_keys(output_data, self.primary_keys)
        
        input_key_set = set(input_keys)
        output_key_set = set(output_keys)
        
        passed = input_key_set == output_key_set
        
        result = {
            "passed": passed,
            "input_unique_keys": len(input_key_set),
            "output_unique_keys": len(output_key_set),
            "missing_keys": list(input_key_set - output_key_set),
            "extra_keys": list(output_key_set - input_key_set),
        }
        
        if not passed:
            result["error"] = f"Key set mismatch: {len(input_key_set)} != {len(output_key_set)}"
            logger.warning(f"⚠️  {result['error']}")
        else:
            logger.info(f"✅ Key invariant: {len(input_key_set)} unique keys preserved")
        
        return result
    
    def _extract_keys(self, table: pa.Table, key_cols: List[str]) -> List[tuple]:
        """Extract key tuples from table."""
        # Check which key columns exist
        available_cols = [col for col in key_cols if col in table.column_names]
        
        if not available_cols:
            return []
        
        # Extract key values as tuples
        key_arrays = [table[col].to_pylist() for col in available_cols]
        keys = list(zip(*key_arrays))
        
        return keys
    
    def _check_schema_compatibility(
        self, input_data: pa.Table, output_data: pa.Table
    ) -> Dict:
        """Check that schemas are compatible."""
        input_schema = input_data.schema
        output_schema = output_data.schema
        
        input_names = set(input_schema.names)
        output_names = set(output_schema.names)
        
        missing_cols = input_names - output_names
        extra_cols = output_names - input_names
        
        # Check types for common columns
        type_mismatches = []
        common_cols = input_names & output_names
        for col in common_cols:
            input_type = input_schema.field(col).type
            output_type = output_schema.field(col).type
            if input_type != output_type:
                type_mismatches.append({
                    "column": col,
                    "input_type": str(input_type),
                    "output_type": str(output_type),
                })
        
        passed = len(missing_cols) == 0 and len(type_mismatches) == 0
        
        result = {
            "passed": passed,
            "input_columns": len(input_names),
            "output_columns": len(output_names),
            "missing_columns": list(missing_cols),
            "extra_columns": list(extra_cols),
            "type_mismatches": type_mismatches,
        }
        
        if not passed:
            result["error"] = f"Schema incompatibility: missing={missing_cols}, type_mismatches={len(type_mismatches)}"
            logger.warning(f"⚠️  {result['error']}")
        else:
            logger.info(f"✅ Schema compatible: {len(common_cols)} columns match")
        
        return result
    
    def _check_file_improvement(
        self, input_path: str, output_path: str
    ) -> Dict:
        """Check that compaction improved file structure."""
        input_files = self._list_files(input_path)
        output_files = self._list_files(output_path)
        
        input_count = len(input_files)
        output_count = len(output_files)
        
        # Calculate average file sizes
        input_sizes = [f["size"] for f in input_files]
        output_sizes = [f["size"] for f in output_files]
        
        avg_input_size = sum(input_sizes) / len(input_sizes) if input_sizes else 0
        avg_output_size = sum(output_sizes) / len(output_sizes) if output_sizes else 0
        
        # Compaction should reduce file count OR increase average file size
        file_count_improved = output_count < input_count
        avg_size_improved = avg_output_size > avg_input_size
        
        passed = file_count_improved or avg_size_improved
        
        result = {
            "passed": passed,
            "input_file_count": input_count,
            "output_file_count": output_count,
            "input_avg_size_bytes": avg_input_size,
            "output_avg_size_bytes": avg_output_size,
            "file_count_reduced": file_count_improved,
            "avg_size_increased": avg_size_improved,
        }
        
        if not passed:
            result["error"] = "File structure not improved (count not reduced, size not increased)"
            logger.warning(f"⚠️  {result['error']}")
        else:
            logger.info(
                f"✅ File improvement: count {input_count}→{output_count}, "
                f"avg size {avg_input_size:.0f}→{avg_output_size:.0f} bytes"
            )
        
        return result
    
    def _check_partition_invariance(
        self, input_path: str, output_path: str
    ) -> Dict:
        """Check that partitions are preserved."""
        input_partitions = self._list_partitions(input_path)
        output_partitions = self._list_partitions(output_path)
        
        input_partition_set = set(input_partitions)
        output_partition_set = set(output_partitions)
        
        passed = input_partition_set == output_partition_set
        
        result = {
            "passed": passed,
            "input_partitions": len(input_partition_set),
            "output_partitions": len(output_partition_set),
            "missing_partitions": list(input_partition_set - output_partition_set),
            "extra_partitions": list(output_partition_set - input_partition_set),
        }
        
        if not passed:
            result["error"] = f"Partition mismatch: {len(input_partition_set)} != {len(output_partition_set)}"
            logger.warning(f"⚠️  {result['error']}")
        else:
            logger.info(f"✅ Partition invariant: {len(input_partition_set)} partitions preserved")
        
        return result
    
    def _list_files(self, path: str) -> List[Dict]:
        """List files in path."""
        files = []
        
        if path.startswith("s3://"):
            import boto3
            s3 = boto3.client("s3")
            bucket, prefix = path[5:].split("/", 1)
            
            paginator = s3.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    if obj["Key"].endswith(".parquet"):
                        files.append({"path": f"s3://{bucket}/{obj['Key']}", "size": obj["Size"]})
        else:
            path_obj = Path(path)
            for file_path in path_obj.rglob("*.parquet"):
                files.append({"path": str(file_path), "size": file_path.stat().st_size})
        
        return files
    
    def _list_partitions(self, path: str) -> List[str]:
        """List partition paths."""
        # Simple heuristic: extract partition paths from file paths
        files = self._list_files(path)
        partitions = set()
        
        for file_info in files:
            file_path = file_info["path"]
            # Extract partition path (everything before the filename)
            parts = file_path.split("/")
            # Look for partition patterns (key=value)
            for part in parts:
                if "=" in part:
                    partitions.add(part)
        
        return sorted(list(partitions))
    
    def save_report(self, output_file: str):
        """Save validation report to JSON."""
        with open(output_file, "w") as f:
            json.dump(self.results, f, indent=2, default=str)
        logger.info(f"📄 Validation report saved to: {output_file}")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Validate compaction correctness")
    parser.add_argument("--input", required=True, help="Input data path")
    parser.add_argument("--output", required=True, help="Output data path")
    parser.add_argument("--primary-keys", required=True, help="Comma-separated primary keys")
    parser.add_argument("--output-report", help="Output report JSON file")
    
    args = parser.parse_args()
    
    logging.basicConfig(level=logging.INFO)
    
    validator = CompactionValidator(
        input_path=args.input,
        output_path=args.output,
        primary_keys=[k.strip() for k in args.primary_keys.split(",")],
    )
    
    results = validator.validate()
    
    if args.output_report:
        validator.save_report(args.output_report)
    
    # Exit with error code if validation failed
    exit(0 if results["passed"] else 1)

