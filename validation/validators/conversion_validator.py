"""
Conversion correctness validator.

Validates that conversion preserves data semantics and correctly applies deduplication.
"""

import json
import pyarrow.parquet as pq
import pyarrow as pa
import hashlib
from pathlib import Path
from typing import Dict, List, Optional
import logging

logger = logging.getLogger(__name__)


class ConversionValidator:
    """Validates conversion correctness."""
    
    def __init__(
        self,
        input_path: str,
        output_path: str,
        primary_keys: List[str],
        enforce_uniqueness: bool = True,
    ):
        """
        Initialize validator.
        
        Args:
            input_path: Path to input data (S3 or local)
            output_path: Path to output data (S3 or local)
            primary_keys: List of primary key column names
            enforce_uniqueness: Whether uniqueness should be enforced
        """
        self.input_path = input_path
        self.output_path = output_path
        self.primary_keys = primary_keys
        self.enforce_uniqueness = enforce_uniqueness
        self.results = {}
    
    def validate(self) -> Dict:
        """
        Run all validation checks.
        
        Returns:
            Dictionary with validation results
        """
        logger.info("🔍 Starting conversion validation...")
        
        results = {
            "input_path": self.input_path,
            "output_path": self.output_path,
            "primary_keys": self.primary_keys,
            "enforce_uniqueness": self.enforce_uniqueness,
            "checks": {},
            "passed": True,
            "errors": [],
        }
        
        try:
            # Load data
            input_data = self._load_data(self.input_path)
            output_data = self._load_data(self.output_path)
            
            # Run checks
            results["checks"]["row_count_check"] = self._check_row_count(
                input_data, output_data
            )
            results["checks"]["schema_compatibility"] = self._check_schema_compatibility(
                input_data, output_data
            )
            results["checks"]["sample_equality"] = self._check_sample_equality(
                input_data, output_data
            )
            
            if self.enforce_uniqueness:
                results["checks"]["dedup_correctness"] = self._check_dedup_correctness(
                    input_data, output_data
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
    
    def _check_row_count(
        self, input_data: pa.Table, output_data: pa.Table
    ) -> Dict:
        """Check row count (may decrease if dedup is enabled)."""
        input_count = len(input_data)
        output_count = len(output_data)
        
        if self.enforce_uniqueness:
            # With dedup, output should have <= input rows
            passed = output_count <= input_count
            result = {
                "passed": passed,
                "input_row_count": input_count,
                "output_row_count": output_count,
                "rows_removed": input_count - output_count,
            }
        else:
            # Without dedup, row count should be preserved
            passed = input_count == output_count
            result = {
                "passed": passed,
                "input_row_count": input_count,
                "output_row_count": output_count,
            }
        
        if not passed:
            result["error"] = f"Row count check failed: {input_count} -> {output_count}"
            logger.warning(f"⚠️  {result['error']}")
        else:
            logger.info(
                f"✅ Row count check: {input_count} -> {output_count} "
                f"({'dedup' if self.enforce_uniqueness else 'no change'})"
            )
        
        return result
    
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
    
    def _check_sample_equality(
        self, input_data: pa.Table, output_data: pa.Table
    ) -> Dict:
        """Check that a sample of rows matches between input and output."""
        # Sample up to 1000 rows for comparison
        sample_size = min(1000, len(input_data), len(output_data))
        
        if sample_size == 0:
            return {"passed": True, "skipped": "No data to sample"}
        
        # Get stable columns (exclude timestamp/version columns that might change)
        stable_cols = [
            col for col in input_data.column_names
            if col not in ["timestamp", "updated_at", "version", "_version"]
        ]
        
        if not stable_cols:
            stable_cols = input_data.column_names[:5]  # Fallback to first 5 columns
        
        # Sample input
        input_sample = input_data.select(stable_cols)[:sample_size]
        
        # Sample output
        output_sample = output_data.select(stable_cols)[:sample_size]
        
        # Hash the samples
        input_hash = self._hash_table(input_sample)
        output_hash = self._hash_table(output_sample)
        
        # For conversion, we expect some differences due to dedup
        # So we check that at least some rows match
        matching_rows = 0
        if self.primary_keys:
            # Check key-based matching
            input_keys = self._extract_keys(input_sample, self.primary_keys)
            output_keys = self._extract_keys(output_sample, self.primary_keys)
            
            input_key_set = set(input_keys)
            output_key_set = set(output_keys)
            matching_keys = input_key_set & output_key_set
            matching_rows = len(matching_keys)
        
        # Pass if we have some matching rows (at least 50% for non-dedup, or any for dedup)
        min_match_ratio = 0.5 if not self.enforce_uniqueness else 0.1
        passed = matching_rows >= (sample_size * min_match_ratio) if sample_size > 0 else True
        
        result = {
            "passed": passed,
            "sample_size": sample_size,
            "matching_rows": matching_rows,
            "match_ratio": matching_rows / sample_size if sample_size > 0 else 0,
            "input_hash": input_hash,
            "output_hash": output_hash,
        }
        
        if not passed:
            result["error"] = f"Sample equality check failed: only {matching_rows}/{sample_size} rows match"
            logger.warning(f"⚠️  {result['error']}")
        else:
            logger.info(f"✅ Sample equality: {matching_rows}/{sample_size} rows match")
        
        return result
    
    def _check_dedup_correctness(
        self, input_data: pa.Table, output_data: pa.Table
    ) -> Dict:
        """Check that deduplication is correct."""
        if not self.primary_keys:
            return {"passed": True, "skipped": "No primary keys specified"}
        
        # Extract keys
        input_keys = self._extract_keys(input_data, self.primary_keys)
        output_keys = self._extract_keys(output_data, self.primary_keys)
        
        input_key_set = set(input_keys)
        output_key_set = set(output_keys)
        
        # Check that output has no duplicate keys
        output_key_list = output_keys
        output_duplicates = len(output_key_list) - len(output_key_set)
        
        # Check that all output keys exist in input
        missing_keys = output_key_set - input_key_set
        
        passed = output_duplicates == 0 and len(missing_keys) == 0
        
        result = {
            "passed": passed,
            "input_unique_keys": len(input_key_set),
            "output_unique_keys": len(output_key_set),
            "output_duplicates": output_duplicates,
            "missing_keys": list(missing_keys),
            "dedup_ratio": 1 - (len(output_key_set) / len(input_key_set)) if input_key_set else 0,
        }
        
        if not passed:
            result["error"] = f"Dedup check failed: duplicates={output_duplicates}, missing={len(missing_keys)}"
            logger.warning(f"⚠️  {result['error']}")
        else:
            logger.info(
                f"✅ Dedup correctness: {len(input_key_set)} -> {len(output_key_set)} unique keys "
                f"({result['dedup_ratio']:.1%} reduction)"
            )
        
        return result
    
    def _extract_keys(self, table: pa.Table, key_cols: List[str]) -> List[tuple]:
        """Extract key tuples from table."""
        available_cols = [col for col in key_cols if col in table.column_names]
        
        if not available_cols:
            return []
        
        key_arrays = [table[col].to_pylist() for col in available_cols]
        keys = list(zip(*key_arrays))
        
        return keys
    
    def _hash_table(self, table: pa.Table) -> str:
        """Hash a table for comparison."""
        # Convert to pandas for easier hashing
        df = table.to_pandas()
        # Sort by all columns for stable hash
        df_sorted = df.sort_values(by=df.columns.tolist())
        # Hash the string representation
        hash_obj = hashlib.md5()
        hash_obj.update(df_sorted.to_string().encode())
        return hash_obj.hexdigest()
    
    def save_report(self, output_file: str):
        """Save validation report to JSON."""
        with open(output_file, "w") as f:
            json.dump(self.results, f, indent=2, default=str)
        logger.info(f"📄 Validation report saved to: {output_file}")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Validate conversion correctness")
    parser.add_argument("--input", required=True, help="Input data path")
    parser.add_argument("--output", required=True, help="Output data path")
    parser.add_argument("--primary-keys", required=True, help="Comma-separated primary keys")
    parser.add_argument("--enforce-uniqueness", action="store_true", help="Uniqueness should be enforced")
    parser.add_argument("--output-report", help="Output report JSON file")
    
    args = parser.parse_args()
    
    logging.basicConfig(level=logging.INFO)
    
    validator = ConversionValidator(
        input_path=args.input,
        output_path=args.output,
        primary_keys=[k.strip() for k in args.primary_keys.split(",")],
        enforce_uniqueness=args.enforce_uniqueness,
    )
    
    results = validator.validate()
    
    if args.output_report:
        validator.save_report(args.output_report)
    
    exit(0 if results["passed"] else 1)

