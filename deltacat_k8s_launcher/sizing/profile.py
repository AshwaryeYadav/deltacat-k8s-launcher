"""
Dataset profiling for sizing estimation.

Extracts metadata from datasets to inform cluster sizing decisions.
"""

from dataclasses import dataclass
from typing import Optional, List


@dataclass
class DatasetProfile:
    """
    Profile of a dataset for sizing purposes.
    
    This captures key characteristics that influence cluster sizing.
    """
    # Size metrics
    total_bytes: int
    num_files: int
    avg_file_size: Optional[int] = None  # bytes
    
    # Structure
    num_partitions: int = 0
    schema_cols: int = 0
    
    # Row-level estimates
    estimated_row_count: Optional[int] = None
    avg_rows_per_file: Optional[int] = None
    
    # Key characteristics (for conversion/dedup)
    key_cardinality_hint: Optional[int] = None
    primary_key_cols: List[str] = None
    
    # Complexity hints
    schema_complexity: str = "medium"  # "simple", "medium", "complex"
    
    # Format-specific
    format: str = "parquet"  # "parquet", "iceberg", "delta"
    has_deletes: bool = False
    has_updates: bool = False
    
    def __post_init__(self):
        """Calculate derived fields."""
        if self.avg_file_size is None and self.num_files > 0:
            self.avg_file_size = self.total_bytes // self.num_files
        
        if self.avg_rows_per_file is None and self.estimated_row_count and self.num_files > 0:
            self.avg_rows_per_file = self.estimated_row_count // self.num_files
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return {
            "total_bytes": self.total_bytes,
            "num_files": self.num_files,
            "avg_file_size": self.avg_file_size,
            "num_partitions": self.num_partitions,
            "schema_cols": self.schema_cols,
            "estimated_row_count": self.estimated_row_count,
            "avg_rows_per_file": self.avg_rows_per_file,
            "key_cardinality_hint": self.key_cardinality_hint,
            "primary_key_cols": self.primary_key_cols or [],
            "schema_complexity": self.schema_complexity,
            "format": self.format,
            "has_deletes": self.has_deletes,
            "has_updates": self.has_updates,
        }

