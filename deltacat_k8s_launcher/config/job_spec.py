"""
Job specification dataclasses.

Defines the structure for job parameters, input/output paths, and job types.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional, List, Dict, Any


class JobType(str, Enum):
    """Type of DeltaCAT job to run."""
    COMPACTION = "compaction"
    CONVERSION = "conversion"


class TableFormat(str, Enum):
    """Input table format."""
    ICEBERG = "iceberg"
    DELTA = "delta"
    DELTACAT = "deltacat"
    PARQUET = "parquet"


@dataclass
class JobSpec:
    """
    Complete specification for a DeltaCAT job.
    
    This captures all parameters needed to run a compaction or conversion job.
    """
    # Job identification
    job_type: JobType
    job_id: Optional[str] = None  # Auto-generated if not provided
    
    # Input/Output
    input_path: str = ""  # S3 path or local path
    output_path: str = ""  # S3 path or local path
    table_format: TableFormat = TableFormat.DELTACAT
    
    # Job-specific parameters
    primary_keys: List[str] = field(default_factory=list)
    partition_keys: Optional[List[str]] = None
    sort_keys: Optional[List[str]] = None
    
    # Schema hints (optional, for sizing)
    estimated_row_count: Optional[int] = None
    estimated_file_count: Optional[int] = None
    estimated_total_bytes: Optional[int] = None
    schema_complexity: Optional[str] = None  # "simple", "medium", "complex"
    key_cardinality_hint: Optional[int] = None  # For conversion/dedup
    
    # Format-specific options
    iceberg_catalog_uri: Optional[str] = None
    iceberg_table_name: Optional[str] = None
    iceberg_namespace: Optional[str] = None
    
    # Additional job parameters
    extra_params: Dict[str, Any] = field(default_factory=dict)
    
    def __post_init__(self):
        """Validate and set defaults."""
        if not self.job_id:
            import uuid
            self.job_id = f"{self.job_type.value}-{str(uuid.uuid4())[:8]}"
        
        if not self.input_path:
            raise ValueError("input_path is required")
        if not self.output_path:
            raise ValueError("output_path is required")
        
        if self.job_type == JobType.CONVERSION and not self.primary_keys:
            raise ValueError("primary_keys required for conversion jobs")
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization."""
        return {
            "job_type": self.job_type.value,
            "job_id": self.job_id,
            "input_path": self.input_path,
            "output_path": self.output_path,
            "table_format": self.table_format.value if self.table_format else None,
            "primary_keys": self.primary_keys,
            "partition_keys": self.partition_keys,
            "sort_keys": self.sort_keys,
            "estimated_row_count": self.estimated_row_count,
            "estimated_file_count": self.estimated_file_count,
            "estimated_total_bytes": self.estimated_total_bytes,
            "schema_complexity": self.schema_complexity,
            "key_cardinality_hint": self.key_cardinality_hint,
            "iceberg_catalog_uri": self.iceberg_catalog_uri,
            "iceberg_table_name": self.iceberg_table_name,
            "iceberg_namespace": self.iceberg_namespace,
            "extra_params": self.extra_params,
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "JobSpec":
        """Create from dictionary."""
        return cls(
            job_type=JobType(data["job_type"]),
            job_id=data.get("job_id"),
            input_path=data["input_path"],
            output_path=data["output_path"],
            table_format=TableFormat(data["table_format"]) if data.get("table_format") else TableFormat.DELTACAT,
            primary_keys=data.get("primary_keys", []),
            partition_keys=data.get("partition_keys"),
            sort_keys=data.get("sort_keys"),
            estimated_row_count=data.get("estimated_row_count"),
            estimated_file_count=data.get("estimated_file_count"),
            estimated_total_bytes=data.get("estimated_total_bytes"),
            schema_complexity=data.get("schema_complexity"),
            key_cardinality_hint=data.get("key_cardinality_hint"),
            iceberg_catalog_uri=data.get("iceberg_catalog_uri"),
            iceberg_table_name=data.get("iceberg_table_name"),
            iceberg_namespace=data.get("iceberg_namespace"),
            extra_params=data.get("extra_params", {}),
        )

