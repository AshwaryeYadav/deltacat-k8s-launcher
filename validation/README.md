# Validation Framework

Complete validation framework to prove the launcher is "right" across three dimensions:

1. **Control-Plane Correctness** - K8s/RayJob lifecycle
2. **Data-Plane Correctness** - DeltaCAT outputs are correct
3. **Sizing/Provisioning Correctness** - Recommended resources are sensible

## Quick Start

### 1. Control-Plane Validation

```bash
# Run a job first
deltacat-launch run --job compaction --input s3://bucket/input/ --output s3://bucket/output/ --primary-keys id --image-uri <uri>

# Then validate
./validation/scripts/validate_control_plane.sh <job-name> <namespace>
```

### 2. Data-Plane Validation

**Compaction:**
```bash
python validation/validators/compaction_validator.py \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id \
  --output-report validation/reports/compaction_validation.json
```

**Conversion:**
```bash
python validation/validators/conversion_validator.py \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id \
  --enforce-uniqueness \
  --output-report validation/reports/conversion_validation.json
```

### 3. Sizing Validation

```bash
python validation/scripts/validate_sizing.py
```

### 4. Collect Evidence

```bash
./validation/scripts/collect_evidence.sh <job-name> <namespace> <output-dir>
```

## Validation Checks

### Control-Plane Checks

- ✅ RayJob gets created
- ✅ RayCluster appears
- ✅ Head + worker pods appear
- ✅ Job reaches terminal state (SUCCEEDED/FAILED)
- ✅ Cluster is cleaned up after completion

### Data-Plane Checks (Compaction)

- ✅ **Row-count invariance** - `count(rows_before) == count(rows_after)`
- ✅ **Key invariance** - `set(keys_before) == set(keys_after)`
- ✅ **Schema compatibility** - Column names/types match
- ✅ **File improvement** - File count reduced OR avg size increased
- ✅ **Partition invariance** - Partitions preserved

### Data-Plane Checks (Conversion)

- ✅ **Row-count check** - Count preserved or reduced (if dedup)
- ✅ **Schema compatibility** - Column names/types match
- ✅ **Sample equality** - Sample of rows matches
- ✅ **Dedup correctness** - No duplicate keys, all keys from input

### Sizing Checks

- ✅ **Monotonicity** - Doubling dataset doesn't recommend fewer resources
- ✅ **Resource consistency** - Requests fit within node capacity
- ✅ **No absurd requests** - Values within reasonable ranges

## Complete Validation Workflow

```bash
# 1. Run a job
JOB_NAME="deltacat-compaction-$(date +%s)"
deltacat-launch run \
  --job compaction \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id \
  --image-uri $DELTACAT_IMAGE_URI \
  --job-id $JOB_NAME

# 2. Validate control-plane
./validation/scripts/validate_control_plane.sh $JOB_NAME default

# 3. Collect evidence
./validation/scripts/collect_evidence.sh $JOB_NAME default validation/reports/evidence

# 4. Validate data-plane
python validation/validators/compaction_validator.py \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id \
  --output-report validation/reports/compaction_validation.json

# 5. Validate sizing
python validation/scripts/validate_sizing.py

# 6. Generate report (see validation/reports/)
```

## Evidence Package

After running validations, you'll have:

1. **Control-plane evidence:**
   - `rayjob.yaml` - RayJob manifest
   - `raycluster.yaml` - RayCluster manifest
   - `pods.txt` - Pod list
   - `head-pod-logs.txt` - Head pod logs
   - `events.txt` - Kubernetes events

2. **Data-plane evidence:**
   - `compaction_validation.json` - Compaction correctness report
   - `conversion_validation.json` - Conversion correctness report

3. **Sizing evidence:**
   - `sizing_validation.json` - Sizing correctness report

## What "Right" Looks Like

### Control-Plane
- Job goes **SUBMITTED → RUNNING → SUCCEEDED**
- No orphaned pods or RayCluster after completion
- RunRecord captures status + timestamps

### Data-Plane
- All invariants pass (row count, keys, schema, etc.)
- File structure improved (compaction)
- Deduplication correct (conversion)

### Sizing
- Monotonicity holds
- Resource requests fit node capacity
- No absurd values
- Observed utilization 50-90% (not 5% or 200%)

## Troubleshooting

### Control-Plane Failures
- Check KubeRay operator: `kubectl get pods -n ray-system`
- Check RayJob status: `kubectl get rayjob <name> -o yaml`
- Check pod logs: `kubectl logs <pod-name>`

### Data-Plane Failures
- Verify input/output paths are correct
- Check that primary keys are correct
- Verify data format (Parquet)

### Sizing Failures
- Review heuristic parameters in `sizing/heuristic.py`
- Check instance specs match actual AWS instances
- Verify dataset profile is accurate

## Next Steps

1. Run validations on small test datasets first
2. Gradually scale up to production workloads
3. Track validation results over time
4. Use evidence to improve sizing heuristics
5. Document any known limitations

