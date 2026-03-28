import time
import json

def create_dlq_envelope(event, reason, operator_name, job_name):
    """
    LLD Section 15.2: Wraps the original failed payload into a DLQ envelope.
    Includes metadata for the recovery runbook. [cite: 210]
    """
    # LLD Requirement: Ensure original_payload contains the raw Kafka message [cite: 210]
    # Handle both dict and PyFlink Row objects
    try:
        retry_count = event.get('retry_count', 0) if isinstance(event, dict) else getattr(event, 'retry_count', 0)
    except (KeyError, AttributeError):
        retry_count = 0

    # Convert Row to dict for JSON serialization in original_payload
    if hasattr(event, 'as_dict'):
        original_payload = event.as_dict()
    elif isinstance(event, dict):
        original_payload = event
    else:
        # Fallback: try to convert Row fields
        try:
            original_payload = {f: event[f] for f in event._fields} if hasattr(event, '_fields') else str(event)
        except Exception:
            original_payload = str(event)

    envelope = {
        "dlq_reason": str(reason),
        "dlq_timestamp": int(time.time() * 1000), # Unix ms [cite: 210]
        "retry_count": retry_count, # Track attempts [cite: 210]
        "flink_operator": operator_name, # e.g., 'AsyncIO-EmbeddingWorkerCall' [cite: 210]
        "flink_job": job_name, # 'flink-posts-embedding' or 'flink-actors-embedding' [cite: 210]
        "original_payload": original_payload
    }
    return envelope

def classify_error_action(status_code):
    """
    LLD Section 136 & 208: Determines if Flink should retry or DLQ immediately.
    """
    # Non-Transient: Inhe retry karne ka faida nahi, sidhe DLQ 
    if status_code in [400, 422]: 
        return "DLQ_IMMEDIATELY"
        
    # Transient: Inhe backoff 1s->2s->4s ke saath retry karna hai 
    if status_code in [429, 503, 504]:
        return "RETRY_WITH_BACKOFF"
        
    return "UNKNOWN_FAILURE"

def is_retry_exhausted(current_retries):
    """
    LLD Section 15.1: Maximum 3 retries allowed for transient errors 
    """
    return current_retries >= 3