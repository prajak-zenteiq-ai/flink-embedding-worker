import hashlib

def generate_idempotency_key(entity_id, updated_at):
    """
    LLD v3.0 Formula: SHA-256( entity_id + updated_at ) 
    - entity_id: UUIDv4 string (post_id for posts OR actor_id for actors) [cite: 33, 38]
    - updated_at: Unix milliseconds as a decimal string [cite: 29]
    Result: 64-char lowercase hex string [cite: 29]
    """
    if not entity_id or not updated_at:
        return None
        
    payload = f"{entity_id}{updated_at}"
    return hashlib.sha256(payload.encode('utf-8')).hexdigest().lower()

def validate_idempotency_key(event):
    # event.get() ki jagah hum check karenge ki object kaisa hai
    try:
        # Handling for both dict and Row object
        key = event['idempotency_key'] if hasattr(event, '__getitem__') else getattr(event, 'idempotency_key', '')
    except (KeyError, AttributeError):
        key = ''

    if not key or len(key) != 64:
        return False
        
    try:
        int(key, 16)
        return True
    except (ValueError, TypeError):
        return False

def get_dedup_key(event, event_type="POST"):
    # Robust extraction for Flink keyed state
    field = 'post_id' if event_type.upper() == "POST" else 'actor_id'
    try:
        return event[field] if hasattr(event, '__getitem__') else getattr(event, field, None)
    except (KeyError, AttributeError):
        return None

def verify_checksum(entity_id, updated_at, received_key):
    """
    Security Check: Verifies if the received key matches the 
    re-calculated hash of the payload[cite: 29].
    """
    expected_key = generate_idempotency_key(entity_id, updated_at)
    return expected_key == received_key