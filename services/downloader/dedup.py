from google.cloud import firestore
import hashlib
from datetime import datetime, timezone, timedelta
import logging

try:
    db = firestore.Client()
except Exception as e:
    logging.warning(f"Could not initialize Firestore client: {e}")
    db = None

def is_duplicate(url: str) -> bool:
    if not db:
        # Fallback for local testing without credentials
        return False
        
    url_hash = hashlib.sha256(url.encode()).hexdigest()
    doc_ref = db.collection("url_seen").document(url_hash)
    doc = doc_ref.get()
    
    if doc.exists:
        seen_at = doc.to_dict().get("seen_at")
        if seen_at and datetime.now(timezone.utc) - seen_at < timedelta(hours=24):
            return True
    
    # Mark as seen
    try:
        doc_ref.set({"seen_at": datetime.now(timezone.utc), "url": url})
    except Exception as e:
        logging.error(f"Failed to record URL in Firestore: {e}")
    return False
