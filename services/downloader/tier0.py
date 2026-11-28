from rapidfuzz import fuzz
from datetime import datetime, timezone

# In production this would be loaded from Firestore based on active games
MATCH_REGISTRY = []  

def run_tier0(metadata: dict, broadcast_windows: list = None) -> dict:
    if broadcast_windows is None:
        broadcast_windows = []
        
    title = metadata.get("title", "").lower()
    
    # If we have a game_id, we should ideally fetch its specific search terms. 
    # For now, we perform a generic check or rely on the registry.
    title_score = 1.0
    if MATCH_REGISTRY:
        title_score = max(
            fuzz.token_set_ratio(title, game["search_terms"])
            for game in MATCH_REGISTRY
        ) / 100.0
        
        if title_score < 0.5:
            return {"result": "SKIP", "reason": "title_mismatch", "title_score": title_score}
    
    # Upload timing
    in_window = True
    if broadcast_windows and "upload_time" in metadata:
        try:
            upload_time = datetime.fromisoformat(metadata["upload_time"].replace("Z", "+00:00"))
            in_window = any(
                abs((upload_time - w["start"]).total_seconds()) < 21600  # 6 hours
                for w in broadcast_windows
            )
        except Exception:
            pass # fallback if parsing fails
    
    # Channel age
    channel_age = metadata.get("channel_age_days", 999)
    priority = "HIGH" if (channel_age < 30 or metadata.get("is_blocklisted")) else "NORMAL"
    if title_score >= 0.8 and in_window:
        priority = "CRITICAL" if channel_age < 7 else "HIGH"
    
    if title_score >= 0.65 and in_window:
        return {"result": "PASS", "priority": priority, "title_score": title_score}
    
    return {"result": "SKIP", "reason": "low_confidence_metadata", "title_score": title_score}
