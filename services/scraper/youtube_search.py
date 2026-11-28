import os
import uuid
from googleapiclient.discovery import build

YOUTUBE_API_KEY = os.getenv("YOUTUBE_API_KEY", "")

def search_youtube_live(query: str, max_results=25) -> list:
    if not YOUTUBE_API_KEY:
        print("WARNING: YOUTUBE_API_KEY is not set.")
        return []

    youtube = build("youtube", "v3", developerKey=YOUTUBE_API_KEY)
    request = youtube.search().list(
        q=query,
        part="snippet",
        type="video",
        eventType="live",  # live streams only
        maxResults=max_results,
        order="date"
    )
    
    try:
        response = request.execute()
    except Exception as e:
        print(f"Error fetching from YouTube: {e}")
        return []

    results = []
    for item in response.get("items", []):
        snippet = item["snippet"]
        results.append({
            "url": f"https://www.youtube.com/watch?v={item['id']['videoId']}",
            "platform": "YouTube",
            "channel_id": snippet["channelId"],
            "title": snippet["title"],
            "description": snippet.get("description", ""),
            "upload_time": snippet["publishedAt"],
            "ingest_id": str(uuid.uuid4()),
            "priority": "NORMAL"
        })
    return results
