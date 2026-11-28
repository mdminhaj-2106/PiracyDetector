import subprocess
import os
import tempfile
import json
import logging
from fastapi import FastAPI, Request
from google.cloud import storage, pubsub_v1
from dedup import is_duplicate
from tier0 import run_tier0

app = FastAPI()

PROJECT_ID = os.getenv("PROJECT_ID", "local-dev")
BUCKET = os.getenv("TEMP_CLIPS_BUCKET", f"{PROJECT_ID}-temp-clips")
CHUNK_TOPIC_ID = "video_chunks"

try:
    storage_client = storage.Client()
except Exception as e:
    logging.warning(f"Could not init Storage client: {e}")
    storage_client = None

try:
    publisher = pubsub_v1.PublisherClient()
    chunk_topic_path = publisher.topic_path(PROJECT_ID, CHUNK_TOPIC_ID)
except Exception as e:
    logging.warning(f"Could not init PubSub publisher: {e}")
    publisher = None
    chunk_topic_path = None

def download_clip(url: str, ingest_id: str, duration=30) -> str | None:
    """Download first `duration` seconds using yt-dlp. Returns GCS path or None."""
    with tempfile.TemporaryDirectory() as tmpdir:
        output_path = os.path.join(tmpdir, f"{ingest_id}.mp4")
        cmd = [
            "yt-dlp",
            "--download-sections", f"*0:00-0:{duration:02d}",
            "--format", "bestvideo[height<=480]+bestaudio/best[height<=480]",
            "--output", output_path,
            "--no-playlist",
            "--socket-timeout", "15",
            "--retries", "2",
            url
        ]
        result = subprocess.run(cmd, capture_output=True, timeout=90)
        
        if result.returncode != 0 or not os.path.exists(output_path):
            logging.error(f"yt-dlp failed for {url}. Return code: {result.returncode}, Error: {result.stderr.decode('utf-8', errors='ignore')}")
            return None
            
        if not storage_client:
            logging.warning("Storage client not available, skipping upload")
            return None
        
        try:
            gcs_path = f"temp-clips/{ingest_id}.mp4"
            bucket = storage_client.bucket(BUCKET)
            blob = bucket.blob(gcs_path)
            blob.upload_from_filename(output_path)
            return f"gs://{BUCKET}/{gcs_path}"
        except Exception as e:
            logging.error(f"Failed to upload to GCS: {e}")
            return None

@app.post("/")
async def pubsub_push(request: Request):
    """Receive Pub/Sub push messages containing raw_urls."""
    try:
        envelope = await request.json()
    except Exception:
        return {"status": "bad request"}, 400
        
    if not envelope or "message" not in envelope:
        return {"status": "bad request"}, 400

    message = envelope["message"]
    if "data" not in message:
        return {"status": "bad request"}, 400
    
    import base64
    data_str = base64.b64decode(message["data"]).decode("utf-8")
    data = json.loads(data_str)
    
    # 1. Deduplication
    if is_duplicate(data.get("url")):
        logging.info(f"Skipping duplicate URL: {data.get('url')}")
        return {"status": "acked"}
    
    # 2. Tier 0 Filtering
    tier0_result = run_tier0(data)
    if tier0_result["result"] == "SKIP":
        logging.info(f"Tier 0 rejected URL: {data.get('url')}")
        return {"status": "acked"}
        
    # 3. Download Clip
    clip_path = download_clip(data["url"], data["ingest_id"])
    if not clip_path:
        logging.error(f"Failed to download clip for: {data.get('url')}")
        return {"status": "acked"} # Ack so we don't retry failed downloads infinitely
        
    # 4. Publish to video_chunks
    chunk_message = {
        **data,
        "clip_path": clip_path,
        "tier0_result": tier0_result,
    }
    
    if publisher and chunk_topic_path:
        try:
            publisher.publish(chunk_topic_path, json.dumps(chunk_message).encode("utf-8"))
            logging.info(f"Published video chunk for {data.get('url')}")
        except Exception as e:
            logging.error(f"Failed to publish to video_chunks: {e}")
    
    return {"status": "acked"}

@app.get("/health")
def health_check():
    return {"status": "ok"}
