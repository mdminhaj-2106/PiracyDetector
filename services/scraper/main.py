import os
import json
from fastapi import FastAPI, BackgroundTasks, HTTPException
from google.cloud import pubsub_v1
import logging
from youtube_search import search_youtube_live

app = FastAPI()

PROJECT_ID = os.getenv("PROJECT_ID")
# Fallback to local run
if not PROJECT_ID:
    import urllib.request
    try:
        req = urllib.request.Request("http://metadata.google.internal/computeMetadata/v1/project/project-id", headers={"Metadata-Flavor": "Google"})
        PROJECT_ID = urllib.request.urlopen(req, timeout=2).read().decode()
    except Exception:
        PROJECT_ID = "local-dev"

TOPIC_ID = "raw_urls"

try:
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)
except Exception as e:
    logging.warning(f"Could not initialize PubSub publisher: {e}")
    publisher = None
    topic_path = None

def scrape_and_publish(game: dict):
    search_terms = [
        f"{game.get('team_a', '')} vs {game.get('team_b', '')} live stream",
        f"{game.get('league', '')} {game.get('team_a', '')} {game.get('team_b', '')} free",
    ]
    
    published_count = 0
    for term in search_terms:
        if not term.strip(): continue
        
        urls = search_youtube_live(term)
        for url_data in urls:
            url_data["game_id"] = game.get("game_id", "unknown_game")
            
            if publisher and topic_path:
                try:
                    publisher.publish(
                        topic_path,
                        json.dumps(url_data).encode("utf-8")
                    )
                    published_count += 1
                except Exception as e:
                    logging.error(f"Failed to publish {url_data['url']}: {e}")
            else:
                logging.info(f"Would publish: {url_data}")
                
    logging.info(f"Published {published_count} URLs for game {game.get('game_id')}")

@app.post("/trigger")
async def trigger_scrape(game: dict, background_tasks: BackgroundTasks):
    """
    Endpoint called by Cloud Scheduler to trigger a scrape.
    Payload should be a dict representing a game.
    """
    if not game or "game_id" not in game:
        raise HTTPException(status_code=400, detail="game_id is required in payload")
    
    background_tasks.add_task(scrape_and_publish, game)
    return {"status": "scraping_started", "game_id": game["game_id"]}

@app.get("/health")
def health_check():
    return {"status": "ok"}
