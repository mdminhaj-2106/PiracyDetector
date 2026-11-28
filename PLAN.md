# Live Sports Piracy Detector — Simplified Implementation Plan
**Stack: Python-only · GCP Free Tier (90-day) · ~50 concurrent streams · 4-phase build**

---

## Table of Contents
1. [What We're Actually Building](#1-what-were-actually-building)
2. [Simplified Architecture](#2-simplified-architecture)
3. [GCP Free Tier Resource Map](#3-gcp-free-tier-resource-map)
4. [Detection Pipeline](#4-detection-pipeline)
5. [Ingestion Pipeline](#5-ingestion-pipeline)
6. [Matching Engine](#6-matching-engine)
7. [Decision & Enforcement Engine](#7-decision--enforcement-engine)
8. [Storage Layout](#8-storage-layout)
9. [Data Models & API](#9-data-models--api)
10. [Monitoring & Alerting](#10-monitoring--alerting)
11. [Implementation Sequence](#11-implementation-sequence)
12. [File & Folder Structure](#12-file--folder-structure)
13. [Algorithm Reference](#13-algorithm-reference)

---

## 1. What We're Actually Building

A working anti-piracy detection pipeline that:
- Discovers unauthorized live sports re-streams from public platforms
- Downloads a short clip (30 seconds), runs progressively smarter checks on it
- Issues enforcement actions (DMCA, human review) when a match is confirmed
- Runs entirely in Python, deployable on a single GCP VM with a few Cloud services

**Scale target:** 50 URLs/minute peak, ~500–1000 streams checked per major event. Not thousands. Not millions. A real, usable system that fits on a free trial.

**Languages used:** Python only (no Go, no C++, no Rust).
**GCP services used:** Cloud Run, Cloud Pub/Sub, Cloud Storage, Firestore, Cloud Scheduler. All have meaningful free tiers.

---

## 2. Simplified Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      SCRAPER SERVICE                        │
│  Python + Playwright/Requests                               │
│  Discovers URLs from YouTube search, social, IPTV indices  │
│  → publishes to Pub/Sub topic: raw_urls                     │
└────────────────────┬────────────────────────────────────────┘
                     │ Pub/Sub
                     ▼
┌─────────────────────────────────────────────────────────────┐
│                    DOWNLOADER SERVICE                       │
│  Python + yt-dlp                                            │
│  Pulls first 30s of each candidate stream                  │
│  Deduplication via Firestore URL hash store                │
│  → saves clip to Cloud Storage                             │
│  → publishes to Pub/Sub topic: video_chunks                │
└────────────────────┬────────────────────────────────────────┘
                     │ Pub/Sub
          ┌──────────┼──────────┐
          ▼          ▼          ▼
      [Tier 0]   [Tier 1]   [Tier 2]     (all Python, same service)
      Metadata   pHash +    Watermark
      filters    Audio FP   extraction
          │          │          │
          └──────────┴──────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────┐
│                  DECISION ENGINE                            │
│  Python — aggregates tier results, scores, decides action  │
│  → DMCA notice / ContentID claim / human review queue      │
│  → writes to Firestore + audit log in Cloud Storage        │
└─────────────────────────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────┐
│                   REVIEW DASHBOARD                          │
│  FastAPI + simple HTML frontend                            │
│  Analysts review flagged items, approve/reject enforcement  │
└─────────────────────────────────────────────────────────────┘
```

**Key simplifications vs. the original spec:**
- No Kafka → Cloud Pub/Sub (managed, free tier, zero ops)
- No Milvus / FAISS → FAISS as a Python library (in-process, no server)
- No C++ workers → everything is Python (imagehash, librosa, PyTorch)
- No separate Go downloader → Python yt-dlp wrapper
- No Kubernetes HPA → Cloud Run autoscaling (built-in)
- Tier 3 (GPU/Swin Transformer) is deferred to Phase 4 — optional upgrade

---

## 3. GCP Free Tier Resource Map

| Resource | Free Tier Allowance | How We Use It |
|---|---|---|
| Cloud Run | 2M requests/month, 360K GB-seconds compute | Hosts all 4 services |
| Cloud Pub/Sub | 10 GB/month messaging | Message bus between services |
| Cloud Storage | 5 GB standard, 1 GB egress/day | Clips, reference data, evidence |
| Firestore | 1 GB storage, 50K reads/day, 20K writes/day | URL dedup, match records, review queue |
| Cloud Scheduler | 3 jobs free | Trigger scraper on event schedule |
| Artifact Registry | 0.5 GB storage | Docker images for Cloud Run |
| Logging | 50 GB/month | Structured logs from all services |

**What costs money (minimal):**
- Cloud Storage egress beyond 1 GB/day (~₹7/GB) — keep clips small and delete after processing
- Pub/Sub beyond 10 GB/month — unlikely at our scale
- GPU (Tier 3) — skip during free trial, use CPU-only detection

**Budget estimate for free trial:** ₹0–500/month if clips are kept under 30 seconds and deleted promptly. The 90-day trial gives $300 credit — more than enough headroom.

---

## 4. Detection Pipeline

Detection runs in three tiers. Each tier is a Python function called sequentially within the same Cloud Run service instance — not separate deployments. Tiers are separated logically, not physically, for simplicity.

### Tier 0 — Metadata & Heuristic Filter

**Purpose:** Drop irrelevant URLs before downloading anything. Zero cost.

**Checks (in order):**

1. **Title match** — fuzzy-match the video title against a match registry (team names, event date, league name). Use `rapidfuzz` library. Threshold: token set ratio ≥ 0.80.
2. **Upload timing** — is the upload timestamp within ±6 hours of a known broadcast window?
3. **Channel age** — channel created < 30 days ago → escalate. > 2 years with no prior strikes → deprioritize.
4. **Duration check** — reject clips < 10 seconds or > 5 hours.
5. **Blocklist** — check channel ID against a known piracy channel list stored in Firestore.

**Output:** `PASS`, `SKIP`, or `PRIORITY`. SKIP never proceeds to download.

```python
# tier0.py
from rapidfuzz import fuzz
from datetime import datetime, timezone

MATCH_REGISTRY = []  # loaded from Firestore at startup

def run_tier0(metadata: dict, broadcast_windows: list) -> dict:
    title = metadata.get("title", "").lower()
    
    # 1. Title match
    title_score = max(
        fuzz.token_set_ratio(title, game["search_terms"])
        for game in MATCH_REGISTRY
    ) / 100.0
    
    if title_score < 0.5:
        return {"result": "SKIP", "reason": "title_mismatch", "title_score": title_score}
    
    # 2. Upload timing
    upload_time = datetime.fromisoformat(metadata["upload_time"])
    in_window = any(
        abs((upload_time - w["start"]).total_seconds()) < 21600  # 6 hours
        for w in broadcast_windows
    )
    
    # 3. Channel age
    channel_age = metadata.get("channel_age_days", 999)
    priority = "HIGH" if (channel_age < 30 or metadata.get("is_blocklisted")) else "NORMAL"
    if title_score >= 0.8 and in_window:
        priority = "CRITICAL" if channel_age < 7 else "HIGH"
    
    if title_score >= 0.65 and in_window:
        return {"result": "PASS", "priority": priority, "title_score": title_score}
    
    return {"result": "SKIP", "reason": "low_confidence_metadata", "title_score": title_score}
```

---

### Tier 1 — Fast Fingerprinting (Visual + Audio)

**Purpose:** Catch ~85% of casual pirates using content fingerprints. CPU-only, runs in seconds.
**Library:** `imagehash` (pHash), `librosa` (audio), `chromaprint` (audio fingerprint).

#### Visual — Multi-Zone pHash

1. Decode the downloaded clip using `ffmpeg-python`. Sample 1 frame per second.
2. Split each frame into 5 zones: center, top-left, top-right, bottom-left, bottom-right.
3. Compute a 64-bit pHash per zone using `imagehash.phash()`.
4. Compare each zone hash against the reference index using Hamming distance.
5. A frame is a "match" if ≥ 3 zones have Hamming distance ≤ 10.
6. A clip is a "match" if ≥ 60% of sampled frames match.

```python
# tier1_visual.py
import imagehash
from PIL import Image
import ffmpeg
import numpy as np

ZONE_SLICES = {
    "center":       (0.25, 0.75, 0.25, 0.75),
    "top_left":     (0.0,  0.5,  0.0,  0.5),
    "top_right":    (0.0,  0.5,  0.5,  1.0),
    "bottom_left":  (0.5,  1.0,  0.0,  0.5),
    "bottom_right": (0.5,  1.0,  0.5,  1.0),
}

def crop_zone(frame_img: Image.Image, zone: str) -> Image.Image:
    w, h = frame_img.size
    r0, r1, c0, c1 = ZONE_SLICES[zone]
    return frame_img.crop((int(c0*w), int(r0*h), int(c1*w), int(r1*h)))

def compute_frame_hashes(frame_img: Image.Image) -> dict:
    return {
        zone: imagehash.phash(crop_zone(frame_img, zone))
        for zone in ZONE_SLICES
    }

def compare_hashes(candidate: dict, reference: dict, threshold=10) -> int:
    """Returns number of zones within threshold."""
    return sum(
        1 for zone in ZONE_SLICES
        if abs(candidate[zone] - reference[zone]) <= threshold
    )

def run_visual_fingerprint(clip_path: str, ref_hashes: list) -> dict:
    """
    ref_hashes: list of dicts, one per reference frame, each with zone hashes.
    Returns match result.
    """
    frames = extract_frames(clip_path, fps=1)
    match_count = 0
    distances = []

    for frame in frames:
        candidate_hashes = compute_frame_hashes(frame)
        # Compare against all reference frames, take best match
        best_match = max(
            compare_hashes(candidate_hashes, ref)
            for ref in ref_hashes
        )
        distances.append(best_match)
        if best_match >= 3:  # 3 of 5 zones match
            match_count += 1

    match_ratio = match_count / max(len(frames), 1)
    return {
        "match": match_ratio >= 0.60,
        "confidence": min(match_ratio * 1.2, 1.0),
        "match_ratio": match_ratio,
        "method": "phash_multizone"
    }

def extract_frames(clip_path: str, fps=1) -> list:
    """Extract frames from clip at given fps using ffmpeg-python."""
    out, _ = (
        ffmpeg
        .input(clip_path)
        .filter("fps", fps=fps)
        .output("pipe:", format="rawvideo", pix_fmt="rgb24")
        .run(capture_stdout=True, capture_stderr=True)
    )
    # Parse raw bytes into PIL Images (assumes we know frame size from probe)
    probe = ffmpeg.probe(clip_path)
    video = next(s for s in probe["streams"] if s["codec_type"] == "video")
    width, height = int(video["width"]), int(video["height"])
    frame_size = width * height * 3
    frames = []
    for i in range(len(out) // frame_size):
        raw = out[i*frame_size:(i+1)*frame_size]
        img = Image.frombytes("RGB", (width, height), raw)
        frames.append(img)
    return frames
```

#### Audio — Chromaprint / librosa Spectral Matching

For most casual pirates who don't swap the audio, this is a fast and reliable second signal.

```python
# tier1_audio.py
import librosa
import numpy as np

def compute_audio_fingerprint(clip_path: str, duration=30) -> np.ndarray:
    """Returns a mel-spectrogram fingerprint of the first `duration` seconds."""
    y, sr = librosa.load(clip_path, sr=22050, duration=duration, mono=True)
    mel = librosa.feature.melspectrogram(y=y, sr=sr, n_mels=128)
    mel_db = librosa.power_to_db(mel, ref=np.max)
    # Flatten and normalize to a fixed-length vector
    fingerprint = mel_db.flatten()[:4096]
    fingerprint = (fingerprint - fingerprint.mean()) / (fingerprint.std() + 1e-8)
    return fingerprint

def compare_audio_fingerprints(candidate: np.ndarray, reference: np.ndarray) -> float:
    """Cosine similarity between two fingerprint vectors."""
    dot = np.dot(candidate, reference)
    norm = np.linalg.norm(candidate) * np.linalg.norm(reference)
    return float(dot / norm) if norm > 0 else 0.0

def run_audio_fingerprint(clip_path: str, ref_fingerprint: np.ndarray) -> dict:
    candidate = compute_audio_fingerprint(clip_path)
    score = compare_audio_fingerprints(candidate, ref_fingerprint)
    return {
        "match": score >= 0.82,
        "confidence": score,
        "method": "audio_mel_cosine"
    }
```

**Tier 1 Output:**
```json
{
  "ingest_id": "uuid-5678",
  "fired": true,
  "match": false,
  "phash_match_ratio": 0.42,
  "audio_score": 0.61,
  "confidence": 0.50,
  "method": "phash_multizone + audio_mel_cosine"
}
```

---

### Tier 2 — Forensic Watermarking

**Purpose:** Recover an embedded broadcaster ID from surviving pixels. Near-definitive when it works.
**Library:** `numpy`, `scipy` (DCT), `Pillow`.

#### Embedding (Broadcaster Side — Done Once per Broadcast)

Before the official stream goes out, the broadcast pipeline embeds a hidden payload. This is done by the encoder — a standalone Python script that wraps the FFmpeg pipeline.

```python
# watermark_embed.py
import numpy as np
from scipy.fft import dct, idct
from PIL import Image

def embed_watermark(frame: np.ndarray, payload_bits: list, seed: int, strength=2.0) -> np.ndarray:
    """
    Embeds `payload_bits` (list of 0/1) into a frame's Y channel using DCT.
    `seed` determines the spreading function — keep it secret.
    `strength` controls invisibility vs robustness tradeoff.
    """
    rng = np.random.default_rng(seed)
    
    # Convert to YCbCr, work on Y channel
    frame_yuv = frame.astype(np.float64)
    Y = frame_yuv[:, :, 0]
    
    # Apply DCT block-by-block (8x8 blocks)
    h, w = Y.shape
    Y_dct = np.zeros_like(Y)
    for i in range(0, h - 7, 8):
        for j in range(0, w - 7, j_step := 8):
            Y_dct[i:i+8, j:j+8] = dct(dct(Y[i:i+8, j:j+8], axis=0), axis=1)
    
    # Embed bits into mid-frequency positions determined by RNG
    n_blocks = (h // 8) * (w // 8)
    block_indices = rng.integers(0, n_blocks, size=len(payload_bits) * 10)  # spread 10x
    mid_freq_positions = [(3, 4), (4, 3), (4, 4), (3, 5), (5, 3)]
    
    for bit_idx, bit in enumerate(payload_bits):
        value = 1.0 if bit else -1.0
        for block_idx in block_indices[bit_idx*10:(bit_idx+1)*10]:
            bi = (block_idx // (w // 8)) * 8
            bj = (block_idx % (w // 8)) * 8
            fi, fj = mid_freq_positions[bit_idx % len(mid_freq_positions)]
            if bi + 8 <= h and bj + 8 <= w:
                Y_dct[bi + fi, bj + fj] += strength * value
    
    # Inverse DCT
    Y_modified = np.zeros_like(Y)
    for i in range(0, h - 7, 8):
        for j in range(0, w - 7, 8):
            Y_modified[i:i+8, j:j+8] = idct(idct(Y_dct[i:i+8, j:j+8], axis=0), axis=1)
    
    frame_yuv[:, :, 0] = np.clip(Y_modified, 0, 255)
    return frame_yuv.astype(np.uint8)

def payload_from_subscriber_id(subscriber_id: str, n_bits=64) -> list:
    """Hash subscriber ID to a fixed-length bit string."""
    import hashlib
    h = hashlib.sha256(subscriber_id.encode()).digest()
    bits = []
    for byte in h:
        for bit in range(8):
            bits.append((byte >> bit) & 1)
            if len(bits) == n_bits:
                return bits
    return bits[:n_bits]
```

#### Extraction (Detection Side)

```python
# watermark_extract.py
import numpy as np
from scipy.fft import dct

def extract_watermark(frame: np.ndarray, known_seeds: list, n_bits=64) -> dict:
    """
    Tries each known seed family. Returns best match result.
    known_seeds: list of (seed, subscriber_id) tuples to try.
    """
    Y = frame[:, :, 0].astype(np.float64)
    h, w = Y.shape
    
    Y_dct = np.zeros_like(Y)
    for i in range(0, h - 7, 8):
        for j in range(0, w - 7, 8):
            Y_dct[i:i+8, j:j+8] = dct(dct(Y[i:i+8, j:j+8], axis=0), axis=1)
    
    best_result = {"match": False, "watermark_id": None, "ber": 1.0, "confidence": 0.0}
    
    mid_freq_positions = [(3, 4), (4, 3), (4, 4), (3, 5), (5, 3)]
    
    for seed, subscriber_id in known_seeds:
        rng = np.random.default_rng(seed)
        n_blocks = (h // 8) * (w // 8)
        block_indices = rng.integers(0, n_blocks, size=n_bits * 10)
        
        recovered_bits = []
        for bit_idx in range(n_bits):
            correlation = 0.0
            for block_idx in block_indices[bit_idx*10:(bit_idx+1)*10]:
                bi = (block_idx // (w // 8)) * 8
                bj = (block_idx % (w // 8)) * 8
                fi, fj = mid_freq_positions[bit_idx % len(mid_freq_positions)]
                if bi + 8 <= h and bj + 8 <= w:
                    correlation += Y_dct[bi + fi, bj + fj]
            recovered_bits.append(1 if correlation > 0 else 0)
        
        # Compute BER against known payload for this subscriber
        from watermark_embed import payload_from_subscriber_id
        expected_bits = payload_from_subscriber_id(subscriber_id, n_bits)
        errors = sum(r != e for r, e in zip(recovered_bits, expected_bits))
        ber = errors / n_bits
        
        if ber < best_result["ber"]:
            best_result = {
                "match": ber < 0.10,
                "watermark_id": subscriber_id if ber < 0.10 else None,
                "ber": ber,
                "confidence": max(0, 1.0 - ber * 10)
            }
    
    return best_result

def run_watermark_extraction(clip_path: str, known_seeds: list) -> dict:
    """Run extraction across multiple frames, majority-vote the result."""
    from tier1_visual import extract_frames
    frames = extract_frames(clip_path, fps=0.5)  # every 2 seconds
    
    frame_results = [
        extract_watermark(np.array(f), known_seeds)
        for f in frames
    ]
    
    # Aggregate: pick the subscriber_id with most votes
    from collections import Counter
    ids = [r["watermark_id"] for r in frame_results if r["watermark_id"]]
    if not ids:
        return {"match": False, "watermark_id": None, "ber": 1.0, "confidence": 0.0}
    
    best_id, votes = Counter(ids).most_common(1)[0]
    vote_confidence = votes / len(frame_results)
    avg_ber = np.mean([r["ber"] for r in frame_results if r["watermark_id"] == best_id])
    
    return {
        "match": True,
        "watermark_id": best_id,
        "ber": float(avg_ber),
        "confidence": float(vote_confidence),
        "frame_count": len(frame_results),
        "votes": votes
    }
```

**Tier 2 Output:**
```json
{
  "ingest_id": "uuid-5678",
  "fired": true,
  "match": true,
  "watermark_id": "subscriber-42",
  "ber": 0.031,
  "confidence": 0.88,
  "frame_count": 15,
  "votes": 13
}
```

---

### Tier 3 — Semantic Verification (Optional, Phase 4)

This tier is deferred to Phase 4 and only needed if you encounter sophisticated adversarial content. For the free trial period, Tier 0 + 1 + 2 will catch the vast majority of real piracy.

When implemented, this uses:
- **Scoreboard OCR:** `easyocr` library — detect team names, score, clock in the frame.
- **Scene embedding:** A pre-trained ResNet-50 (from `torchvision.models`) fine-tuned on sports footage → FAISS index for similarity search.
- **FAISS** installed as a Python library (`faiss-cpu` package) — no server needed.

```python
# tier3_ocr.py — stub for Phase 4
import easyocr

reader = easyocr.Reader(["en"], gpu=False)

def extract_scoreboard_text(frame_path: str) -> str:
    results = reader.readtext(frame_path, detail=0)
    return " ".join(results)

def match_scoreboard(text: str, event_timeline: list) -> dict:
    """
    Check if parsed score/clock text matches the ground-truth event timeline.
    event_timeline: [{"clock": "72:13", "score": "2-1", "teams": ["TeamA", "TeamB"]}]
    """
    for event in event_timeline:
        if event["score"] in text and any(t.lower() in text.lower() for t in event["teams"]):
            return {"match": True, "event": event, "confidence": 0.90}
    return {"match": False, "confidence": 0.0}
```

---

## 5. Ingestion Pipeline

### 5.1 Scraper Service

Python Cloud Run service, triggered every 15 minutes by Cloud Scheduler during live event windows.

```python
# scraper/main.py
import requests
from googleapiclient.discovery import build
from google.cloud import pubsub_v1
import json, uuid

YOUTUBE_API_KEY = "..."  # GCP API key — free quota: 10,000 units/day
publisher = pubsub_v1.PublisherClient()
TOPIC = "projects/{project}/topics/raw_urls"

def search_youtube_live(query: str, max_results=25) -> list:
    youtube = build("youtube", "v3", developerKey=YOUTUBE_API_KEY)
    request = youtube.search().list(
        q=query,
        part="snippet",
        type="video",
        eventType="live",  # live streams only
        maxResults=max_results,
        order="date"
    )
    response = request.execute()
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

def scrape_and_publish(game: dict):
    search_terms = [
        f"{game['team_a']} vs {game['team_b']} live stream",
        f"{game['league']} {game['team_a']} {game['team_b']} free",
    ]
    for term in search_terms:
        urls = search_youtube_live(term)
        for url_data in urls:
            publisher.publish(
                TOPIC,
                json.dumps(url_data).encode()
            )
```

**Other scraping sources** (add incrementally):
- Reddit search via `praw` library — search r/soccerstreams, r/nbastreams equivalents
- Telegram public channels via `telethon` library (read-only, no account needed for public)
- Direct HTTP polling of known IPTV listing sites with `requests` + `BeautifulSoup`

### 5.2 Deduplication

Before downloading, check if we've seen this URL in the last 24 hours using Firestore.

```python
# dedup.py
from google.cloud import firestore
import hashlib
from datetime import datetime, timezone, timedelta

db = firestore.Client()

def is_duplicate(url: str) -> bool:
    url_hash = hashlib.sha256(url.encode()).hexdigest()
    doc_ref = db.collection("url_seen").document(url_hash)
    doc = doc_ref.get()
    
    if doc.exists:
        seen_at = doc.to_dict()["seen_at"]
        if datetime.now(timezone.utc) - seen_at < timedelta(hours=24):
            return True
    
    # Mark as seen
    doc_ref.set({"seen_at": datetime.now(timezone.utc), "url": url})
    return False
```

### 5.3 Downloader Service

Python Cloud Run service consuming `raw_urls` Pub/Sub topic.

```python
# downloader/main.py
import subprocess, os, uuid, tempfile
from google.cloud import storage, pubsub_v1
import json

storage_client = storage.Client()
publisher = pubsub_v1.PublisherClient()
BUCKET = "your-project-temp-clips"
CHUNK_TOPIC = "projects/{project}/topics/video_chunks"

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
            return None
        
        # Upload to GCS
        gcs_path = f"temp-clips/{ingest_id}.mp4"
        bucket = storage_client.bucket(BUCKET)
        blob = bucket.blob(gcs_path)
        blob.upload_from_filename(output_path)
        # Auto-delete after 2 hours via GCS lifecycle policy (set once in bucket config)
        return f"gs://{BUCKET}/{gcs_path}"

def process_message(message):
    data = json.loads(message.data.decode())
    
    from dedup import is_duplicate
    if is_duplicate(data["url"]):
        message.ack()
        return
    
    from tier0 import run_tier0
    tier0_result = run_tier0(data, broadcast_windows=[])  # load windows from Firestore
    
    if tier0_result["result"] == "SKIP":
        message.ack()
        return
    
    clip_path = download_clip(data["url"], data["ingest_id"])
    if not clip_path:
        message.ack()
        return
    
    chunk_message = {
        **data,
        "clip_path": clip_path,
        "tier0_result": tier0_result,
    }
    publisher.publish(CHUNK_TOPIC, json.dumps(chunk_message).encode())
    message.ack()
```

---

## 6. Matching Engine

### 6.1 Reference Data Structure

For each official match, generate and store reference artifacts in Cloud Storage:

```
gs://your-project-piracy-ref/
  {game_id}/
    phash_frames.json        # list of {frame_idx, zones: {center: "hash_str", ...}}
    audio_fingerprint.npy    # numpy array, mel-spectrogram fingerprint
    watermark_keys.json      # encrypted list of {seed, subscriber_id}
    event_timeline.json      # [{clock, score, teams, event_type}]
    metadata.json            # teams, league, broadcast_window
```

### 6.2 Reference Generator

Run this once before each official match to build the reference artifacts.

```python
# reference_generator.py
import json, numpy as np
from google.cloud import storage
from tier1_visual import compute_frame_hashes, extract_frames
from tier1_audio import compute_audio_fingerprint
from PIL import Image

def generate_reference(game_id: str, reference_video_path: str, watermark_keys: list):
    """
    Generates all reference artifacts for a game and uploads to GCS.
    watermark_keys: list of {seed, subscriber_id} for all authorized subscribers.
    """
    storage_client = storage.Client()
    bucket = storage_client.bucket("your-project-piracy-ref")
    prefix = f"{game_id}/"
    
    # 1. pHash index
    frames = extract_frames(reference_video_path, fps=1)
    phash_data = []
    for idx, frame in enumerate(frames):
        zones = compute_frame_hashes(frame)
        phash_data.append({
            "frame_idx": idx,
            "zones": {k: str(v) for k, v in zones.items()}
        })
    
    blob = bucket.blob(f"{prefix}phash_frames.json")
    blob.upload_from_string(json.dumps(phash_data))
    
    # 2. Audio fingerprint
    fp = compute_audio_fingerprint(reference_video_path)
    blob = bucket.blob(f"{prefix}audio_fingerprint.npy")
    blob.upload_from_string(fp.tobytes())
    
    # 3. Watermark keys (store encrypted in production; plaintext for dev)
    blob = bucket.blob(f"{prefix}watermark_keys.json")
    blob.upload_from_string(json.dumps(watermark_keys))
    
    print(f"Reference artifacts generated for {game_id}")
```

### 6.3 FAISS Semantic Index (Phase 4)

For Tier 3, build a FAISS index per game from ResNet-50 embeddings:

```python
# faiss_index.py
import faiss
import numpy as np
import torch
import torchvision.models as models
import torchvision.transforms as transforms

model = models.resnet50(pretrained=True)
model.fc = torch.nn.Identity()  # strip classifier, keep 2048-dim embedding
model.eval()

transform = transforms.Compose([
    transforms.Resize((224, 224)),
    transforms.ToTensor(),
    transforms.Normalize(mean=[0.485, 0.456, 0.406], std=[0.229, 0.224, 0.225]),
])

def embed_frame(frame_img) -> np.ndarray:
    with torch.no_grad():
        tensor = transform(frame_img).unsqueeze(0)
        embedding = model(tensor).squeeze().numpy()
    embedding = embedding / np.linalg.norm(embedding)  # L2 normalize
    return embedding

def build_faiss_index(reference_frames: list) -> faiss.IndexFlatIP:
    """Build a flat inner-product index (equivalent to cosine on L2-normalized vecs)."""
    dim = 2048
    index = faiss.IndexFlatIP(dim)
    embeddings = np.stack([embed_frame(f) for f in reference_frames]).astype("float32")
    index.add(embeddings)
    return index

def query_index(index: faiss.IndexFlatIP, query_frame, top_k=5) -> tuple:
    q = embed_frame(query_frame).reshape(1, -1).astype("float32")
    scores, indices = index.search(q, top_k)
    return scores[0], indices[0]
```

---

## 7. Decision & Enforcement Engine

### 7.1 Detection Coordinator

The main Cloud Run service that coordinates tiers and publishes results.

```python
# detector/main.py
import json, tempfile, os
from google.cloud import storage, pubsub_v1, firestore

db = firestore.Client()
storage_client = storage.Client()
publisher = pubsub_v1.PublisherClient()
RESULTS_TOPIC = "projects/{project}/topics/detection_results"

def load_reference(game_id: str) -> dict:
    """Load reference artifacts from GCS."""
    import numpy as np
    bucket = storage_client.bucket("your-project-piracy-ref")
    
    phash_data = json.loads(bucket.blob(f"{game_id}/phash_frames.json").download_as_text())
    audio_fp = np.frombuffer(bucket.blob(f"{game_id}/audio_fingerprint.npy").download_as_bytes())
    watermark_keys = json.loads(bucket.blob(f"{game_id}/watermark_keys.json").download_as_text())
    event_timeline = json.loads(bucket.blob(f"{game_id}/event_timeline.json").download_as_text())
    
    # Reconstruct pHash objects
    import imagehash
    for frame in phash_data:
        frame["zones"] = {k: imagehash.hex_to_hash(v) for k, v in frame["zones"].items()}
    
    return {
        "phash_frames": phash_data,
        "audio_fingerprint": audio_fp,
        "watermark_keys": [(k["seed"], k["subscriber_id"]) for k in watermark_keys],
        "event_timeline": event_timeline
    }

def detect(chunk: dict) -> dict:
    """Run all tiers on a downloaded clip."""
    game_id = chunk.get("game_id")
    if not game_id:
        return {"error": "no game_id"}
    
    ref = load_reference(game_id)
    
    # Download clip to temp file
    with tempfile.NamedTemporaryFile(suffix=".mp4", delete=False) as tmp:
        clip_local = tmp.name
    
    bucket_name, blob_name = chunk["clip_path"].replace("gs://", "").split("/", 1)
    storage_client.bucket(bucket_name).blob(blob_name).download_to_filename(clip_local)
    
    results = {"ingest_id": chunk["ingest_id"], "game_id": game_id}
    
    try:
        # Tier 1
        from tier1_visual import run_visual_fingerprint
        from tier1_audio import run_audio_fingerprint
        t1_visual = run_visual_fingerprint(clip_local, ref["phash_frames"])
        t1_audio = run_audio_fingerprint(clip_local, ref["audio_fingerprint"])
        results["tier1"] = {
            "fired": True,
            "match": t1_visual["match"] or t1_audio["match"],
            "visual": t1_visual,
            "audio": t1_audio,
            "confidence": max(t1_visual["confidence"], t1_audio["confidence"])
        }
        
        # Tier 2 — always run (cheap enough)
        from watermark_extract import run_watermark_extraction
        results["tier2"] = run_watermark_extraction(clip_local, ref["watermark_keys"])
        results["tier2"]["fired"] = True
        
        # Tier 3 — only if Tier 1 and 2 both negative but metadata is high risk
        tier3_needed = (
            not results["tier1"]["match"] and
            not results["tier2"]["match"] and
            chunk.get("tier0_result", {}).get("priority") in ("HIGH", "CRITICAL")
        )
        results["tier3"] = {"fired": tier3_needed, "match": False, "confidence": 0.0}
        # Tier 3 implementation added in Phase 4
        
    finally:
        os.unlink(clip_local)
    
    return results
```

### 7.2 Confidence Scoring & Decision Rules

```python
# decision_engine.py

def compute_confidence(tier1: dict, tier2: dict, tier3: dict) -> float:
    score = 0.0
    
    if tier1.get("fired") and tier1.get("match"):
        score += 0.35 * tier1.get("confidence", 0.0)
    
    if tier2.get("fired") and tier2.get("match"):
        ber = tier2.get("ber", 1.0)
        ber_factor = max(0.0, 1.0 - (ber / 0.10))
        score += 0.45 * ber_factor
    
    if tier3.get("fired") and tier3.get("match"):
        score += 0.20 * tier3.get("confidence", 0.0)
    
    return min(score, 1.0)

def decide_action(match_record: dict) -> str:
    t1 = match_record.get("tier1", {})
    t2 = match_record.get("tier2", {})
    t3 = match_record.get("tier3", {})
    confidence = compute_confidence(t1, t2, t3)
    priority = match_record.get("tier0_result", {}).get("priority", "NORMAL")
    
    match_record["composite_confidence"] = confidence
    
    # Hard override: watermark confirmed → always at least monetize
    if t2.get("match") and t2.get("watermark_id"):
        if confidence >= 0.90:
            return "takedown"
        return "monetize"
    
    # Standard rules
    if confidence >= 0.97:
        return "takedown"
    elif confidence >= 0.90:
        return "monetize"
    elif confidence >= 0.75:
        # CRITICAL events get a lower takedown threshold
        if priority == "CRITICAL" and confidence >= 0.80:
            return "takedown"
        return "warn"
    else:
        return "human_review"
```

### 7.3 Enforcement Actions

```python
# enforcement.py
import smtplib, json
from datetime import datetime, timezone
from google.cloud import firestore, storage

db = firestore.Client()

def issue_dmca(match_record: dict):
    """Generate and log a DMCA takedown notice."""
    notice = {
        "type": "DMCA_TAKEDOWN",
        "infringing_url": match_record["source"]["url"],
        "platform": match_record["source"]["platform"],
        "rights_holder": "Your Organization",
        "reference_game": match_record["game_id"],
        "evidence": {
            "watermark_id": match_record["tier2"].get("watermark_id"),
            "phash_match_ratio": match_record["tier1"].get("visual", {}).get("match_ratio"),
            "composite_confidence": match_record["composite_confidence"],
        },
        "issued_at": datetime.now(timezone.utc).isoformat(),
        "case_id": f"DMCA-{datetime.now().strftime('%Y%m%d-%H%M%S')}"
    }
    
    # Log to Firestore
    db.collection("dmca_notices").add(notice)
    
    # Log full evidence to Cloud Storage
    storage_client = storage.Client()
    bucket = storage_client.bucket("your-project-evidence")
    blob_name = f"{match_record['game_id']}/{notice['case_id']}.json"
    bucket.blob(blob_name).upload_from_string(json.dumps({
        **notice,
        "full_match_record": match_record
    }))
    
    # In production: call YouTube DMCA API or send via email to platform abuse@
    # For now: log it and alert the human review queue
    add_to_review_queue(match_record, action="takedown", case_id=notice["case_id"])
    return notice["case_id"]

def add_to_review_queue(match_record: dict, action: str, case_id: str = None):
    """Add an item to the human review queue in Firestore."""
    db.collection("review_queue").add({
        "match_record": match_record,
        "proposed_action": action,
        "case_id": case_id,
        "status": "pending",
        "created_at": datetime.now(timezone.utc),
    })

def run_enforcement(match_record: dict):
    action = match_record["decision"]["action"]
    
    # Safety checks before any automated action
    if not passes_safety_checks(match_record):
        add_to_review_queue(match_record, "blocked_safety_check")
        return
    
    if action == "takedown":
        case_id = issue_dmca(match_record)
        match_record["decision"]["case_id"] = case_id
    elif action == "monetize":
        # ContentID claim — log for now, integrate platform API in Phase 4
        add_to_review_queue(match_record, "monetize")
    elif action == "warn":
        add_to_review_queue(match_record, "warn")
    else:
        add_to_review_queue(match_record, "human_review")

def passes_safety_checks(match_record: dict) -> bool:
    """Prevent false-positive enforcement."""
    # 1. Must have at least 2 tier signals if taking down
    action = match_record["decision"]["action"]
    if action == "takedown":
        signals = sum([
            bool(match_record.get("tier1", {}).get("match")),
            bool(match_record.get("tier2", {}).get("match")),
            bool(match_record.get("tier3", {}).get("match")),
        ])
        if signals < 2:
            return False
    
    # 2. Check authorized partner whitelist
    url = match_record["source"]["url"]
    whitelist = db.collection("authorized_partners").stream()
    for doc in whitelist:
        if doc.to_dict().get("channel_id") == match_record["source"]["channel_id"]:
            return False
    
    return True
```

---

## 8. Storage Layout

```
Cloud Storage Buckets:

your-project-temp-clips/         (lifecycle: delete after 2 hours)
  {ingest_id}.mp4

your-project-piracy-ref/         (lifecycle: indefinite)
  {game_id}/
    phash_frames.json
    audio_fingerprint.npy
    watermark_keys.json
    event_timeline.json
    metadata.json

your-project-evidence/           (lifecycle: retain 3 years)
  {game_id}/
    {case_id}.json

Firestore Collections:

url_seen/                        (TTL: 48 hours via TTL field)
  {url_hash}: { seen_at, url }

games/                           (active games to monitor)
  {game_id}: { team_a, team_b, league, broadcast_window, status }

match_records/                   (all detection results)
  {ingest_id}: { full match record }

review_queue/                    (pending human decisions)
  {auto_id}: { match_record, proposed_action, status }

dmca_notices/                    (enforcement log)
  {auto_id}: { case details }

authorized_partners/             (whitelist)
  {auto_id}: { channel_id, name, license_type }
```

---

## 9. Data Models & API

### Match Record (Firestore)

```json
{
  "match_id": "uuid-1234",
  "ingest_id": "uuid-5678",
  "game_id": "EPL-TeamA-TeamB-2026-04-22",
  "source": {
    "url": "https://youtube.com/watch?v=...",
    "platform": "YouTube",
    "channel_id": "UCxyz...",
    "title": "TeamA vs TeamB Live EPL",
    "channel_age_days": 3
  },
  "ingest_time": "2026-04-22T18:45:00Z",
  "tier0": {
    "result": "PASS",
    "priority": "HIGH",
    "title_score": 0.91
  },
  "tier1": {
    "fired": true,
    "match": false,
    "visual": { "match_ratio": 0.42, "confidence": 0.50 },
    "audio": { "confidence": 0.61 }
  },
  "tier2": {
    "fired": true,
    "match": true,
    "watermark_id": "subscriber-42",
    "ber": 0.031,
    "confidence": 0.88
  },
  "tier3": {
    "fired": false
  },
  "composite_confidence": 0.943,
  "decision": {
    "action": "takedown",
    "issued_at": "2026-04-22T18:45:12Z",
    "case_id": "DMCA-20260422-001"
  }
}
```

### FastAPI Review Dashboard

```python
# api/main.py
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from google.cloud import firestore
from pydantic import BaseModel

app = FastAPI(title="Piracy Detector Review Dashboard")
db = firestore.Client()

@app.get("/")
async def dashboard():
    """Serve a simple review dashboard."""
    return HTMLResponse(open("templates/dashboard.html").read())

@app.post("/ingest/manual")
async def manual_ingest(url: str, game_id: str, priority: str = "HIGH"):
    """Submit a URL manually for priority review."""
    import uuid
    from google.cloud import pubsub_v1, json
    publisher = pubsub_v1.PublisherClient()
    payload = {
        "url": url, "game_id": game_id, "priority": priority,
        "ingest_id": str(uuid.uuid4()), "platform": "manual",
        "channel_id": "manual", "title": "Manual submission",
        "upload_time": datetime.now(timezone.utc).isoformat(),
        "channel_age_days": 0
    }
    publisher.publish("projects/{project}/topics/raw_urls", json.dumps(payload).encode())
    return {"status": "queued", "ingest_id": payload["ingest_id"]}

@app.get("/status/{ingest_id}")
async def get_status(ingest_id: str):
    docs = db.collection("match_records").where("ingest_id", "==", ingest_id).stream()
    records = [d.to_dict() for d in docs]
    if not records:
        raise HTTPException(404, "Not found")
    return records[0]

@app.get("/review/queue")
async def get_review_queue(status: str = "pending", limit: int = 50):
    docs = (
        db.collection("review_queue")
        .where("status", "==", status)
        .order_by("created_at", direction=firestore.Query.DESCENDING)
        .limit(limit)
        .stream()
    )
    return [{"id": d.id, **d.to_dict()} for d in docs]

class ReviewDecision(BaseModel):
    approved: bool
    analyst_note: str = ""

@app.post("/review/{review_id}")
async def submit_review(review_id: str, decision: ReviewDecision, analyst_id: str):
    doc_ref = db.collection("review_queue").document(review_id)
    doc = doc_ref.get()
    if not doc.exists:
        raise HTTPException(404, "Review item not found")
    
    doc_ref.update({
        "status": "approved" if decision.approved else "rejected",
        "analyst_id": analyst_id,
        "analyst_note": decision.analyst_note,
        "reviewed_at": datetime.now(timezone.utc)
    })
    
    if decision.approved:
        match_record = doc.to_dict()["match_record"]
        from enforcement import run_enforcement
        run_enforcement(match_record)
    
    return {"status": "recorded"}

@app.post("/games")
async def register_game(game: dict):
    """Register a new game to monitor."""
    db.collection("games").document(game["game_id"]).set(game)
    return {"status": "registered", "game_id": game["game_id"]}

@app.get("/games")
async def list_games():
    docs = db.collection("games").where("status", "==", "active").stream()
    return [d.to_dict() for d in docs]
```

---

## 10. Monitoring & Alerting

### Cloud Logging (built-in, free tier)

All services emit structured JSON logs with a common set of fields:

```python
# logging_utils.py
import logging, json, sys
from datetime import datetime, timezone

def get_logger(service_name: str):
    logger = logging.getLogger(service_name)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))  # Cloud Logging ingests JSON from stdout
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger

def log_event(logger, event_type: str, ingest_id: str = None, **kwargs):
    logger.info(json.dumps({
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "event_type": event_type,
        "ingest_id": ingest_id,
        **kwargs
    }))
```

### Key Log-Based Metrics to Create in Cloud Monitoring

| Metric | Log Filter | Alert Threshold |
|---|---|---|
| `piracy/urls_ingested` | `event_type="url_ingested"` | — |
| `piracy/tier0_skip_rate` | `event_type="tier0_skip"` | > 95% (scraper broken?) |
| `piracy/tier1_match_rate` | `event_type="tier1_match"` | — |
| `piracy/takedowns_issued` | `event_type="dmca_issued"` | — |
| `piracy/false_positives` | `event_type="review_rejected"` | > 5/day |
| `piracy/download_failures` | `event_type="download_failed"` | > 30% failure rate |

**Setting up alerts in Cloud Monitoring:**
1. Go to Cloud Monitoring → Alerting → Create Policy
2. Use Log-Based Metric as the condition
3. Email notification for: download failure rate > 30%, zero detections during a known live event window

### Simple SLOs (Realistic for Free Tier Scale)

| SLO | Target |
|---|---|
| URL to tier1 result | < 3 minutes |
| URL to enforcement decision | < 10 minutes |
| False positive rate (takedowns reversed) | < 2% per month |
| System availability during event windows | > 95% |

---

## 11. Implementation Sequence

### Phase 1 — Core Skeleton (Week 1–2)
Goal: End-to-end message flow, nothing actually runs on video yet.

- [ ] Create GCP project, enable APIs: Cloud Run, Pub/Sub, Firestore, Cloud Storage, YouTube Data API v3
- [ ] Create Pub/Sub topics: `raw_urls`, `video_chunks`, `detection_results`
- [ ] Create Firestore collections and set up TTL field for `url_seen`
- [ ] Create Cloud Storage buckets with lifecycle rules (temp-clips: 2h deletion)
- [ ] Build and deploy scraper service — YouTube Live search → `raw_urls`
- [ ] Build and deploy downloader service — consume `raw_urls`, yt-dlp partial download, upload to GCS, publish to `video_chunks`
- [ ] Implement Tier 0 (metadata filter) inside downloader service
- [ ] Set up Cloud Scheduler to trigger scraper during test event windows
- [ ] Write a test that traces one URL end-to-end through ingestion

**Deliverable:** A URL goes in, a clip comes out in GCS, all topics have messages flowing.

---

### Phase 2 — Tier 1 Fingerprinting (Week 3–4)
Goal: Detect casual piracy with pHash + audio.

- [ ] Build reference generator script — takes an official video, produces `phash_frames.json` and `audio_fingerprint.npy` in GCS
- [ ] Implement `tier1_visual.py` — multi-zone pHash extraction + Hamming comparison against reference
- [ ] Implement `tier1_audio.py` — mel-spectrogram fingerprint + cosine similarity
- [ ] Build detector service — consumes `video_chunks`, runs Tier 1, writes result to `match_records` in Firestore
- [ ] Build basic FastAPI service with `/status/{ingest_id}` and `/review/queue` endpoints
- [ ] Write integration test: lightly re-encode an official clip (color shift, minor crop), verify Tier 1 detects it

**Deliverable:** System detects casual re-uploads. Test report showing detection accuracy on 10+ modified clips.

---

### Phase 3 — Watermarking & Enforcement Loop (Week 5–7)
Goal: Attribution + actual enforcement decisions.

- [ ] Implement `watermark_embed.py` — DCT spread-spectrum embedder
- [ ] Implement `watermark_extract.py` — extractor + BER scoring + multi-frame aggregation
- [ ] Robustness test: embed → re-encode H.264 at various quality levels → extract → measure BER
- [ ] Integrate watermark extraction as Tier 2 in detector service
- [ ] Build key registry in Firestore: `{game_id, seed, subscriber_id}` with IAM-scoped access
- [ ] Implement `decision_engine.py` — composite confidence scoring, decision rules
- [ ] Implement `enforcement.py` — DMCA notice generation, audit log to Cloud Storage
- [ ] Implement whitelist check and two-signal safety gate for automated takedowns
- [ ] Add analyst review flow to FastAPI — `/review/{review_id}` POST endpoint
- [ ] Build minimal review dashboard HTML page served by FastAPI

**Deliverable:** Full pipeline from URL discovery to enforcement decision. Human reviewer can see flagged items and approve/reject.

---

### Phase 4 — Semantic Layer & Hardening (Week 8–10)
Goal: Catch adversarial content, production-grade reliability.

- [ ] Implement `tier3_ocr.py` — EasyOCR scoreboard text extraction + event timeline matching
- [ ] Implement FAISS semantic index — ResNet-50 embeddings for reference frames
- [ ] Integrate Tier 3 into detector service (triggered only for HIGH/CRITICAL unmatched clips)
- [ ] Add structured logging to all services with `log_event()` utility
- [ ] Set up Cloud Monitoring log-based metrics and alert policies
- [ ] Load test: simulate a major event (50 URLs/minute for 30 minutes), measure lag and error rates
- [ ] Add `ban_source` logic — 3+ confirmed matches from one channel in 24h → add to blocklist
- [ ] Document watermark key rotation procedure
- [ ] Run a red-team exercise: attempt to evade detection with 5 different modification techniques. Document results.

**Deliverable:** Full pipeline with Tier 3. Monitoring dashboards live. Load test report.

---

## 12. File & Folder Structure

```
piracy-detector/
│
├── services/
│   ├── scraper/
│   │   ├── main.py            # Cloud Run entrypoint, Pub/Sub push handler
│   │   ├── youtube_search.py  # YouTube Data API v3 wrapper
│   │   ├── reddit_scraper.py  # praw-based Reddit search (Phase 2+)
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   │
│   ├── downloader/
│   │   ├── main.py            # Consume raw_urls, yt-dlp, upload to GCS
│   │   ├── dedup.py           # Firestore URL deduplication
│   │   ├── tier0.py           # Metadata & heuristic filter
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   │
│   ├── detector/
│   │   ├── main.py            # Consume video_chunks, orchestrate tiers
│   │   ├── tier1_visual.py    # Multi-zone pHash
│   │   ├── tier1_audio.py     # Mel-spectrogram audio fingerprint
│   │   ├── tier2_watermark.py # watermark_embed + watermark_extract
│   │   ├── tier3_ocr.py       # EasyOCR scoreboard (Phase 4)
│   │   ├── tier3_faiss.py     # ResNet-50 + FAISS index (Phase 4)
│   │   ├── decision_engine.py # Confidence scoring + decision rules
│   │   ├── enforcement.py     # DMCA, audit log, review queue
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   │
│   └── api/
│       ├── main.py            # FastAPI review dashboard
│       ├── templates/
│       │   └── dashboard.html # Minimal analyst review UI
│       ├── requirements.txt
│       └── Dockerfile
│
├── tools/
│   ├── reference_generator.py # Pre-game: generate pHash/audio/watermark reference artifacts
│   ├── embed_broadcast.py     # Wrap FFmpeg to embed watermarks into official stream
│   └── test_pipeline.py       # End-to-end integration test
│
├── infra/
│   ├── setup.sh               # GCP project setup script (APIs, buckets, topics, Firestore)
│   ├── deploy.sh              # Cloud Run deploy script for all services
│   └── lifecycle_policies.json # GCS bucket lifecycle rules
│
├── tests/
│   ├── test_tier0.py
│   ├── test_tier1.py
│   ├── test_tier2.py
│   └── fixtures/              # Sample clips, reference data for testing
│
└── README.md
```

---

## 13. Algorithm Reference

### Detection Algorithms

| Algorithm | Python Library | Signal | Robustness | Cost |
|---|---|---|---|---|
| Multi-zone pHash | `imagehash` | Video frames | Color shifts, minor crop, re-encode | Very low (CPU ms) |
| wHash (wavelet) | `imagehash` | Video frames | Scaling, blur | Very low (CPU ms) |
| Mel-spectrogram cosine | `librosa` | Audio | Re-encode, mild EQ | Low (CPU seconds) |
| DCT spread-spectrum watermark | `numpy`, `scipy` | Y-channel DCT | Re-encode, 30% crop, color grade | Low-medium (CPU seconds) |
| Scoreboard OCR | `easyocr` | On-screen text | Anything that leaves text visible | Medium (CPU seconds) |
| ResNet-50 embedding + FAISS | `torch`, `faiss-cpu` | Semantic scene | Pixel distortions, re-encoding | Medium (CPU; GPU optional) |

### Hamming Distance Thresholds for pHash

| Hamming Distance | Interpretation |
|---|---|
| 0–5 | Near-identical (same source, trivial re-encode) |
| 6–10 | Very likely same content (minor transforms) |
| 11–15 | Possibly same content (moderate transforms) — needs supporting signal |
| 16–25 | Unlikely match — different content or heavy modification |
| > 25 | Different content |

### Confidence Score Interpretation

| Score | Interpretation | Typical Action |
|---|---|---|
| ≥ 0.97 | Near-certain match | Automated takedown (with safety checks) |
| 0.90–0.97 | Strong match | Revenue claim / monetize |
| 0.75–0.90 | Probable match | Warning notice |
| 0.60–0.75 | Possible match | Human review |
| < 0.60 | Weak signal | Monitor only |

### GCP Free Tier Limits to Watch

| Resource | Free Limit | Danger Zone |
|---|---|---|
| YouTube Data API | 10,000 units/day (search = 100 units) | > 100 searches/day |
| Firestore reads | 50,000/day | > 40,000 reads/day |
| Firestore writes | 20,000/day | > 15,000 writes/day |
| Cloud Storage egress | 1 GB/day | > 800 MB egress/day |
| Cloud Run CPU | 360,000 GB-seconds/month | Heavy Tier 3 inference |

**Mitigation:** Cache reference artifacts in memory within a Cloud Run instance (warm starts reuse the same process). Load `phash_frames.json` once at startup for active games, not per-request.

---

*Version 1.0 — April 2026 | Simplified for GCP Free Tier, Python-only stack.*
*Phases 1–3 are independently deployable and testable. Phase 4 adds semantic detection as an optional upgrade.*
