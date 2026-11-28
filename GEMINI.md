# PiracyDetector - Gemini Context

This project is a Live Sports Piracy Detector designed to discover, analyze, and enforce actions against unauthorized live sports re-streams.

## Project Overview

The system operates as a multi-tier detection pipeline using Python-based microservices deployed on Google Cloud Platform (GCP).

### Core Architecture
- **Scraper Service (`services/scraper`)**: Discovers candidate URLs from YouTube search (and potentially other sources) and publishes them to a Pub/Sub topic (`raw_urls`).
- **Downloader Service (`services/downloader`)**: Consumes URLs, performs deduplication via Firestore, runs **Tier 0** (metadata/heuristic) filtering, and downloads short video clips (30s) to Cloud Storage.
- **Detector Service**: (Planned) Runs three tiers of detection on downloaded clips:
    - **Tier 1**: Fast fingerprinting (Visual pHash + Audio spectral matching).
    - **Tier 2**: Forensic watermarking extraction.
    - **Tier 3**: Semantic verification (OCR + Scene embedding).
- **Decision & Enforcement Engine**: Aggregates results, computes confidence scores, and issues automated takedowns or flags for human review.
- **Review Dashboard (`app/`)**: A FastAPI-based interface for analysts to review flagged items and manage detections.

### Technology Stack
- **Language**: Python 3.10+
- **Infrastructure**: Google Cloud Platform (Cloud Run, Pub/Sub, Firestore, Cloud Storage, Cloud Scheduler).
- **Video Processing**: `yt-dlp`, `ffmpeg`, `imagehash`, `librosa`.
- **API**: FastAPI, Pydantic.

## Getting Started

### Infrastructure Setup
The infrastructure is managed via shell scripts in the `infra/` directory.
- Run `bash infra/setup.sh` to enable necessary GCP APIs, create Pub/Sub topics, and initialize Cloud Storage buckets.

### Local Development
1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
   Each service in `services/` also has its own `requirements.txt` for containerization.
2. Configuration:
   Create a `.env` file in the project root with the following variables (refer to `app/core/config.py`):
   ```env
   PROJECT_ID=your-gcp-project-id
   GOOGLE_API_KEY=your-youtube-api-key
   ```

### Building and Running
- **Scraper Service**:
  ```bash
  cd services/scraper
  uvicorn main:app --reload --port 8081
  ```
- **Downloader Service**:
  ```bash
  cd services/downloader
  python main.py
  ```
- **Review Dashboard**:
  ```bash
  uvicorn app.main:app --reload
  ```

## Development Conventions

- **Surgical Changes**: When modifying existing services, prioritize maintaining the Pub/Sub message schema to avoid breaking downstream components.
- **Testing**:
    - Project-wide tests are located in `tests/`.
    - Verification scripts for tokens and API access are available in `tests/get_tokens.py`.
- **GCP First**: The system is designed to leverage GCP managed services. Avoid introducing heavy local dependencies like databases (use Firestore) or message brokers (use Pub/Sub).
- **Error Handling**: Use structured logging as the Cloud Run logs are ingested into Google Cloud Logging.

## Project Status
Refer to `PLAN.md` for the detailed implementation sequence and status of various detection tiers. Currently, the core skeleton (Phase 1) is in place, with Scraper and Downloader services implemented.
