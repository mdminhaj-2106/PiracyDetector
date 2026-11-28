#!/bin/bash
# Setup GCP infrastructure for Live Sports Piracy Detector
# Requires: gcloud CLI, logged in and default project set.

set -e

PROJECT_ID=$(gcloud config get-value project)
echo "Setting up infrastructure for project: $PROJECT_ID"

# Enable APIs
echo "Enabling necessary APIs..."
gcloud services enable \
    run.googleapis.com \
    pubsub.googleapis.com \
    firestore.googleapis.com \
    storage.googleapis.com \
    cloudscheduler.googleapis.com \
    logging.googleapis.com \
    youtube.googleapis.com

# Create Pub/Sub Topics
echo "Creating Pub/Sub topics..."
gcloud pubsub topics create raw_urls || true
gcloud pubsub topics create video_chunks || true
gcloud pubsub topics create detection_results || true

echo "Ensure Firestore is initialized in Native mode in the GCP Console if not done already."

# Create Cloud Storage Buckets
echo "Creating Cloud Storage Buckets..."
# We will use bucket names based on the project id
TEMP_CLIPS_BUCKET="${PROJECT_ID}-temp-clips"
REF_DATA_BUCKET="${PROJECT_ID}-piracy-ref"
EVIDENCE_BUCKET="${PROJECT_ID}-evidence"

gcloud storage buckets create gs://$TEMP_CLIPS_BUCKET --location=US || true
gcloud storage buckets create gs://$REF_DATA_BUCKET --location=US || true
gcloud storage buckets create gs://$EVIDENCE_BUCKET --location=US || true

# Wait for buckets to be available
sleep 5

# Set Lifecycle policies
echo "Setting up lifecycle policy for temporary clips (1 day)"
cat <<EOF > /tmp/temp-clips-lifecycle.json
{
  "rule": [
    {
      "action": {"type": "Delete"},
      "condition": {"age": 1}
    }
  ]
}
EOF
gcloud storage buckets update gs://$TEMP_CLIPS_BUCKET --lifecycle-file=/tmp/temp-clips-lifecycle.json

echo "Infrastructure setup completed."
