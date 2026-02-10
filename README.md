# SentiCloud: Scalable Cloud-Based Parallel Sentiment Analysis

SentiCloud is a cloud-native framework for distributed sentiment analysis built on Google Cloud Platform (GCP). It leverages Kubernetes for horizontal scaling and Pub/Sub for asynchronous message processing.

## Project Overview

SentiCloud enables scalable sentiment analysis by distributing workloads across multiple containerized worker nodes. The system architecture consists of:

1. Data ingestion pipeline using Cloud Pub/Sub
2. Distributed worker nodes running in Google Kubernetes Engine (GKE)
3. Results aggregation and visualization
4. Web-based dashboard for monitoring and control

## Features

- Asynchronous message-based architecture for horizontal scaling
- Automatic scaling based on workload using Kubernetes HPA
- Fault-tolerant processing with message acknowledgment
- Real-time dashboard with sentiment distribution visualization
- Containerized deployment for easy scaling and management

## Architecture Diagram

```
Data Streams → Cloud Pub/Sub (senticloud-raw-topic) → GKE Cluster (Multi-node)
                                                   ↓
                                               Worker Pods
                                                   ↓
                           Google Cloud Storage ← Results Aggregator
```

## Installation & Setup

### Prerequisites

- Google Cloud Platform account
- `gcloud` CLI installed and configured
- `kubectl` installed

### GCP Setup

1. Create a new GCP project:
   ```bash
   gcloud projects create PROJECT_ID
   gcloud config set project PROJECT_ID
   ```

2. Enable required APIs:
   ```bash
   gcloud services enable pubsub.googleapis.com container.googleapis.com storage.googleapis.com
   ```

3. Create Cloud Storage buckets:
   ```bash
   gsutil mb -l us-central1 gs://PROJECT_ID-data
   gsutil mb -l us-central1 gs://PROJECT_ID-models
   ```

4. Set up Pub/Sub topics and subscriptions:
   ```bash
   gcloud pubsub topics create senticloud-raw-topic
   gcloud pubsub topics create processed-results-topic
   gcloud pubsub subscriptions create raw-data-sub --topic=senticloud-raw-topic
   gcloud pubsub subscriptions create senticloud-results-sub --topic=processed-results-topic
   ```

5. Create a GKE cluster:
   ```bash
   gcloud container clusters create senticloud-cluster \
     --num-nodes=3 \
     --zone=us-central1-a \
     --enable-autoscaling \
     --min-nodes=3 \
     --max-nodes=10
   ```

### Deployment

1. Clone the repository:
   ```bash
   git clone https://github.com/yourusername/senticloud.git
   cd senticloud
   ```

2. Update configuration:
   - Edit project IDs and configuration in `k8s/*.yaml` files
   - Update environment variables in `Dockerfile.*` files

3. Build and deploy using Cloud Build:
   ```bash
   gcloud builds submit --config=cloudbuild.yaml .
   ```

4. Start the web dashboard:
   ```bash
   python app.py --project PROJECT_ID --bucket PROJECT_ID-data
   ```

## Running a Benchmark

You can test the system's performance using the benchmark script:

```bash
python src/benchmark.py --project PROJECT_ID --bucket PROJECT_ID-data --batch-size 50
```

## Web Dashboard

The web dashboard provides monitoring and control features:

- Real-time sentiment distribution visualization
- Worker performance monitoring
- Data upload interface
- Quick demo for testing the system

Access the dashboard at http://localhost:8080 after starting the application.