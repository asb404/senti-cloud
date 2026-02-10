#!/usr/bin/env python3
"""
data_ingestion.py - Module for ingesting and distributing data to Cloud Pub/Sub
"""
import os
import json
import argparse
from concurrent.futures import ThreadPoolExecutor
from google.cloud import storage, pubsub_v1

class DataIngestor:
    """Handles data ingestion and distribution to Cloud Pub/Sub"""
    
    def __init__(self, project_id, topic_id, batch_size=100):
        """Initialize the data ingestor with GCP project and topic details"""
        self.project_id = project_id
        self.topic_id = topic_id
        self.batch_size = batch_size
        self.publisher = pubsub_v1.PublisherClient()
        self.storage_client = storage.Client()
        self.topic_path = self.publisher.topic_path(project_id, topic_id)

    def read_from_gcs(self, bucket_name, file_path):
        """Read data from a GCS file"""
        bucket = self.storage_client.bucket(bucket_name)
        blob = bucket.blob(file_path)
        content = blob.download_as_string()
        return content.decode('utf-8').splitlines()

    def split_into_batches(self, data, batch_size=None):
        """Split data into batches for parallel processing"""
        if batch_size is None:
            batch_size = self.batch_size
            
        for i in range(0, len(data), batch_size):
            yield data[i:i + batch_size]

    def publish_message(self, message_data):
        """Publish a message to the Pub/Sub topic"""
        data = json.dumps(message_data).encode('utf-8')
        future = self.publisher.publish(self.topic_path, data)
        return future.result()

    def distribute_data(self, data_lines, max_workers=10):
        """Distribute data in parallel using ThreadPoolExecutor"""
        batches = list(self.split_into_batches(data_lines))
        print(f"Distributing {len(data_lines)} items in {len(batches)} batches")
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = []
            for i, batch in enumerate(batches):
                message_data = {
                    'batch_id': i,
                    'batch_size': len(batch),
                    'data': batch
                }
                future = executor.submit(self.publish_message, message_data)
                futures.append(future)
                
            # Wait for all publishing to complete and collect results
            results = [future.result() for future in futures]
            
        print(f"Successfully published {len(results)} messages")
        return results

    def process_file(self, bucket_name, file_path):
        """Process a single file from GCS and distribute its contents"""
        print(f"Processing file gs://{bucket_name}/{file_path}")
        data_lines = self.read_from_gcs(bucket_name, file_path)
        return self.distribute_data(data_lines)

def main():
    """Main function to run the data ingestion process"""
    parser = argparse.ArgumentParser(description='Ingest and distribute data for sentiment analysis')
    parser.add_argument('--project', required=True, help='GCP Project ID')
    parser.add_argument('--topic', required=True, help='Pub/Sub topic for raw data')
    parser.add_argument('--bucket', required=True, help='GCS bucket name')
    parser.add_argument('--file', required=True, help='Path to file in the bucket')
    parser.add_argument('--batch-size', type=int, default=100, help='Batch size for data distribution')
    
    args = parser.parse_args()
    
    ingestor = DataIngestor(
        project_id=args.project,
        topic_id=args.topic,
        batch_size=args.batch_size
    )
    
    ingestor.process_file(args.bucket, args.file)

if __name__ == '__main__':
    main()