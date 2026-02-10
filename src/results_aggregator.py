#!/usr/bin/env python3
"""
results_aggregator.py - Module for aggregating sentiment analysis results
"""
import os
import json
import time
import argparse
import logging
from google.cloud import pubsub_v1, storage
import pandas as pd
from concurrent.futures import ThreadPoolExecutor

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('results_aggregator')

class ResultsAggregator:
    """Aggregates and processes sentiment analysis results from Pub/Sub"""
    
    def __init__(self, project_id, subscription_id, bucket_name):
        """Initialize the results aggregator with project, subscription and bucket details"""
        self.project_id = project_id
        self.subscription_id = subscription_id
        self.bucket_name = bucket_name
        
        # Initialize Pub/Sub and Storage clients
        self.subscriber = pubsub_v1.SubscriberClient()
        self.storage_client = storage.Client()
        self.subscription_path = self.subscriber.subscription_path(project_id, subscription_id)
        
        # Results storage
        self.results_data = []
        self.processed_batches = set()
        self.last_save_time = time.time()
        self.save_interval = 60  # Save every 60 seconds
        
        # For storing futures from subscriber
        self.futures = []
        
    def save_to_gcs(self, force=False):
        """Save aggregated results to GCS"""
        current_time = time.time()
        if not force and (current_time - self.last_save_time < self.save_interval):
            return
            
        if not self.results_data:
            logger.info("No results to save")
            return
            
        try:
            # Convert results to DataFrame for analysis
            df = pd.DataFrame(self.results_data)
            
            # Generate timestamp for the filename
            timestamp = int(time.time())
            
            # Calculate summary statistics
            summary = {
                'total_processed': len(df),
                'positive_count': len(df[df['label'] == 'POSITIVE']),
                'negative_count': len(df[df['label'] == 'NEGATIVE']),
                'average_positive_score': df[df['label'] == 'POSITIVE']['score'].mean(),
                'average_negative_score': df[df['label'] == 'NEGATIVE']['score'].mean(),
                'processing_timestamp': timestamp
            }
            
            # Save detailed results
            detailed_filename = f"results/detailed/sentiment_results_{timestamp}.csv"
            self._upload_to_gcs(df.to_csv(index=False), detailed_filename)
            
            # Save summary
            summary_filename = f"results/summary/sentiment_summary_{timestamp}.json"
            self._upload_to_gcs(json.dumps(summary), summary_filename)
            
            logger.info(f"Saved {len(df)} results to GCS")
            
            # Clear processed data to free memory
            self.results_data = []
            self.last_save_time = current_time
            
        except Exception as e:
            logger.error(f"Error saving results to GCS: {e}")
    
    def _upload_to_gcs(self, content, filename):
        """Upload content to a GCS file"""
        bucket = self.storage_client.bucket(self.bucket_name)
        blob = bucket.blob(filename)
        
        if isinstance(content, str):
            blob.upload_from_string(content)
        else:
            blob.upload_from_string(content, content_type='text/csv')
    
    def callback(self, message):
        """Callback function for processing Pub/Sub messages"""
        logger.info(f"Received results message ID: {message.message_id}")
        try:
            message_data = json.loads(message.data.decode('utf-8'))
            batch_id = message_data.get('batch_id')
            worker_id = message_data.get('worker_id')
            results = message_data.get('results', [])
            
            # Check if we've already processed this batch
            if batch_id in self.processed_batches:
                logger.warning(f"Duplicate batch ID {batch_id} from worker {worker_id}, skipping")
                message.ack()
                return
                
            logger.info(f"Processing results batch {batch_id} from worker {worker_id}: {len(results)} items")
            
            # Add worker_id and batch_id to each result for tracking
            for result in results:
                result['worker_id'] = worker_id
                result['batch_id'] = batch_id
                
            # Store the results
            self.results_data.extend(results)
            self.processed_batches.add(batch_id)
            
            # Save periodically
            self.save_to_gcs()
            
            # Acknowledge the message
            message.ack()
            
        except Exception as e:
            logger.error(f"Error processing results message: {e}")
            # Don't acknowledge to allow redelivery
    
    def start_aggregator(self):
        """Start the aggregator to listen for result messages"""
        logger.info(f"Starting aggregator, listening on {self.subscription_path}")
        
        streaming_pull_future = self.subscriber.subscribe(
            self.subscription_path, callback=self.callback
        )
        self.futures.append(streaming_pull_future)
        
        # Keep the main thread from exiting
        try:
            streaming_pull_future.result()
        except Exception as e:
            streaming_pull_future.cancel()
            logger.error(f"Streaming pull future terminated: {e}")
    
    def stop_aggregator(self):
        """Stop the aggregator and clean up resources"""
        # Final save before stopping
        self.save_to_gcs(force=True)
        
        for future in self.futures:
            future.cancel()
        self.subscriber.close()
        logger.info("Aggregator stopped")

def main():
    """Main function to run the results aggregator"""
    parser = argparse.ArgumentParser(description='Aggregate sentiment analysis results')
    parser.add_argument('--project', required=True, help='GCP Project ID')
    parser.add_argument('--subscription', required=True, help='Pub/Sub subscription for results')
    parser.add_argument('--bucket', required=True, help='GCS bucket for storing results')
    parser.add_argument('--save-interval', type=int, default=60, 
                        help='Interval in seconds between saves to GCS')
    
    args = parser.parse_args()
    
    aggregator = ResultsAggregator(
        project_id=args.project,
        subscription_id=args.subscription,
        bucket_name=args.bucket
    )
    aggregator.save_interval = args.save_interval
    
    try:
        aggregator.start_aggregator()
    except KeyboardInterrupt:
        logger.info("Aggregator interrupted, shutting down...")
    finally:
        aggregator.stop_aggregator()

if __name__ == '__main__':
    main()