#!/usr/bin/env python3
"""
sentiment_worker.py - Worker module that processes messages from Pub/Sub and performs sentiment analysis
"""
import os
import json
import time
import argparse
import logging
from google.cloud import pubsub_v1
import torch
from transformers import pipeline
from concurrent.futures import ThreadPoolExecutor

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('sentiment_worker')

class SentimentWorker:
    """Worker that processes messages and performs sentiment analysis"""
    
    def __init__(self, project_id, subscription_id, results_topic_id, model_name="distilbert-base-uncased-finetuned-sst-2-english"):
        """Initialize the sentiment worker with project and subscription details"""
        self.project_id = project_id
        self.subscription_id = subscription_id
        self.results_topic_id = results_topic_id
        self.model_name = model_name
        
        # Initialize Pub/Sub clients
        self.subscriber = pubsub_v1.SubscriberClient()
        self.publisher = pubsub_v1.PublisherClient()
        self.subscription_path = self.subscriber.subscription_path(project_id, subscription_id)
        self.topic_path = self.publisher.topic_path(project_id, results_topic_id)
        self.dashboard_topic_path = self.publisher.topic_path(project_id, "senticloud-results-topic-dashboard")

        # Load sentiment analysis model
        logger.info(f"Loading sentiment analysis model: {model_name}")
        self.sentiment_pipeline = self._load_model()
        logger.info("Model loaded successfully")
        
        # For storing futures from subscriber
        self.futures = []
        
        # Track processed message IDs to avoid duplicate processing
        self.processed_message_ids = set()
        
    def _load_model(self):
        """Load the sentiment analysis model"""
        return pipeline(
            "sentiment-analysis",
            model=self.model_name,
            device=0 if torch.cuda.is_available() else -1
        )
    
    def analyze_sentiment(self, text):
        """Analyze sentiment of a text and return the result"""
        try:
            if not text or len(text.strip()) == 0:
                return {
                    'text': text,
                    'label': 'NEUTRAL',
                    'score': 0.5,
                    'processed_time': time.time()
                }
                
            result = self.sentiment_pipeline(
                text,
                truncation=True,
                max_length=512
            )
            return {
                'text': text[:100] + ('...' if len(text) > 100 else ''),  # Truncate text for results
                'label': result[0]['label'],
                'score': float(result[0]['score']),
                'processed_time': time.time()
            }
        except Exception as e:
            logger.error(f"Error analyzing sentiment: {str(e)}")
            # Return neutral sentiment on error to prevent pipeline failure
            return {
                'text': text[:100] + ('...' if len(text) > 100 else ''),
                'label': 'ERROR',
                'score': 0.0,
                'error': str(e),
                'processed_time': time.time()
            }
    
    def process_batch(self, batch_data):
        """Process a batch of data with the sentiment analysis model"""
        results = []
        # Use a smaller thread pool to avoid memory issues
        with ThreadPoolExecutor(max_workers=5) as executor:
            futures = [executor.submit(self.analyze_sentiment, text) for text in batch_data]
            for future in futures:
                try:
                    result = future.result(timeout=30)  # Add timeout to prevent hanging
                    results.append(result)
                except Exception as e:
                    logger.error(f"Error processing item in batch: {str(e)}")
                    # Add error result to maintain count
                    results.append({
                        'text': 'Error processing text',
                        'label': 'ERROR',
                        'score': 0.0,
                        'error': str(e),
                        'processed_time': time.time()
                    })
        return results
    
def publish_results(self, results, batch_id):
    """Publish results to both the results and dashboard topics"""
    if not results:
        logger.warning(f"No results to publish for batch {batch_id}")
        return None
    message_data = {
        'batch_id': batch_id,
        'worker_id': os.environ.get('HOSTNAME', 'local-worker'),
        'result_count': len(results),
        'results': results,
        'timestamp': time.time()
    }

    data = json.dumps(message_data).encode('utf-8')

    # Publish to main topic (aggregator)
    try:
        future = self.publisher.publish(self.topic_path, data)
        message_id = future.result(timeout=30)
        logger.info(f"Published results for batch {batch_id} with message ID: {message_id}")
    except Exception as e:
        logger.error(f"Error publishing results for batch {batch_id}: {str(e)}")

    # Publishing to dashboard topic
    try:
        future_dashboard = self.publisher.publish(self.dashboard_topic_path, data)
        dashboard_message_id = future_dashboard.result(timeout=30)
        logger.info(f"Published results for dashboard for batch {batch_id} with message ID: {dashboard_message_id}")
    except Exception as e:
        logger.error(f"Error publishing results to dashboard topic for batch {batch_id}: {str(e)}")

    return True

    
    def callback(self, message):
        """Callback function for processing Pub/Sub messages"""
        start_time = time.time()
        
        # Check if we've already processed this message
        if message.message_id in self.processed_message_ids:
            logger.info(f"Already processed message ID: {message.message_id}, acknowledging")
            message.ack()
            return
            
        logger.info(f"Received message ID: {message.message_id}")
        try:
            message_data = json.loads(message.data.decode('utf-8'))
            batch_id = message_data.get('batch_id')
            data_items = message_data.get('data', [])
            
            if not data_items:
                logger.warning(f"Empty batch {batch_id}, acknowledging")
                message.ack()
                self.processed_message_ids.add(message.message_id)
                return
                
            logger.info(f"Processing batch {batch_id} with {len(data_items)} items")
            
            # Process the batch in smaller chunks to avoid memory issues
            chunk_size = min(50, len(data_items))
            all_results = []
            
            for i in range(0, len(data_items), chunk_size):
                chunk = data_items[i:i+chunk_size]
                logger.info(f"Processing chunk {i//chunk_size + 1}/{(len(data_items)-1)//chunk_size + 1} of batch {batch_id}")
                results = self.process_batch(chunk)
                all_results.extend(results)
            
            # Publish results
            self.publish_results(all_results, batch_id)
            
            # Add to processed set and acknowledge
            self.processed_message_ids.add(message.message_id)
            message.ack()
            
            end_time = time.time()
            logger.info(f"Completed processing batch {batch_id} in {end_time - start_time:.2f} seconds")
            
        except Exception as e:
            logger.error(f"Error processing message: {str(e)}")
            # Only acknowledge if it's a parsing error, not a processing error
            if "Expecting value" in str(e) or "Invalid control character" in str(e):
                logger.warning("Invalid message format, acknowledging to remove from queue")
                message.ack()
                self.processed_message_ids.add(message.message_id)
            
    def start_worker(self):
        """Start the worker to listen for messages"""
        logger.info(f"Starting worker, listening on {self.subscription_path}")
        
        # Limit concurrent message processing to avoid overloading the worker
        flow_control = pubsub_v1.types.FlowControl(max_messages=5)
        
        streaming_pull_future = self.subscriber.subscribe(
            self.subscription_path, 
            callback=self.callback,
            flow_control=flow_control
        )
        self.futures.append(streaming_pull_future)
        
        # Keep the main thread from exiting
        try:
            streaming_pull_future.result()
        except Exception as e:
            streaming_pull_future.cancel()
            logger.error(f"Streaming pull future terminated: {e}")
    
    def stop_worker(self):
        """Stop the worker and clean up resources"""
        for future in self.futures:
            future.cancel()
        self.subscriber.close()
        logger.info("Worker stopped")

def main():
    """Main function to run the sentiment worker"""
    parser = argparse.ArgumentParser(description='Worker for sentiment analysis')
    parser.add_argument('--project', required=True, help='GCP Project ID')
    parser.add_argument('--subscription', required=True, help='Pub/Sub subscription for incoming data')
    parser.add_argument('--results-topic', required=True, help='Pub/Sub topic for results')
    parser.add_argument('--model', default="distilbert-base-uncased-finetuned-sst-2-english", 
                        help='Sentiment analysis model to use')
    
    args = parser.parse_args()
    
    worker = SentimentWorker(
        project_id=args.project,
        subscription_id=args.subscription,
        results_topic_id=args.results_topic,
        model_name=args.model
    )
    
    try:
        worker.start_worker()
    except KeyboardInterrupt:
        logger.info("Worker interrupted, shutting down...")
    finally:
        worker.stop_worker()

if __name__ == '__main__':
    main()