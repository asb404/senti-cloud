#!/usr/bin/env python3
"""
benchmark.py - Script to test and benchmark the SentiCloud system
"""
import os
import time
import argparse
import json
import logging
import csv
import pandas as pd
import matplotlib.pyplot as plt
from google.cloud import storage, pubsub_v1

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('benchmark')

class SentiCloudBenchmark:
    """Benchmark the SentiCloud system performance"""
    
    def __init__(self, project_id, bucket_name, raw_topic_id="senticloud-raw-topic", 
                 results_subscription_id="senticloud-results-sub"):
        """Initialize the benchmark with project details"""
        self.project_id = project_id
        self.bucket_name = bucket_name
        self.raw_topic_id = raw_topic_id
        self.results_subscription_id = results_subscription_id
        
        # Initialize clients
        self.storage_client = storage.Client()
        self.publisher = pubsub_v1.PublisherClient()
        self.subscriber = pubsub_v1.SubscriberClient()
        
        # Topic and subscription paths
        self.topic_path = self.publisher.topic_path(project_id, raw_topic_id)
        self.subscription_path = self.subscriber.subscription_path(project_id, results_subscription_id)
        
        # Benchmark data
        self.sent_batches = {}
        self.received_results = {}
        self.start_time = None
        
        # Test data file
        self.test_data_file = None
        
    def prepare_test_data(self, count, output_file):
        """Prepare test data for benchmarking"""
        logger.info(f"Generating {count} test data items")
        
        # Create sample data - mix of positive and negative texts
        data = []
        for i in range(count):
            if i % 3 == 0:
                text = f"I really enjoyed this product! It's amazing and works perfectly. Item {i}"
            elif i % 3 == 1:
                text = f"This was a terrible experience. Nothing worked as expected. Item {i}"
            else:
                text = f"The product was okay. Some good features but room for improvement. Item {i}"
            data.append(text)
            
        # Write to file
        with open(output_file, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(['text'])
            for text in data:
                writer.writerow([text])
                
        # Upload to GCS
        self.upload_to_gcs(output_file, f"test-data/{output_file}")
        self.test_data_file = output_file
        
        return data
        
    def upload_to_gcs(self, local_file, gcs_path):
        """Upload a file to GCS"""
        bucket = self.storage_client.bucket(self.bucket_name)
        blob = bucket.blob(gcs_path)
        blob.upload_from_filename(local_file)
        logger.info(f"Uploaded {local_file} to gs://{self.bucket_name}/{gcs_path}")
        
    def send_batch(self, batch_id, data_items):
        """Send a batch of data to Pub/Sub"""
        message_data = {
            'batch_id': batch_id,
            'batch_size': len(data_items),
            'data': data_items
        }
        
        data = json.dumps(message_data).encode('utf-8')
        start_time = time.time()
        
        future = self.publisher.publish(self.topic_path, data)
        message_id = future.result()
        
        end_time = time.time()
        
        self.sent_batches[batch_id] = {
            'message_id': message_id,
            'size': len(data_items),
            'send_time': start_time,
            'confirmed_time': end_time
        }
        
        return message_id
        
    def results_callback(self, message):
        """Callback function for receiving results"""
        try:
            message_data = json.loads(message.data.decode('utf-8'))
            batch_id = message_data.get('batch_id')
            worker_id = message_data.get('worker_id')
            results = message_data.get('results', [])
            
            receive_time = time.time()
            
            if batch_id is None:
                logger.warning(f"Received message without batch_id: {message.message_id}")
                message.ack()
                return
                
            self.received_results[batch_id] = {
                'worker_id': worker_id,
                'result_count': len(results),
                'receive_time': receive_time
            }
            
            # Calculate processing time if we have send data
            if batch_id in self.sent_batches:
                send_time = self.sent_batches[batch_id]['send_time']
                processing_time = receive_time - send_time
                self.received_results[batch_id]['processing_time'] = processing_time
                
                logger.info(f"Received results for batch {batch_id} from {worker_id}: "
                           f"{len(results)} items in {processing_time:.2f} seconds")
            
            # Acknowledge the message
            message.ack()
            
        except Exception as e:
            logger.error(f"Error processing results message: {e}")
            message.ack()  # Acknowledge to prevent redelivery of bad messages
            
    def run_benchmark(self, data, batch_size, max_batches=None, max_wait_time=300):
        """Run the benchmark with the given data"""
        # Split data into batches
        batches = [data[i:i+batch_size] for i in range(0, len(data), batch_size)]
        
        if max_batches:
            batches = batches[:max_batches]
        
        total_items = sum(len(batch) for batch in batches)
        logger.info(f"Starting benchmark with {len(batches)} batches")
        
        # Start the subscriber to receive results
        flow_control = pubsub_v1.types.FlowControl(max_messages=20)
        streaming_pull_future = self.subscriber.subscribe(
            self.subscription_path, 
            callback=self.results_callback,
            flow_control=flow_control
        )
        
        try:
            # Record start time
            self.start_time = time.time()
            
            # Send all batches
            for i, batch in enumerate(batches):
                logger.info(f"Sending batch {i} with {len(batch)} items")
                self.send_batch(i, batch)
                
                # Small delay to avoid overwhelming the system
                time.sleep(0.25)
            
            # Wait for results to come in
            received_items = 0
            
            logger.info(f"Waiting for results to come in (total items: {total_items})")
            
            wait_start = time.time()
            last_log_time = wait_start
            last_received = 0
            
            while received_items < total_items:
                current_time = time.time()
                received_items = sum(result.get('result_count', 0) for result in self.received_results.values())
                
                # Log every 5 seconds
                if current_time - last_log_time >= 5:
                    new_items = received_items - last_received
                    rate = new_items / (current_time - last_log_time) if current_time > last_log_time else 0
                    logger.info(f"Received {received_items}/{total_items} results so far (+"
                                f"{new_items} at {rate:.1f} items/s)")
                    last_log_time = current_time
                    last_received = received_items
                
                # Check if we've waited too long
                if current_time - wait_start > max_wait_time:
                    logger.warning(f"Maximum wait time reached. Received {received_items}/{total_items} results.")
                    break
                    
                time.sleep(1)
            
            # Calculate final metrics
            end_time = time.time()
            total_time = end_time - self.start_time
            
            logger.info(f"Benchmark completed in {total_time:.2f} seconds")
            logger.info(f"Received {received_items}/{total_items} results")
            
            # Create performance report
            self.generate_performance_report()
            
        except KeyboardInterrupt:
            logger.info("Benchmark interrupted")
        finally:
            # Cancel the subscriber
            streaming_pull_future.cancel()
            self.subscriber.close()
            
    def generate_performance_report(self):
        """Generate performance report from benchmark data"""
        if not self.sent_batches or not self.received_results:
            logger.warning("No data available for performance report")
            return
            
        # Create DataFrame for batches that have both send and receive data
        data = []
        for batch_id, sent_data in self.sent_batches.items():
            if batch_id in self.received_results:
                received_data = self.received_results[batch_id]
                row = {
                    'batch_id': batch_id,
                    'batch_size': sent_data['size'],
                    'worker_id': received_data['worker_id'],
                    'processing_time': received_data['processing_time']
                }
                data.append(row)
                
        df = pd.DataFrame(data)
        
        # Calculate metrics
        if not df.empty:
            # Save to CSV
            df.to_csv('benchmark_results.csv', index=False)
            logger.info(f"Saved benchmark results to benchmark_results.csv")
            
            # Print summary statistics
            logger.info("\n--- Performance Summary ---")
            logger.info(f"Total batches processed: {len(df)}")
            logger.info(f"Total items processed: {df['batch_size'].sum()}")
            logger.info(f"Average processing time: {df['processing_time'].mean():.2f} seconds")
            logger.info(f"Minimum processing time: {df['processing_time'].min():.2f} seconds")
            logger.info(f"Maximum processing time: {df['processing_time'].max():.2f} seconds")
            
            # Count by worker
            worker_counts = df['worker_id'].value_counts()
            logger.info("\nDistribution by worker:")
            for worker, count in worker_counts.items():
                logger.info(f"  {worker}: {count} batches")
                
            # Plot processing time distribution
            plt.figure(figsize=(10, 6))
            plt.hist(df['processing_time'], bins=20)
            plt.xlabel('Processing Time (seconds)')
            plt.ylabel('Frequency')
            plt.title('Distribution of Batch Processing Times')
            plt.savefig('processing_time_histogram.png')
            logger.info("Saved processing time histogram to processing_time_histogram.png")
            
            # Plot worker distribution
            plt.figure(figsize=(10, 6))
            worker_counts.plot(kind='bar')
            plt.xlabel('Worker ID')
            plt.ylabel('Number of Batches')
            plt.title('Distribution of Batches by Worker')
            plt.tight_layout()
            plt.savefig('worker_distribution.png')
            logger.info("Saved worker distribution to worker_distribution.png")
            
            # Create aggregate statistics for UI
            agg_stats = {
                'total_batches': int(len(df)),
                'total_processed': int(df['batch_size'].sum()),
                'avg_processing_time': float(df['processing_time'].mean()),
                'min_processing_time': float(df['processing_time'].min()),
                'max_processing_time': float(df['processing_time'].max()),
                'worker_distribution': {k: int(v) for k, v in worker_counts.to_dict().items()},
                'timestamp': float(time.time())
            }
            
            with open('benchmark_stats.json', 'w') as f:
                json.dump(agg_stats, f)
            logger.info("Saved aggregate stats to benchmark_stats.json")
        else:
            logger.warning("No matching data available for performance report")

def main():
    parser = argparse.ArgumentParser(description='Benchmark the SentiCloud system')
    parser.add_argument('--project', required=True, help='GCP Project ID')
    parser.add_argument('--bucket', required=True, help='GCS bucket name')
    parser.add_argument('--topic', default='senticloud-raw-topic', help='Pub/Sub topic for raw data')
    parser.add_argument('--subscription', default='senticloud-results-sub', help='Pub/Sub subscription for results')
    parser.add_argument('--file', help='CSV file with text data (if not provided, will generate test data)')
    parser.add_argument('--generate', type=int, help='Number of test items to generate (if no file provided)')
    parser.add_argument('--batch-size', type=int, default=20, help='Batch size for data distribution')
    parser.add_argument('--max-batches', type=int, help='Maximum number of batches to send')
    parser.add_argument('--max-wait', type=int, default=300, help='Maximum wait time in seconds')
    args = parser.parse_args()
    
    benchmark = SentiCloudBenchmark(
        project_id=args.project,
        bucket_name=args.bucket,
        raw_topic_id=args.topic,
        results_subscription_id=args.subscription
    )

    # Get data either from file or generate it
    data = []
    if args.file:
        # Use provided file
        try:
            # Try to get from GCS first
            bucket = benchmark.storage_client.bucket(args.bucket)
            blob = bucket.blob(f'test-data/{args.file}')
            local_file = args.file
            blob.download_to_filename(local_file)
            logger.info(f"Downloaded {args.file} from GCS")
        except Exception as e:
            logger.warning(f"Could not download from GCS: {e}")
            local_file = args.file
            
        # Read the CSV file
        try:
            df = pd.read_csv(local_file)
            text_column = None
            
            # Try to identify the text column
            for col in df.columns:
                if col.lower() in ['text', 'content', 'review', 'comment']:
                    text_column = col
                    break
                    
            if text_column is None and len(df.columns) > 0:
                text_column = df.columns[0]
                
            if text_column:
                data = df[text_column].dropna().tolist()
                logger.info(f"Loaded {len(data)} items from column '{text_column}'")
            else:
                logger.error("Could not identify text column in CSV")
                return
        except Exception as e:
            logger.error(f"Error reading CSV file: {e}")
            return
    elif args.generate:
        # Generate test data
        output_file = 'generated_test_data.csv'
        data = benchmark.prepare_test_data(args.generate, output_file)
    else:
        logger.error("Either --file or --generate must be specified")
        return
        
    # Limit data size if needed
    if len(data) > 1000 and not args.max_batches:
        logger.warning(f"Limiting data to 1000 items (from {len(data)}). Use --max-batches to override.")
        data = data[:1000]
        
    # Run the benchmark
    benchmark.run_benchmark(
        data, 
        args.batch_size, 
        args.max_batches,
        args.max_wait
    )

if __name__ == '__main__':
    main()