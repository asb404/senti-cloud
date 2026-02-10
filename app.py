#!/usr/bin/env python3
"""
app.py - Web Dashboard for SentiCloud
"""
import os
import json
import time
import logging
import threading
import argparse
from datetime import datetime
from flask import Flask, render_template, request, jsonify, redirect, url_for
from google.cloud import storage, pubsub_v1
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')  # Use Agg backend for generating plots without a display
import matplotlib.pyplot as plt
import io
import base64

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('senticloud-dashboard')

# Create Flask app
app = Flask(__name__)
app.config['UPLOAD_FOLDER'] = 'uploads'
app.config['MAX_CONTENT_LENGTH'] = 16 * 1024 * 1024  # 16MB max upload

# Define custom filters
@app.template_filter('timestamp_to_datetime')
def timestamp_to_datetime(timestamp):
    """Convert UNIX timestamp to formatted datetime string"""
    return datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S')

# Ensure upload directory exists
os.makedirs(app.config['UPLOAD_FOLDER'], exist_ok=True)

# Global variables for system status
system_status = {
    'workers': {},
    'processing_stats': {
        'total_processed': 0,
        'avg_processing_time': 0,
        'positive_count': 0,
        'negative_count': 0,
        'neutral_count': 0
    },
    'recent_results': [],
    'last_updated': time.time()
}

# Configuration
config = {
    'project_id': None,
    'bucket_name': None,
    'raw_topic_id': 'senticloud-raw-topic',
    'results_subscription_id': 'senticloud-results-sub',
    'max_recent_results': 100
}

# GCP Clients
storage_client = None
publisher = None
subscriber = None
subscription_path = None

def initialize_gcp_clients():
    """Initialize GCP clients with provided configuration"""
    global storage_client, publisher, subscriber, subscription_path
    
    if not config['project_id']:
        logger.error("Project ID not set. Please configure app before starting.")
        return False
        
    try:
        storage_client = storage.Client()
        publisher = pubsub_v1.PublisherClient()
        subscriber = pubsub_v1.SubscriberClient()
        
        subscription_path = subscriber.subscription_path(
            config['project_id'], 
            config['results_subscription_id']
        )
        
        logger.info("GCP clients initialized successfully")
        return True
    except Exception as e:
        logger.error(f"Error initializing GCP clients: {e}")
        return False

def results_callback(message):
    """Callback function for receiving results from Pub/Sub"""
    try:
        message_data = json.loads(message.data.decode('utf-8'))
        batch_id = message_data.get('batch_id')
        worker_id = message_data.get('worker_id', 'unknown')
        results = message_data.get('results', [])
        
        # Update worker stats
        if worker_id not in system_status['workers']:
            system_status['workers'][worker_id] = {
                'batches_processed': 0,
                'items_processed': 0,
                'last_seen': time.time()
            }
            
        system_status['workers'][worker_id]['batches_processed'] += 1
        system_status['workers'][worker_id]['items_processed'] += len(results)
        system_status['workers'][worker_id]['last_seen'] = time.time()
        
        # Update processing stats
        system_status['processing_stats']['total_processed'] += len(results)
        
        # Count sentiment labels
        for result in results:
            label = result.get('label', 'UNKNOWN')
            if label == 'POSITIVE':
                system_status['processing_stats']['positive_count'] += 1
            elif label == 'NEGATIVE':
                system_status['processing_stats']['negative_count'] += 1
            else:
                system_status['processing_stats']['neutral_count'] += 1
        
        # Add most recent results to the list (limiting size)
        for result in results[:10]:  # Only keep the first 10 from this batch
            system_status['recent_results'].insert(0, {
                'text': result.get('text', ''),
                'label': result.get('label', 'UNKNOWN'),
                'score': result.get('score', 0.0),
                'worker_id': worker_id,
                'time': time.time()
            })
        
        # Limit the size of recent results
        system_status['recent_results'] = system_status['recent_results'][:config['max_recent_results']]
        
        # Update timestamp
        system_status['last_updated'] = time.time()
        
        # Acknowledge the message
        message.ack()
        
    except Exception as e:
        logger.error(f"Error processing result message: {e}")
        # Acknowledge to prevent redelivery of problematic messages
        message.ack()

def start_subscriber():
    """Start the subscriber in a separate thread"""
    if not initialize_gcp_clients():
        logger.error("Failed to initialize GCP clients. Cannot start subscriber.")
        return False
    
    def subscriber_thread():
        logger.info(f"Starting subscriber on {subscription_path}")
        streaming_pull_future = subscriber.subscribe(
            subscription_path, callback=results_callback
        )
        
        try:
            streaming_pull_future.result()
        except Exception as e:
            logger.error(f"Subscriber thread terminated: {e}")
    
    # Start the thread
    thread = threading.Thread(target=subscriber_thread, daemon=True)
    thread.start()
    logger.info("Subscriber thread started")
    return True

def upload_to_gcs(local_file, gcs_path):
    """Upload a file to Google Cloud Storage"""
    if not storage_client:
        logger.error("Storage client not initialized")
        return False
        
    try:
        bucket = storage_client.bucket(config['bucket_name'])
        blob = bucket.blob(gcs_path)
        blob.upload_from_filename(local_file)
        logger.info(f"Uploaded {local_file} to gs://{config['bucket_name']}/{gcs_path}")
        return True
    except Exception as e:
        logger.error(f"Error uploading to GCS: {e}")
        return False

def publish_batch(batch_data, batch_id):
    """Publish a batch of data to Pub/Sub for processing"""
    if not publisher:
        logger.error("Publisher not initialized")
        return None
        
    try:
        topic_path = publisher.topic_path(config['project_id'], config['raw_topic_id'])
        
        message_data = {
            'batch_id': batch_id,
            'batch_size': len(batch_data),
            'data': batch_data
        }
        
        data = json.dumps(message_data).encode('utf-8')
        future = publisher.publish(topic_path, data)
        message_id = future.result()
        
        logger.info(f"Published batch {batch_id} with {len(batch_data)} items, message ID: {message_id}")
        return message_id
    except Exception as e:
        logger.error(f"Error publishing batch: {e}")
        return None

def generate_sentiment_chart():
    """Generate a pie chart of sentiment distribution"""
    labels = ['Positive', 'Negative', 'Neutral/Other']
    sizes = [
        system_status['processing_stats']['positive_count'],
        system_status['processing_stats']['negative_count'],
        system_status['processing_stats']['neutral_count']
    ]
    
    # Only generate chart if we have data
    if sum(sizes) == 0:
        return None
    
    colors = ['#4CAF50', '#F44336', '#2196F3']
    explode = (0.1, 0, 0)  # explode the 1st slice (Positive)
    
    plt.figure(figsize=(8, 6))
    plt.pie(sizes, explode=explode, labels=labels, colors=colors,
            autopct='%1.1f%%', shadow=True, startangle=140)
    plt.axis('equal')  # Equal aspect ratio ensures that pie is drawn as a circle
    plt.title('Sentiment Distribution')
    
    # Save to a BytesIO object
    img = io.BytesIO()
    plt.savefig(img, format='png')
    img.seek(0)
    plt.close()
    
    # Convert to base64 for HTML embedding
    return base64.b64encode(img.getvalue()).decode('utf-8')

def generate_worker_chart():
    """Generate a bar chart of worker distribution"""
    if not system_status['workers']:
        return None
        
    workers = []
    item_counts = []
    
    for worker_id, stats in system_status['workers'].items():
        workers.append(worker_id.split('-')[-1] if '-' in worker_id else worker_id)  # Shorten worker IDs
        item_counts.append(stats['items_processed'])
    
    plt.figure(figsize=(10, 6))
    plt.bar(workers, item_counts, color='#2196F3')
    plt.xlabel('Worker ID')
    plt.ylabel('Items Processed')
    plt.title('Distribution by Worker')
    plt.xticks(rotation=45)
    plt.tight_layout()
    
    # Save to a BytesIO object
    img = io.BytesIO()
    plt.savefig(img, format='png')
    img.seek(0)
    plt.close()
    
    # Convert to base64 for HTML embedding
    return base64.b64encode(img.getvalue()).decode('utf-8')

# Flask routes
@app.route('/')
def index():
    """Render the main dashboard page"""
    sentiment_chart = generate_sentiment_chart()
    worker_chart = generate_worker_chart()
    
    # Format timestamps
    for worker_id, stats in system_status['workers'].items():
        if 'last_seen' in stats:
            stats['last_seen_formatted'] = datetime.fromtimestamp(
                stats['last_seen']).strftime('%Y-%m-%d %H:%M:%S')
    
    for result in system_status['recent_results']:
        if 'time' in result:
            result['time_formatted'] = datetime.fromtimestamp(
                result['time']).strftime('%Y-%m-%d %H:%M:%S')
    
    return render_template('index.html',
                          system_status=system_status,
                          sentiment_chart=sentiment_chart,
                          worker_chart=worker_chart,
                          config=config)

@app.route('/config', methods=['GET', 'POST'])
def configure():
    """Configuration page"""
    if request.method == 'POST':
        config['project_id'] = request.form.get('project_id')
        config['bucket_name'] = request.form.get('bucket_name')
        config['raw_topic_id'] = request.form.get('raw_topic_id', 'senticloud-raw-topic')
        config['results_subscription_id'] = request.form.get('results_subscription_id', 'senticloud-results-sub')
        
        # Initialize clients with new config
        if initialize_gcp_clients():
            # Start subscriber
            start_subscriber()
            return redirect(url_for('index'))
    
    return render_template('config.html', config=config)

@app.route('/upload', methods=['GET', 'POST'])
def upload():
    """File upload page"""
    if request.method == 'POST':
        if 'file' not in request.files:
            return render_template('upload.html', error='No file part')
            
        file = request.files['file']
        if file.filename == '':
            return render_template('upload.html', error='No selected file')
            
        if file:
            # Save the file locally
            filename = os.path.join(app.config['UPLOAD_FOLDER'], file.filename)
            file.save(filename)
            
            # Upload to GCS
            gcs_path = f"uploads/{file.filename}"
            if upload_to_gcs(filename, gcs_path):
                # Process the file
                try:
                    df = pd.read_csv(filename)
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
                        
                        # Split into batches
                        batch_size = int(request.form.get('batch_size', 20))
                        max_items = int(request.form.get('max_items', 1000))
                        
                        if max_items > 0 and len(data) > max_items:
                            data = data[:max_items]
                            
                        # Publish batches
                        batches = [data[i:i+batch_size] for i in range(0, len(data), batch_size)]
                        sent_count = 0
                        
                        for i, batch in enumerate(batches):
                            if publish_batch(batch, f"upload-{int(time.time())}-{i}"):
                                sent_count += len(batch)
                        
                        return render_template('upload.html', 
                                              success=f"Processed {sent_count} items from {file.filename}")
                    else:
                        return render_template('upload.html', 
                                              error="Could not identify text column in CSV")
                except Exception as e:
                    return render_template('upload.html', 
                                          error=f"Error processing file: {str(e)}")
            else:
                return render_template('upload.html', 
                                      error="Failed to upload file to Google Cloud Storage")
    
    return render_template('upload.html')

@app.route('/api/status')
def api_status():
    """API endpoint for current system status"""
    return jsonify(system_status)

@app.route('/demo', methods=['GET', 'POST'])
def demo():
    """Demo page with text input for quick sentiment analysis"""
    if request.method == 'POST':
        text = request.form.get('text', '')
        if text:
            # Publish as a single-item batch
            batch_id = f"demo-{int(time.time())}"
            if publish_batch([text], batch_id):
                return render_template('demo.html', 
                                     success=f"Sent text for analysis with batch ID: {batch_id}")
        else:
            return render_template('demo.html', error="Please enter some text")
    
    return render_template('demo.html')

def main():
    """Main function to run the app"""
    parser = argparse.ArgumentParser(description='SentiCloud Web Dashboard')
    parser.add_argument('--project', help='GCP Project ID')
    parser.add_argument('--bucket', help='GCS bucket name')
    parser.add_argument('--topic', default='senticloud-raw-topic', help='Pub/Sub topic for raw data')
    parser.add_argument('--subscription', default='senticloud-results-sub', help='Pub/Sub subscription for results')
    parser.add_argument('--port', type=int, default=8080, help='Port to run the web server on')
    parser.add_argument('--debug', action='store_true', help='Run in debug mode')
    
    args = parser.parse_args()
    
    # Set config from args if provided
    if args.project:
        config['project_id'] = args.project
    if args.bucket:
        config['bucket_name'] = args.bucket
    if args.topic:
        config['raw_topic_id'] = args.topic
    if args.subscription:
        config['results_subscription_id'] = args.subscription
    
    # Initialize GCP clients if config is provided
    if config['project_id'] and config['bucket_name']:
        if initialize_gcp_clients():
            start_subscriber()
    
    # Run the app
    app.run(host='0.0.0.0', port=args.port, debug=args.debug)

if __name__ == '__main__':
    main()