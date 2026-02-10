#!/usr/bin/env python3
"""
create_test_data.py - Script to generate test data for SentiCloud
"""
import argparse
import csv
import random
import os
from google.cloud import storage

# Sample positive phrases
positive_phrases = [
    "I love this product!", "This is amazing!", "Excellent service!", 
    "Highly recommended!", "Great experience!", "Fantastic quality!",
    "Works perfectly!", "Exceeded my expectations!", "Very satisfied!",
    "The best I've used!", "Outstanding performance!", "Truly impressive!",
    "Absolutely love it!", "Brilliant design!", "Incredible value!"
]

# Sample negative phrases
negative_phrases = [
    "Terrible product!", "Very disappointed!", "Poor quality!", 
    "Would not recommend!", "Waste of money!", "Does not work properly!",
    "Failed to meet expectations!", "Awful service!", "Completely useless!",
    "Major design flaws!", "Frustrating experience!", "Broke after short use!",
    "Extremely dissatisfied!", "Definitely returning this!", "Save your money!"
]

# Sample neutral phrases
neutral_phrases = [
    "It's okay.", "Average product.", "Not bad but not great.", 
    "Does the job.", "Mixed feelings about this.", "Some good, some bad points.",
    "Reasonable for the price.", "Expected more but it's acceptable.", 
    "Middle of the road quality.", "Satisfied but not amazed.",
    "Would consider buying again.", "Basic functionality works well.",
    "Neither impressed nor disappointed.", "Fair value.", "Decent choice."
]

def generate_text(positive_pct=33, negative_pct=33, neutral_pct=34):
    """Generate a random text with sentiment based on percentages"""
    choice = random.randint(1, 100)
    
    if choice <= positive_pct:
        base = random.choice(positive_phrases)
        sentiment = "positive"
    elif choice <= positive_pct + negative_pct:
        base = random.choice(negative_phrases)
        sentiment = "negative"
    else:
        base = random.choice(neutral_phrases)
        sentiment = "neutral"
        
    # Add some variety to the texts
    modifiers = [
        f" I've been using it for {random.randint(1, 12)} months.",
        f" The price is {random.choice(['too high', 'reasonable', 'a bargain'])}.",
        f" Customer service was {random.choice(['helpful', 'terrible', 'okay'])}.",
        f" Would {random.choice(['definitely', 'never', 'maybe'])} buy again.",
        f" Rating: {random.randint(1, 5)}/5 stars.",
        ""  # Sometimes no modifier
    ]
    
    text = base + random.choice(modifiers)
    return text, sentiment

def create_test_data(count, output_file, upload_bucket=None):
    """Create a CSV file with test data"""
    print(f"Generating {count} test data items...")
    
    with open(output_file, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['text', 'sentiment'])
        
        for i in range(count):
            text, sentiment = generate_text()
            writer.writerow([text, sentiment])
            
            if i % 1000 == 0 and i > 0:
                print(f"Generated {i} items...")
    
    print(f"Generated {count} items. Saved to {output_file}")
    
    # Upload to GCS if bucket specified
    if upload_bucket:
        upload_to_gcs(output_file, upload_bucket, f"test-data/{os.path.basename(output_file)}")

def upload_to_gcs(local_file, bucket_name, gcs_path):
    """Upload a file to Google Cloud Storage"""
    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(gcs_path)
    
    blob.upload_from_filename(local_file)
    print(f"Uploaded {local_file} to gs://{bucket_name}/{gcs_path}")

def main():
    parser = argparse.ArgumentParser(description='Generate test data for sentiment analysis')
    parser.add_argument('--count', type=int, default=1000, help='Number of test items to generate')
    parser.add_argument('--output', default='test_data.csv', help='Output file name')
    parser.add_argument('--bucket', help='GCS bucket to upload the file (optional)')
    
    args = parser.parse_args()
    create_test_data(args.count, args.output, args.bucket)

if __name__ == '__main__':
    main()