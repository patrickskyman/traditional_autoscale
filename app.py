
import json
import time
from flask import Flask, request, jsonify
import pandas as pd
from google.cloud import storage
from mapreduce_sentiment import SentimentMapReduce

app = Flask(__name__)

# Google Cloud Storage client
storage_client = storage.Client()
bucket_name = 'sentiment-analysis-bucketr'

import logging
logging.basicConfig(level=logging.INFO)


@app.route('/process', methods=['POST'])
def process_data():
    # Receive input data
    input_data = request.json.get('text', '')
    
    # Perform sentiment analysis
    sentiment_job = SentimentMapReduce()
    mapped_result = sentiment_job.map_function(input_data)
    result = sentiment_job.reduce_function([mapped_result])
    
    # Optionally save results to Google Cloud Storage
    save_result_to_bucket(result)
    
    return jsonify({
        'sentiment': result['counts'],
        'detailed_stats': result['detailed_stats']
    })


def save_result_to_bucket(result):
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(f'results/{time.time()}_sentiment.json')
    blob.upload_from_string(json.dumps(result))

@app.route('/batch-process', methods=['POST'])
def batch_process():
    # Handle batch processing requests
    file = request.files['file']
    
    # Save file to temporary location
    temp_path = f'/tmp/{file.filename}'
    file.save(temp_path)
    
    # Run MapReduce job
    job = SentimentMapReduce()
    results = job.run_mapreduce(temp_path)
    
    return jsonify(results)

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000) 


# Add a health check endpoint
@app.route('/health')
def health_check():
    app.logger.info("Health check endpoint called")
    return jsonify({"status": "healthy"}), 200