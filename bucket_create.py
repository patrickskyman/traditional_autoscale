# generate data_generator.py
from google.cloud import storage

def create_bucket(bucket_name):
    """Creates a new bucket in Google Cloud Storage"""
    storage_client = storage.Client()
    
    try:
        bucket = storage_client.create_bucket(bucket_name)
        print(f"Bucket {bucket_name} created successfully")
    except Exception as e:
        print(f"Error creating bucket: {e}")

def upload_dataset(bucket_name, source_file_path):
    """Uploads a file to the bucket"""
    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    
    blob = bucket.blob('datasets/sentiment_data.csv')
    blob.upload_from_filename(source_file_path)
    
    print(f"File {source_file_path} uploaded to {bucket_name}")