import pandas as pd
import numpy as np
from google.cloud import storage
import os

def generate_social_media_dataset(num_samples=1000000):
    """
    Generate a large synthetic social media dataset for sentiment analysis
    """
    # Create synthetic text data
    sentiments = ['positive', 'negative', 'neutral']
    
    # Generate diverse text samples
    texts = [
        f"{'Excellent' if np.random.random() > 0.5 else 'Terrible'} experience with technology product {np.random.randint(1000)}"
        for _ in range(num_samples)
    ]
    
    # Create DataFrame
    df = pd.DataFrame({
        'text': texts,
        'sentiment': np.random.choice(sentiments, num_samples)
    })
    
    return df

def upload_to_gcs(df, bucket_name='sentiment-analysis-bucketr', blob_name='datasets/sentiment_data.csv'):
    """
    Upload generated dataset to Google Cloud Storage
    """
    # Initialize storage client
    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    
    # Save to local temp file
    local_file_path = '/tmp/sentiment_data.csv'
    df.to_csv(local_file_path, index=False)
    
    # Upload to GCS
    blob = bucket.blob(blob_name)
    blob.upload_from_filename(local_file_path)
    
    print(f"Dataset uploaded to {bucket_name}/{blob_name}")
    
    # remove local file
    os.remove(local_file_path)

def main():
    # Generate dataset
    df = generate_social_media_dataset()
    
    # Upload to Google Cloud Storage
    upload_to_gcs(df)

if __name__ == '__main__':
    main()