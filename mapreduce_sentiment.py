from typing import List, Dict, Tuple
from textblob import TextBlob
import pandas as pd
from concurrent.futures import ProcessPoolExecutor
import os
from google.cloud import storage


class SentimentMapReduce:
    def map_function(self, text: str) -> Tuple[str, float]:
        """
        Map function: Process individual text and return sentiment
        
        Args:
            text (str): Input text to analyze
        
        Returns:
            Tuple of (sentiment_category, sentiment_score)
        """
        blob = TextBlob(text)
        sentiment_score = blob.sentiment.polarity
        
        # Categorize sentiment
        if sentiment_score > 0.05:
            sentiment = 'positive'
        elif sentiment_score < -0.05:
            sentiment = 'negative'
        else:
            sentiment = 'neutral'
        
        return (sentiment, sentiment_score)
    
    def reduce_function(self, mapped_results: List[Tuple[str, float]]) -> Dict[str, Dict]:
        """
        Reduce function: Aggregate sentiment results
        
        Args:
            mapped_results (List): List of mapped sentiment results
        
        Returns:
            Dictionary with aggregated sentiment statistics
        """
        sentiment_groups = {}
        scores_by_sentiment = {}
        
        for sentiment, score in mapped_results:
            sentiment_groups[sentiment] = sentiment_groups.get(sentiment, 0) + 1
            
            if sentiment not in scores_by_sentiment:
                scores_by_sentiment[sentiment] = []
            scores_by_sentiment[sentiment].append(score)
        
        # Calculate statistics
        result = {
            'counts': sentiment_groups,
            'detailed_stats': {
                sentiment: {
                    'count': len(scores),
                    'avg_score': sum(scores) / len(scores),
                    'min_score': min(scores),
                    'max_score': max(scores)
                }
                for sentiment, scores in scores_by_sentiment.items()
            }
        }
        
        return result
    
    def distributed_mapreduce(self, input_data: List[str], num_workers: int = None) -> Dict:
        """
        Distributed MapReduce-style processing
        
        Args:
            input_data (List[str]): List of texts to process
            num_workers (int, optional): Number of parallel workers
        
        Returns:
            Processed sentiment analysis results
        """
        num_workers = num_workers or os.cpu_count()
        
        # Map phase: Parallel processing
        with ProcessPoolExecutor(max_workers=num_workers) as executor:
            mapped_results = list(executor.map(self.map_function, input_data))
        
        # Reduce phase: Aggregate results
        return self.reduce_function(mapped_results)
    
    def download_from_gcs(self, bucket_name: str, blob_name: str, local_path: str):
        """
        Download a file from GCS
        
        Args:
            bucket_name (str): Name of the GCS bucket
            blob_name (str): Path to the blob in the bucket
            local_path (str): Path to save the file locally
        """
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(blob_name)
        blob.download_to_filename(local_path)
        print(f"Downloaded {blob_name} from bucket {bucket_name} to {local_path}")
    
    def upload_to_gcs(self, local_path: str, bucket_name: str, blob_name: str):
        """
        Upload a file to GCS
        
        Args:
            local_path (str): Path to the local file
            bucket_name (str): Name of the GCS bucket
            blob_name (str): Path to save the blob in the bucket
        """
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(blob_name)
        blob.upload_from_filename(local_path)
        print(f"Uploaded {local_path} to bucket {bucket_name} as {blob_name}")
    
    def process_dataset(self, bucket_name: str, blob_name: str, output_blob_name: str = None):
        """
        Process entire dataset in MapReduce style
        
        Args:
            bucket_name (str): Name of the GCS bucket
            blob_name (str): Path to the blob in the bucket
            output_blob_name (str, optional): Path to save processed results in the bucket
        
        Returns:
            Processed sentiment analysis results
        """
        # Temporary local file paths
        input_local_path = '/tmp/input_dataset.csv'
        output_local_path = '/tmp/output_results.json'
        
        # Download dataset from GCS
        self.download_from_gcs(bucket_name, blob_name, input_local_path)
        
        # Read dataset
        df = pd.read_csv(input_local_path)
        texts = df['text'].tolist()
        
        # Perform distributed MapReduce
        results = self.distributed_mapreduce(texts)
        
        # Save results to local file
        pd.DataFrame([results]).to_json(output_local_path, orient='records')
        
        # Upload results to GCS if output_blob_name is provided
        if output_blob_name:
            self.upload_to_gcs(output_local_path, bucket_name, output_blob_name)
        
        return results


def main():
    # GCS configuration
    bucket_name = 'sentiment-analysis-bucketr'
    input_blob_name = 'datasets/sentiment_data.csv'
    output_blob_name = 'datasets/processed_sentiment_results.json'
    
    # Initialize MapReduce job
    sentiment_job = SentimentMapReduce()
    
    # Process dataset
    results = sentiment_job.process_dataset(bucket_name, input_blob_name, output_blob_name)
    
    # Print results
    print("Sentiment Analysis Results:")
    print(results)


if __name__ == '__main__':
    main()
