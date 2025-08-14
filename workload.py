import requests
import concurrent.futures
import random
import time
import logging
from typing import List, Dict

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s: %(message)s')
logger = logging.getLogger(__name__)

class WorkloadSimulator:
    def __init__(self, 
                 service_url: str, 
                 total_requests: int = 1000, 
                 max_workers: int = 20,
                 duration: int = 300):  # 5-minute test by default
        """
        Initialize workload simulator
        
        Args:
            service_url (str): URL of the service to test
            total_requests (int): Total number of requests to simulate
            max_workers (int): Maximum concurrent workers
            duration (int): Total test duration in seconds
        """
        self.service_url = service_url
        self.total_requests = total_requests
        self.max_workers = max_workers
        self.duration = duration
        
        # Performance tracking
        self.performance_data: List[Dict] = []
    
    def generate_sample_text(self) -> str:
        """
        Generate diverse text samples for sentiment analysis
        
        Returns:
            Randomly generated text sample
        """
        texts = [
            # Diverse sentiment texts
            "This product is absolutely amazing!",  # Highly Positive
            "Worst experience ever, would not recommend.",  # Highly Negative
            "The service was okay, nothing special.",  # Neutral
            "Incredible customer support, thank you!",  # Very Positive
            "Terrible product, complete waste of money.",  # Very Negative
            "I'm somewhat satisfied with the product.",  # Mild Positive
            "Not sure what to think about this.",  # Very Neutral
            "Exceptional value for the price.",  # Positive
            "Disappointing and below expectations.",  # Negative
        ]
        return random.choice(texts)
    
    def send_request(self) -> Dict:
        """
        Send request to service and track performance
        
        Returns:
            Performance metrics for the request
        """
        start_time = time.time()
        text = self.generate_sample_text()
        
        try:
            response = requests.post(
                self.service_url, 
                json={'text': text},
                timeout=10
            )
            
            # Calculate request metrics
            request_time = (time.time() - start_time) * 1000  # Convert to milliseconds
            
            performance_entry = {
                'text': text,
                'response_time_ms': request_time,
                'status_code': response.status_code,
                'sentiment': response.json().get('sentiment', 'unknown')
            }
            
            self.performance_data.append(performance_entry)
            
            logger.info(f"Request: {text[:30]}... | Time: {request_time:.2f}ms")
            return performance_entry
        
        except requests.RequestException as e:
            logger.error(f"Request failed: {e}")
            return {
                'text': text,
                'response_time_ms': None,
                'status_code': None,
                'error': str(e)
            }
    
    def simulate_load(self) -> Dict:
        """
        Simulate workload with varying intensity
        
        Returns:
            Summary of workload simulation
        """
        start_time = time.time()
        
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            # Dynamic workload generation
            futures = []
            while time.time() - start_time < self.duration:
                # Submit requests in batches with some randomness
                batch_size = random.randint(5, 20)
                batch_futures = [
                    executor.submit(self.send_request) 
                    for _ in range(batch_size)
                ]
                futures.extend(batch_futures)
                
                # Add small random sleep to simulate varying load
                time.sleep(random.uniform(0.1, 0.5))
        
        # Wait for all futures to complete
        concurrent.futures.wait(futures)
        
        # Call the performance analysis method and return the results
        return self.analyze_performance()
    
    def analyze_performance(self) -> Dict:
        """
        Analyze performance metrics from the workload simulation.
        Returns:
            Dictionary with performance analytics.
        """
        if not self.performance_data:
            return {"error": "No performance data collected"}
        
        import pandas as pd
        
        # Ensure performance data is clean
        for entry in self.performance_data:
            entry['sentiment'] = str(entry.get('sentiment', 'unknown')) 
        
        df = pd.DataFrame(self.performance_data)
        
        # Performance metrics
        performance_analysis = {
            'total_requests': len(df),
            'successful_requests': len(df[df['status_code'] == 200]),
            'response_times': {
                'mean_ms': df['response_time_ms'].mean(),
                'median_ms': df['response_time_ms'].median(),
                'max_ms': df['response_time_ms'].max(),
                'min_ms': df['response_time_ms'].min()
            },
            'sentiment_distribution': df['sentiment'].dropna().value_counts(normalize=True).to_dict(),
            'error_rate': len(df[df['status_code'] != 200]) / len(df) if len(df) > 0 else 0
        }
        
        # Detailed logging
        logger.info("\nPerformance Analysis:")
        for key, value in performance_analysis.items():
            logger.info(f"{key}: {value}")
        
        return performance_analysis

        
    def export_results(self, filename: str = 'workload_results.json') -> None:
            """
            Export performance results to a JSON file
            
            Args:
                filename (str): Name of the file to export results
            """
            import json
            
            results = {
                'performance_data': self.performance_data,
                'performance_analysis': self.analyze_performance()
            }
            
            with open(filename, 'w') as f:
                json.dump(results, f, indent=4)
            
            logger.info(f"Results exported to {filename}")

def main():
    # Configuration
    #SERVICE_URL = 'http://localhost:5000/process'  # service endpoint
    SERVICE_URL = 'http://34.134.143.41/process' #Traditional
    
    
    # Initialize workload simulator
    simulator = WorkloadSimulator(
        service_url=SERVICE_URL,
        total_requests=1000,
        max_workers=20,
        duration=20  # 5-minute test
    )
    
    try:
        # Run workload simulation
        simulator.simulate_load()
        
        # Analyze and export results
        performance_results = simulator.analyze_performance()
        simulator.export_results()
    
    except Exception as e:
        logger.error(f"Workload simulation failed: {e}")

if __name__ == '__main__':
    main()