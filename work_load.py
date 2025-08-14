import requests
import concurrent.futures
import random
import time
import logging
import json
from typing import List, Dict

# Kubernetes imports
from kubernetes import client, config
from kubernetes.client.rest import ApiException

# Metrics Server imports
from kubernetes.client import CustomObjectsApi

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s: %(message)s')
logger = logging.getLogger(__name__)

class ImprovedWorkloadSimulator:
    def __init__(self, 
                 service_url: str = "http://34.134.143.41/process", 
                 total_requests: int = 1000, 
                 max_workers: int = 20,
                 duration: int = 300,  # 5-minute test by default
                 namespace: str = "default"):
        """
        Initialize workload simulator with enhanced Kubernetes monitoring
        
        Args:
            service_url (str): URL of the service to test
            total_requests (int): Total number of requests to simulate
            max_workers (int): Maximum concurrent workers
            duration (int): Total test duration in seconds
            namespace (str): Kubernetes namespace to monitor
        """
        self.service_url = service_url
        self.total_requests = total_requests
        self.max_workers = max_workers
        self.duration = duration
        self.namespace = namespace
        
        # Performance tracking
        self.performance_data: List[Dict] = []
        self.resource_metrics: List[Dict] = []
        
        # Initialize Kubernetes clients
        try:
            config.load_kube_config()
            self.k8s_core_v1 = client.CoreV1Api()
            self.k8s_apps_v1 = client.AppsV1Api()
            self.k8s_custom_objects = CustomObjectsApi()
        except Exception as e:
            logger.error(f"Kubernetes client initialization failed: {e}")
            self.k8s_core_v1 = None
            self.k8s_apps_v1 = None
            self.k8s_custom_objects = None
    
    def parse_k8s_quantity(self, quantity: str) -> float:
        """
        Parse Kubernetes resource quantity to numeric value
        
        Args:
            quantity (str): Kubernetes resource quantity (e.g., '500m', '1Gi', '10899145n')
        
        Returns:
            float: Parsed numeric value
        """
        if not quantity:
            return 0.0
        
        # Handle nanocores (n) for CPU
        if quantity.endswith('n'):
            return float(quantity[:-1]) / 1_000_000_000
        
        # Handle millicores (m) for CPU
        if quantity.endswith('m'):
            return float(quantity[:-1]) / 1000
        
        # Handle memory quantities
        multipliers = {
            'Ki': 1024,
            'Mi': 1024 * 1024,
            'Gi': 1024 * 1024 * 1024,
            'Ti': 1024 * 1024 * 1024 * 1024
        }
        
        for suffix, multiplier in multipliers.items():
            if quantity.endswith(suffix):
                return float(quantity[:-len(suffix)]) * multiplier
        
        # If no suffix, assume it's a plain number
        return float(quantity)
    
    def get_pod_metrics(self, pod_name: str) -> Dict:
        """
        Retrieve detailed metrics for a specific pod using Metrics Server
        
        Args:
            pod_name (str): Name of the pod to retrieve metrics for
        
        Returns:
            Dict: Metrics for the pod
        """
        if not self.k8s_custom_objects:
            logger.warning("Kubernetes custom objects API not initialized")
            return {}
        
        try:
            # Retrieve pod metrics from Metrics Server
            pod_metrics = self.k8s_custom_objects.get_namespaced_custom_object(
                group="metrics.k8s.io",
                version="v1beta1",
                namespace=self.namespace,
                plural="pods",
                name=pod_name
            )
            
            # Extract and parse container metrics
            container_metrics = []
            for container in pod_metrics.get('containers', []):
                container_metrics.append({
                    'name': container.get('name', 'unknown'),
                    'cpu_usage': self.parse_k8s_quantity(container.get('usage', {}).get('cpu', '0')),
                    'memory_usage': self.parse_k8s_quantity(container.get('usage', {}).get('memory', '0'))
                })
            
            return {
                'pod_name': pod_name,
                'containers': container_metrics
            }
        
        except ApiException as e:
            if e.status == 404:
                logger.warning(f"Metrics not found for pod {pod_name}")
            else:
                logger.error(f"Error retrieving metrics for pod {pod_name}: {e}")
            return {}
        except Exception as e:
            logger.error(f"Unexpected error retrieving pod metrics: {e}")
            return {}
    
    def monitor_kubernetes_resources(self) -> Dict:
        """
        Monitor Kubernetes resources during workload simulation
        Returns:
            Dictionary with detailed resource allocation and scaling metrics
        """
        if not self.k8s_core_v1 or not self.k8s_apps_v1:
            logger.warning("Kubernetes client not initialized")
            return {}
        try:
            # Get deployments in the namespace
            deployments = self.k8s_apps_v1.list_namespaced_deployment(self.namespace)
            # Resource metrics tracking
            resource_metrics = {
                'deployments': [],
                'pods': [],
                'scaling_actions': {
                    'total_scaling_actions': 0,
                    'replicas_scaled_up': 0,
                    'replicas_scaled_down': 0
                },
                'resource_utilization': {
                    'total_cpu_usage': 0,
                    'total_memory_usage': 0,
                    'avg_cpu_utilization': 0,
                    'avg_memory_utilization': 0,
                    'total_pods': 0
                }
            }
            for deployment in deployments.items:
                deployment_name = deployment.metadata.name
                # Skip if the deployment name is not what we expect
                if deployment_name != 'sentiment-mapreduce':
                    continue
                
                # Log the deployment name
                logger.info(f"Monitoring deployment: {deployment_name}")

                # Find pods for this deployment
                pods = self.k8s_core_v1.list_namespaced_pod(
                    namespace=self.namespace, 
                    label_selector=f'app={deployment_name}'
                )

                # Log the pod names
                pod_names = [pod.metadata.name for pod in pods.items]
                logger.info(f"Pods in deployment '{deployment_name}': {pod_names}")

                # Collect metrics for each pod
                for pod in pods.items:
                    pod_name = pod.metadata.name
                    pod_metrics = self.get_pod_metrics(pod_name)
                    if pod_metrics and 'containers' in pod_metrics:
                        # Aggregate pod-level metrics
                        pod_cpu_usage = sum(container['cpu_usage'] for container in pod_metrics['containers'])
                        pod_memory_usage = sum(container['memory_usage'] for container in pod_metrics['containers'])
                        resource_metrics['pods'].append({
                            'name': pod_name,
                            'cpu_usage': pod_cpu_usage,
                            'memory_usage': pod_memory_usage
                        })
                        # Update total resource utilization
                        resource_metrics['resource_utilization']['total_cpu_usage'] += pod_cpu_usage
                        resource_metrics['resource_utilization']['total_memory_usage'] += pod_memory_usage
                        resource_metrics['resource_utilization']['total_pods'] += 1
            
            # Calculate average utilization
            total_pods = resource_metrics['resource_utilization']['total_pods']
            if total_pods > 0:
                resource_metrics['resource_utilization']['avg_cpu_utilization'] = (
                    resource_metrics['resource_utilization']['total_cpu_usage'] / total_pods
                )
                resource_metrics['resource_utilization']['avg_memory_utilization'] = (
                    resource_metrics['resource_utilization']['total_memory_usage'] / total_pods
                )
            return resource_metrics
        except Exception as e:
            logger.error(f"Error monitoring Kubernetes resources: {e}")
            return {}
    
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
    
    def simulate_load(self) -> Dict:
        """
        Simulate workload with varying intensity and Kubernetes monitoring
        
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
                
                # Monitor Kubernetes resources
                resource_metrics = self.monitor_kubernetes_resources()
                if resource_metrics:
                    self.resource_metrics.append(resource_metrics)
                
                # Add small random sleep to simulate varying load
                time.sleep(random.uniform(0.1, 0.5))
        
        # Wait for all futures to complete
        concurrent.futures.wait(futures)
        
        # Analyze and return performance
        return self.analyze_performance()
    
    def analyze_performance(self) -> Dict:
        """
        Analyze performance metrics from the workload simulation
        Returns:
            Dictionary with comprehensive performance analytics
        """
        if not self.performance_data:
            return {"error": "No performance data collected"}
        
        import pandas as pd
        
        # Normalize sentiment data
        def normalize_sentiment(sentiment):
            # If sentiment is a dictionary, extract the most likely sentiment
            if isinstance(sentiment, dict):
                return max(sentiment, key=sentiment.get) if sentiment else 'unknown'
            # If sentiment is already a string, return it
            return str(sentiment)
        
        # Convert performance data to DataFrame
        df = pd.DataFrame(self.performance_data)
        
        # Apply sentiment normalization
        df['sentiment'] = df['sentiment'].apply(normalize_sentiment)

        # Debugging output
        logger.info(f"Performance DataFrame: {df}")

        # Aggregate resource metrics
        scaling_actions = {
            'total_scaling_actions': 0,
            'replicas_scaled_up': 0,
            'replicas_scaled_down': 0
        }
        resource_utilization = {
            'avg_cpu_utilization': 0,
            'avg_memory_utilization': 0,
            'avg_replicas': 0
        }

        for metrics in self.resource_metrics:
            if isinstance(metrics, dict):  # Ensure metrics is a dictionary
                if 'scaling_actions' in metrics:
                    for key in scaling_actions:
                        scaling_actions[key] += metrics['scaling_actions'].get(key, 0)
                if 'resource_utilization' in metrics:
                    resource_utilization['avg_cpu_utilization'] += metrics['resource_utilization'].get('avg_cpu_utilization', 0)
                    resource_utilization['avg_memory_utilization'] += metrics['resource_utilization'].get('avg_memory_utilization', 0)

        # Compute averages
        n_metrics = max(len(self.resource_metrics), 1)
        resource_utilization['avg_cpu_utilization'] /= n_metrics
        resource_utilization['avg_memory_utilization'] /= n_metrics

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
            'sentiment_distribution': df['sentiment'].value_counts(normalize=True).to_dict(),
            'error_rate': len(df[df['status_code'] != 200]) / len(df) if len(df) > 0 else 0,
            'scaling_metrics': {
                'total_scaling_actions': scaling_actions['total_scaling_actions'],
                'replicas_scaled_up': scaling_actions['replicas_scaled_up'],
                'replicas_scaled_down': scaling_actions['replicas_scaled_down'],
                'scaling_adaptation_rate': scaling_actions['total_scaling_actions'] / len(df) if len(df) > 0 else 0
            },
            'resource_utilization': {
                'avg_cpu_utilization': resource_utilization['avg_cpu_utilization'],
                'avg_memory_utilization': resource_utilization['avg_memory_utilization']
            },
            'performance_efficiency': {
                'avg_request_latency': df['response_time_ms'].mean(),
                'throughput_efficiency': len(df) / self.duration  # requests per second
            }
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
    SERVICE_URL = "http://34.134.143.41/process"
    NAMESPACE = "default"  # Kubernetes namespace
    
    # Initialize workload simulator
    simulator = ImprovedWorkloadSimulator(
        service_url=SERVICE_URL,
        total_requests=1000,
        max_workers=20,
        duration=300,  # 5-minute test
        namespace=NAMESPACE
    )
    
    try:
        # Run workload simulation
        performance_results = simulator.simulate_load()
        
        # Export results
        simulator.export_results('improved_workload_results.json')
        
        print("\nWorkload Simulation Completed.")
        print(json.dumps(performance_results, indent=2))
    
    except Exception as e:
        logger.error(f"Workload simulation failed: {e}")

if __name__ == '__main__':
    main()