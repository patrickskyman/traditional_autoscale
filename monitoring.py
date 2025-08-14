import requests
import concurrent.futures
import random
import time
import logging
import json
from typing import List, Dict
from kubernetes import client, config
import pandas as pd
import matplotlib.pyplot as plt  # For visualization

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s: %(message)s')
logger = logging.getLogger(__name__)

class WorkloadSimulator:
    def __init__(self, 
                 service_url: str, 
                 total_requests: int = 1000, 
                 max_workers: int = 20,
                 duration: int = 300):  # 5-minute test by default
        self.service_url = service_url
        self.total_requests = total_requests
        self.max_workers = max_workers
        self.duration = duration
        self.performance_data: List[Dict] = []

    def generate_sample_text(self) -> str:
        texts = [
            "This product is absolutely amazing!",
            "Worst experience ever, would not recommend.",
            "The service was okay, nothing special.",
            "Incredible customer support, thank you!",
            "Terrible product, complete waste of money.",
            "I'm somewhat satisfied with the product.",
            "Not sure what to think about this.",
            "Exceptional value for the price.",
            "Disappointing and below expectations.",
        ]
        return random.choice(texts)

    def send_request(self) -> Dict:
        start_time = time.time()
        text = self.generate_sample_text()
        try:
            response = requests.post(
                self.service_url, 
                json={'text': text},
                timeout=10
            )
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
        start_time = time.time()
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = []
            while time.time() - start_time < self.duration:
                batch_size = random.randint(5, 20)
                batch_futures = [executor.submit(self.send_request) for _ in range(batch_size)]
                futures.extend(batch_futures)
                time.sleep(random.uniform(0.1, 0.5))
        concurrent.futures.wait(futures)
        return self.analyze_performance()

    def analyze_performance(self) -> Dict:
        if not self.performance_data:
            return {"error": "No performance data collected"}
        df = pd.DataFrame(self.performance_data)

        # Ensure sentiment values are strings
        df['sentiment'] = df['sentiment'].apply(lambda x: str(x) if isinstance(x, dict) else x)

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
        logger.info("\nPerformance Analysis:")
        for key, value in performance_analysis.items():
            logger.info(f"{key}: {value}")
        return performance_analysis

    def export_results(self, filename: str = 'workload_results.json') -> None:
        results = {
            'performance_data': self.performance_data,
            'performance_analysis': self.analyze_performance()
        }
        with open(filename, 'w') as f:
            json.dump(results, f, indent=4)
        logger.info(f"Results exported to {filename}")

class KubernetesMonitor:
    def __init__(self, namespace="default", deployment_name="sentiment-mapreduce"):
        config.load_kube_config()  # Load Kubernetes config
        self.namespace = namespace
        self.deployment_name = deployment_name
        self.v1 = client.AppsV1Api()
        self.metrics = client.CustomObjectsApi()

    def get_pod_metrics(self):
        pods = client.CoreV1Api().list_namespaced_pod(namespace=self.namespace, label_selector=f"app={self.deployment_name}")
        metrics = []
        for pod in pods.items:
            pod_name = pod.metadata.name
            pod_status = pod.status.phase
            metrics.append({
                "pod_name": pod_name,
                "status": pod_status,
                "node": pod.spec.node_name
            })
        return metrics

    def get_deployment_replicas(self):
        deployment = self.v1.read_namespaced_deployment(self.deployment_name, self.namespace)
        return {
            "replicas": deployment.status.replicas,
            "available_replicas": deployment.status.available_replicas
        }

    def monitor_resources(self):
        pod_metrics = self.get_pod_metrics()
        deployment_replicas = self.get_deployment_replicas()
        return {
            "pod_metrics": pod_metrics,
            "deployment_replicas": deployment_replicas
        }

def plot_results(performance_data):
    df = pd.DataFrame(performance_data)
    plt.figure(figsize=(10, 6))
    plt.plot(df['response_time_ms'], label='Response Time (ms)', color='blue')
    plt.title('Response Time Over Requests')
    plt.xlabel('Request Number')
    plt.ylabel('Response Time (ms)')
    plt.legend()
    plt.grid()
    plt.savefig('response_time_plot.png')
    plt.show()

def main():
    service_url = 'http://34.134.143.41/process'  # LoadBalancer IP
    simulator = WorkloadSimulator(service_url=service_url, total_requests=1000, max_workers=20, duration=300)
    monitor = KubernetesMonitor(namespace="default", deployment_name="sentiment-mapreduce")

    try:
        # Run workload simulation
        performance_results = simulator.simulate_load()
        # Monitor Kubernetes resources
        k8s_metrics = monitor.monitor_resources()
        # Combine results
        combined_results = {
            "performance_results": performance_results,
            "kubernetes_metrics": k8s_metrics
        }
        # Export results
        simulator.export_results()

        # Plot results
        plot_results(simulator.performance_data)

    except Exception as e:
        logger.error(f"Workload simulation or monitoring failed: {e}")

if __name__ == '__main__':
    main()