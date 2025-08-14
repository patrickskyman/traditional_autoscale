import time
import json
import requests
from kubernetes import client, config
import matplotlib.pyplot as plt
import threading

# Kubernetes monitoring function
def monitor_kubernetes(interval=5, output_file="k8s_metrics.json"):
    config.load_kube_config()
    v1 = client.CoreV1Api()
    metrics = []
    
    while True:
        pods = v1.list_pod_for_all_namespaces(watch=False)
        metrics_entry = {
            "timestamp": time.time(),
            "pods": [
                {
                    "pod_name": pod.metadata.name,
                    "status": pod.status.phase,
                    "node": pod.spec.node_name,
                }
                for pod in pods.items
            ],
        }
        metrics.append(metrics_entry)
        print(f"Kubernetes Metrics at {time.ctime()}: {metrics_entry}")
        with open(output_file, "w") as f:
            json.dump(metrics, f, indent=4)
        time.sleep(interval)

# Workload simulation function
def simulate_workload(service_url, num_requests=100, output_file="workload_results.json"):
    results = []
    for i in range(num_requests):
        start_time = time.time()
        try:
            response = requests.get(service_url)
            latency = time.time() - start_time
            result = {
                "request_number": i + 1,
                "status": response.status_code,
                "latency": latency,
            }
        except Exception as e:
            result = {
                "request_number": i + 1,
                "status": "error",
                "error": str(e),
                "latency": None,
            }
        results.append(result)
        print(f"Request {i + 1}/{num_requests}: {result}")
    with open(output_file, "w") as f:
        json.dump(results, f, indent=4)

# Visualization function
def visualize_results(workload_file, metrics_file):
    # Load JSON data
    with open(workload_file, "r") as f:
        workload_data = json.load(f)
    with open(metrics_file, "r") as f:
        k8s_data = json.load(f)
    
    # Plot response times
    latencies = [entry["latency"] for entry in workload_data if entry["latency"] is not None]
    plt.figure(figsize=(10, 5))
    plt.plot(latencies, label="Response Times (s)")
    plt.xlabel("Request Number")
    plt.ylabel("Latency (s)")
    plt.title("Service Response Times")
    plt.legend()
    plt.show()
    
    # Plot pod statuses
    timestamps = [entry["timestamp"] for entry in k8s_data]
    pod_counts = [len(entry["pods"]) for entry in k8s_data]
    plt.figure(figsize=(10, 5))
    plt.plot(timestamps, pod_counts, label="Number of Pods")
    plt.xlabel("Timestamp")
    plt.ylabel("Pods Running")
    plt.title("Kubernetes Pod Count Over Time")
    plt.legend()
    plt.show()

# Main function to run workload and monitoring in parallel
if __name__ == "__main__":
    SERVICE_URL = "http://34.134.143.41/process"  # service endpoint
    NUM_REQUESTS = 100
    WORKLOAD_FILE = "workload_results.json"
    METRICS_FILE = "k8s_metrics.json"
    
    # Run Kubernetes monitoring in a separate thread
    monitor_thread = threading.Thread(target=monitor_kubernetes, args=(5, METRICS_FILE))
    monitor_thread.daemon = True
    monitor_thread.start()
    
    # Run workload simulation
    simulate_workload(SERVICE_URL, NUM_REQUESTS, WORKLOAD_FILE)
    
    # Allow monitoring to run for a while longer
    time.sleep(10)
    
    # Visualize results
    visualize_results(WORKLOAD_FILE, METRICS_FILE)
