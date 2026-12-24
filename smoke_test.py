import os
import requests
import time
import json
import subprocess

NODES = [f"http://localhost:{8080+i}" for i in range(5)]
TIMEOUT = 5
MAX_RETRIES = 3

def make_request_with_retry(method, url, **kwargs):
    """Make HTTP request with retry logic."""
    for attempt in range(MAX_RETRIES):
        try:
            if method.upper() == 'GET':
                return requests.get(url, timeout=TIMEOUT, **kwargs)
            elif method.upper() == 'PUT':
                return requests.put(url, timeout=TIMEOUT, **kwargs)
            elif method.upper() == 'DELETE':
                return requests.delete(url, timeout=TIMEOUT, **kwargs)
            elif method.upper() == 'POST':
                return requests.post(url, timeout=TIMEOUT, **kwargs)
        except requests.exceptions.RequestException as e:
            if attempt == MAX_RETRIES - 1:
                raise e
            time.sleep(1)
    return None

def get_leader():
    """Return the leader node's base URL."""
    for node in NODES:
        try:
            r = make_request_with_retry('GET', f"{node}/status")
            if r.status_code == 200:
                try:
                    status = r.json()
                    # Check if this node's state is "Leader"
                    if status.get("state") == "Leader":
                        return node
                except json.JSONDecodeError:
                    # Fallback to text search if JSON parsing fails
                    if '"state":"Leader"' in r.text:
                        return node
        except requests.exceptions.RequestException:
            continue
    return None

def wait_for_cluster_ready():
    """Wait until cluster is ready and a leader is elected."""
    print("Waiting for cluster to be ready...")
    
    for attempt in range(60):
        # Check for leader
        leader = get_leader()
        if leader:
            print(f"Cluster ready! Leader elected: {leader}")
            return leader
        time.sleep(2)
    
    raise RuntimeError("Cluster failed to elect leader after timeout")

def extract_value_from_response(response_data):
    """Extract value from your API response format."""
    if isinstance(response_data, dict):
        # Handle your API format: {"message": "success", "data": {"key": "...", "value": "..."}}
        if "data" in response_data and isinstance(response_data["data"], dict):
            return response_data["data"].get("value")
        # Handle simple format: {"value": "..."}
        elif "value" in response_data:
            return response_data["value"]
    return None

def test_basic_operations():
    """Test basic PUT/GET/DELETE operations."""
    print("\n=== Testing Basic Operations ===")
    
    leader = wait_for_cluster_ready()
    
    # Test PUT
    key, value = "test_key", "test_value"
    print(f"PUT {key}={value}")
    
    r = make_request_with_retry('PUT', f"{leader}/put/{key}", json={"value": value})
    assert r.status_code == 200, f"PUT failed: {r.status_code} {r.text}"
    print("✓ PUT successful")
    
    # Wait a moment for replication
    time.sleep(1)
    
    # Test GET from all healthy nodes
    print("Testing GET from all nodes...")
    successful_gets = 0
    for i, node in enumerate(NODES):
        try:
            r = make_request_with_retry('GET', f"{node}/get/{key}")
            if r.status_code == 200:
                data = r.json()
                actual_value = extract_value_from_response(data)
                assert actual_value == value, f"Wrong value on node {i+1}: got {actual_value}, expected {value}"
                successful_gets += 1
                print(f"✓ Node {i+1} has correct value")
            else:
                print(f"✗ Node {i+1} GET failed: {r.status_code} - {r.text}")
        except requests.exceptions.RequestException as e:
            print(f"✗ Node {i+1} unreachable: {e}")
        except json.JSONDecodeError:
            print(f"✗ Node {i+1} returned invalid JSON: {r.text}")
        except AssertionError as e:
            print(f"✗ Node {i+1} assertion failed: {e}")
    
    assert successful_gets >= 3, f"Less than majority of nodes have the value: {successful_gets}/5"
    print(f"✓ Replication successful ({successful_gets}/5 nodes)")
    
    # Test DELETE
    print(f"DELETE {key}")
    r = make_request_with_retry('DELETE', f"{leader}/delete/{key}")
    assert r.status_code == 200, f"DELETE failed: {r.status_code} {r.text}"
    print("✓ DELETE successful")
    
    # Wait for delete to propagate
    time.sleep(1)
    
    # Verify deletion on all nodes
    successful_deletes = 0
    for i, node in enumerate(NODES):
        try:
            r = make_request_with_retry('GET', f"{node}/get/{key}")
            if r.status_code == 404:
                successful_deletes += 1
                print(f"✓ Node {i+1} confirms deletion")
            else:
                print(f"✗ Node {i+1} still has key: {r.status_code} - {r.text}")
        except requests.exceptions.RequestException as e:
            print(f"✗ Node {i+1} unreachable: {e}")
    
    assert successful_deletes >= 3, f"Delete not propagated to majority: {successful_deletes}/5"
    print(f"✓ Delete propagated ({successful_deletes}/5 nodes)")

def debug_cluster_status():
    """Debug function to see what each node reports."""
    print("\n=== DEBUG: Cluster Status ===")
    
    for i, node in enumerate(NODES):
        print(f"\nNode {i+1} ({node}):")
        try:
            # Check health
            health_r = make_request_with_retry('GET', f"{node}/health")
            print(f"  Health: {health_r.status_code}")
            
            # Check status  
            status_r = make_request_with_retry('GET', f"{node}/status")
            print(f"  Status: {status_r.status_code}")
            if status_r.status_code == 200:
                try:
                    status = status_r.json()
                    print(f"  ID: {status.get('id')}")
                    print(f"  State: {status.get('state')}")
                    print(f"  Term: {status.get('term')}")
                    print(f"  Leader ID: {status.get('leader_id')}")
                    print(f"  Is Leader: {status.get('state') == 'Leader'}")
                except json.JSONDecodeError:
                    print(f"  Raw response: {status_r.text}")
            
        except requests.exceptions.RequestException as e:
            print(f"  ERROR: {e}")

def test_api_format():
    """Test a single operation to verify API response format."""
    print("\n=== Testing API Response Format ===")
    
    leader = wait_for_cluster_ready()
    
    # Test PUT and GET to see exact response format
    key, value = "format_test", "format_value"
    
    print(f"Testing PUT {key}={value}")
    put_r = make_request_with_retry('PUT', f"{leader}/put/{key}", json={"value": value})
    print(f"PUT Response: {put_r.status_code}")
    print(f"PUT Body: {put_r.text}")
    
    time.sleep(1)  # Wait for replication
    
    print(f"Testing GET {key}")
    get_r = make_request_with_retry('GET', f"{leader}/get/{key}")
    print(f"GET Response: {get_r.status_code}")
    print(f"GET Body: {get_r.text}")
    
    if get_r.status_code == 200:
        try:
            data = get_r.json()
            print(f"Parsed JSON: {data}")
            extracted_value = extract_value_from_response(data)
            print(f"Extracted value: {extracted_value}")
            print(f"Values match: {extracted_value == value}")
        except json.JSONDecodeError:
            print("Failed to parse JSON response")
    
    # Test non-existent key
    print(f"Testing GET non-existent key")
    missing_r = make_request_with_retry('GET', f"{leader}/get/nonexistent")
    print(f"Missing key response: {missing_r.status_code}")
    print(f"Missing key body: {missing_r.text}")

def get_container_name_for_node(node_url):
    """Map node URL to docker container name."""
    port = int(node_url.split(':')[-1])
    container_index = port - 8080 + 1
    project = os.environ.get("COMPOSE_PROJECT_NAME", "gopherkv")
    return f"{project}-node-{container_index}-1"

def test_leader_failover():
    """Test leader election after leader failure."""
    print("\n=== Testing Leader Failover ===")
    
    original_leader = wait_for_cluster_ready()
    print(f"Original leader: {original_leader}")
    
    # Store a value before failover
    test_key = "failover_test"
    test_value = "before_failover"
    r = make_request_with_retry('PUT', f"{original_leader}/put/{test_key}", 
                               json={"value": test_value})
    assert r.status_code == 200, "Failed to store test data before failover"
    time.sleep(1)  # Allow replication
    
    # Stop the leader container
    container_name = get_container_name_for_node(original_leader)
    print(f"Stopping leader container: {container_name}")
    
    try:
        result = subprocess.run(["docker", "stop", container_name], 
                              capture_output=True, text=True, timeout=10)
        if result.returncode != 0:
            print(f"Warning: Failed to stop container {container_name}: {result.stderr}")
    except subprocess.TimeoutExpired:
        print(f"Timeout stopping container {container_name}")
        
    print("✓ Leader stopped")
    
    # Wait for new leader election
    print("Waiting for new leader election...")
    new_leader = None
    for attempt in range(30):
        time.sleep(2)
        candidate_leader = get_leader()
        if candidate_leader and candidate_leader != original_leader:
            new_leader = candidate_leader
            break
    
    assert new_leader is not None, "No new leader elected after original leader failure"
    assert new_leader != original_leader, f"Same leader detected: {new_leader}"
    print(f"✓ New leader elected: {new_leader}")
    
    # Test new operations with new leader
    print("Testing operations with new leader...")
    
    failover_key = "after_failover"
    failover_value = "new_leader_works"
    r = make_request_with_retry('PUT', f"{new_leader}/put/{failover_key}", 
                               json={"value": failover_value})
    assert r.status_code == 200, "New leader cannot accept PUT requests"
    print("✓ New leader accepts writes")
    
    # Verify we can read the new value
    time.sleep(1)
    r = make_request_with_retry('GET', f"{new_leader}/get/{failover_key}")
    assert r.status_code == 200, "Cannot read from new leader"
    data = r.json()
    actual_value = extract_value_from_response(data)
    assert actual_value == failover_value, f"Wrong value from new leader: {actual_value}"
    print("✓ New leader read/write working")
    
    # Cleanup: restart the stopped container
    print(f"Restarting stopped container: {container_name}")
    try:
        subprocess.run(["docker", "start", container_name], 
                      capture_output=True, text=True, timeout=10)
    except:
        print("Warning: Failed to restart stopped container")

if __name__ == "__main__":
    print("=== KVStore Distributed Cluster Test Suite ===")
    
    try:
        # Wait a bit for containers to fully start
        print("Waiting for containers to initialize...")
        time.sleep(10)
        
        # Debug first to see what's happening
        debug_cluster_status()
        
        # Test API format
        test_api_format()
        
        # Run main tests
        test_basic_operations()
        test_leader_failover()
        
        print("\n🎉 All tests passed successfully!")
        
    except Exception as e:
        print(f"\n❌ Test failed: {e}")
        
        # Print cluster status for debugging
        debug_cluster_status()
        raise