

# GopherKV: Go Distributed KV Store with Raft Consensus


This project is a fault-tolerant, distributed key-value store built in Go. It uses the Raft consensus algorithm to ensure data consistency and high availability across a cluster of nodes. The entire application is designed to be run in a containerized environment using Docker.

## Features

  * **Distributed Key-Value Store**: Supports basic `PUT`, `GET`, and `DELETE` operations.
  * **Raft Consensus**: Implements the Raft algorithm for leader election, log replication, and fault tolerance.
  * **High Availability**: The cluster can tolerate the failure of up to `(N-1)/2` nodes in an N-node cluster.
  * **Automatic Peer Discovery**: Nodes automatically discover each other using DNS service discovery within a Docker network.
  * **HTTP API**: Simple and clean HTTP-based API for interacting with the store.
  * **Request Forwarding**: Follower nodes automatically forward write requests (`PUT`, `DELETE`) to the cluster leader.
  * **Durable Log**: Each node appends its term, vote and log entries to a file and fsyncs it before voting or acknowledging, so an acknowledged write survives a crash.
  * **Snapshots**: The key-value state is saved every minute and on shutdown, so a restarted node doesn't replay its whole log.
  * **Configurable Size**: Set `CLUSTER_SIZE` (default 5, minimum 3).

## Architecture

The system is designed to run as a multi-node cluster (5 nodes by default).

1.  **Leader Election**: When the cluster starts, nodes enter an election to choose a single **leader**.
2.  **Client Interaction**:
      * The leader is responsible for handling all write operations (`PUT`, `DELETE`). It replicates the operation to its log and then broadcasts it to all follower nodes.
      * All nodes (leaders and followers) can handle read operations (`GET`) directly, providing fast reads.
3.  **Log Replication**: The leader ensures that all follower nodes have a consistent and up-to-date log of operations. An operation is only committed and applied to the key-value store after a majority of nodes have acknowledged it.
4.  **Fault Tolerance**: If the leader node fails, the remaining nodes will detect its absence and automatically begin a new election to choose a new leader, ensuring the service remains available.

## Prerequisites

  * Go (version 1.24 or later)
  * Docker
  * Docker Compose

## Getting Started 

You can run the cluster in two ways: with a load-balancing proxy (recommended for a production-like setup) or with each node's port exposed directly (useful for testing).

### Option 1: Run with NGINX Proxy (Production-like)

This setup starts the `kvstore` nodes and an NGINX proxy that exposes a single entry point on port 80.

1.  **Build and start the services:**

    ```sh
    docker compose up --build

    # or with a different number of nodes
    CLUSTER_SIZE=3 docker compose up --build
    ```

2.  **Interact with the cluster via the proxy on port 80:**

    ```sh
    # Set a value
    curl -X PUT -H "Content-Type: application/json" -d '{"value":"Hello World"}' http://localhost/put/mykey

    # Get the value
    curl http://localhost/get/mykey
    ```

### Option 2: Run in Test Mode (Direct Port Access)

This setup starts 5 `kvstore` nodes and maps their ports directly to the host (`8080` through `8084`). This is useful for inspecting the status of individual nodes.

1.  **Build and start the services:**

    ```sh
    docker-compose -f docker-compose.test.yml up --build 
    ```

2.  **Interact with any node directly:**

    ```sh
    # Send a request to the first node
    curl -X PUT -d '{"value":"some_value"}' http://localhost:8080/put/anotherkey

    # Read it back from a different node
    curl http://localhost:8083/get/anotherkey
    ```

## API Endpoints

The following endpoints are available on each node.

| Method | Endpoint         | Description                                                                                                                              |
| :----- | :--------------- | :--------------------------------------------------------------------------------------------------------------------------------------- |
| `PUT`    | `/put/{key}`     | Creates or updates a value for the given key. If sent to a follower, it will be forwarded to the leader. The value is sent in the body. |
| `GET`    | `/get/{key}`     | Retrieves the value for the given key.                                                                                                   |
| `DELETE` | `/delete/{key}`  | Deletes the key-value pair. If sent to a follower, it will be forwarded to the leader.                                                   |
| `GET`    | `/status`        | Returns the internal Raft status of the node (e.g., its role, current term, leader address).                                             |
| `GET`    | `/health`        | A simple health check endpoint that returns `OK` if the node is running.                                                                 |

## Tests

```sh
go test -race ./...
```

The cluster tests run 3, 5 and 7 nodes in one process, crash the leader repeatedly, and restart every node from disk.

## Limitations

  * **No log compaction.** Snapshots don't trim the log, so it grows with every write.
  * **Reads can be stale.** Any node answers a `GET` from its own state.
  * **Fixed membership.** Nodes can't join or leave a running cluster, and a starting node waits until all `CLUSTER_SIZE` nodes are up.
  * **State follows the container.** Files are named after the container hostname. Restarting a container keeps its state; recreating it (`docker compose down` then `up`) starts empty.
