# LogGrid — Distributed Log Management System

LogGrid is a distributed log collection system built with Go and gRPC. It collects log entries from multiple machines, processes them concurrently, streams them to a central server, and stores them in JSONL format.

## Features

- **Multi-machine collection:** Multiple agents can send logs to one central server.
- **Live log monitoring:** Polls log files and detects newly appended entries.
- **Concurrent processing:** Uses goroutines, channels, and a worker pool.
- **gRPC communication:** Uses Protocol Buffers and client-streaming RPC.
- **Batch transmission:** Groups log entries before sending.
- **Retry mechanism:** Retries failed transmissions with bounded exponential backoff and retains failed batches in memory.
- **Source identification:** Records machine ID, application ID, and file path.
- **Persistent storage:** Stores received entries in JSONL format.
- **Graceful shutdown:** Handles interruption signals and shuts down workers and the gRPC server gracefully.

## Architecture

```text
Machine 1                         Machine 2
+------------------+              +------------------+
| Log File         |              | Log File         |
+--------+---------+              +--------+---------+
         |                                 |
+--------v---------+              +--------v---------+
| LogGrid Agent    |              | LogGrid Agent    |
| File Watcher     |              | File Watcher     |
| Worker Pool      |              | Worker Pool      |
| Batching         |              | Batching         |
| Retry Mechanism  |              | Retry Mechanism  |
+--------+---------+              +--------+---------+
         |                                 |
         +---------------+-----------------+
                         |
                    gRPC Streaming
                         |
              +----------v-----------+
              | Central LogGrid      |
              | Server               |
              |                      |
              | Log Receiver         |
              | JSONL Storage        |
              +----------------------+
```

## Technology Stack

- Go
- gRPC
- Protocol Buffers
- Goroutines and channels
- `sync.WaitGroup` and atomic operations
- JSONL file storage
- Go testing and race detector

## Project Structure

```text
loggrid/
├── cmd/
│   ├── agent/
│   │   └── main.go
│   └── server/
│       └── main.go
├── internal/
│   ├── collector/
│   ├── logentry/
│   ├── processor/
│   ├── storage/
│   └── transport/
├── proto/
│   ├── log.proto
│   ├── log.pb.go
│   └── log_grpc.pb.go
├── go.mod
├── go.sum
└── README.md
```

## Requirements

- Go (compatible with the version declared in `go.mod`)
- Network connectivity between agents and the central server
- Access to the log files being monitored

## Setup

Clone the repository:

```bash
git clone https://github.com/vkarthikgourav/loggrid.git
cd loggrid
```

Download dependencies:

```bash
go mod download
```

## Running the Central Server

Start the server:

```bash
go run ./cmd/server
```

The server listens on TCP port `50051` and writes received entries to `logs.jsonl`.

## Running an Agent

Start an agent:

```bash
go run ./cmd/agent --machine MACHINE-01 --app PaymentService --file sample.log --server localhost:50051
```

### Agent options

| Flag | Description | Default |
|---|---|---|
| `--machine` | Machine identifier | Hostname |
| `--app` | Application identifier | `default-app` |
| `--file` | Log file to monitor | `sample.log` |
| `--server` | Central server address | `localhost:50051` |

Append a complete newline-terminated log entry to the monitored file to test collection:

```text
2026-12-31 17:00:00 ERROR Payment gateway timeout
```

## Connecting Multiple Machines

1. Start the central server on the host machine.
2. Allow inbound TCP traffic on port `50051` from the agent machines.
3. Ensure the agents can reach the server over the network.
4. Start an agent on each machine, specifying its own machine ID, application ID, log file, and server address.

Example:

```bash
go run ./cmd/agent --machine BROKER-01 --app PaymentService --file broker.log --server SERVER_IP:50051
```

```bash
go run ./cmd/agent --machine CLIENT-01 --app InventoryService --file client.log --server SERVER_IP:50051
```

## Running LogGrid Across Multiple VMware VMs

This section explains how to run LogGrid with a Windows host acting as the central server and multiple Ubuntu virtual machines acting as log-collection agents.

### Example Network Architecture

```text
              VMware NAT Network
                  192.168.196.0/24

       +-----------------------------+
       |                             |
+------v-------+              +------v-------+
| Windows Host |              | Ubuntu VM 1  |
|              |              |              |
| gRPC Server  |<-------------| LogGrid Agent|
| Port: 50051  |              | Broker       |
|              |              +--------------+
| 192.168.196.1|
|              |              +--------------+
| logs.jsonl   |<-------------| Ubuntu VM 2  |
+--------------+              |              |
                              | LogGrid Agent|
                              | Client       |
                              +--------------+
```

### 1. Configure the Windows Host

Start PowerShell in the LogGrid project directory:

```powershell
cd G:\Distributed_Log_System
```

Allow inbound gRPC traffic from your VM addresses. Run PowerShell as Administrator:

```powershell
New-NetFirewallRule `
  -DisplayName "LogGrid gRPC 50051" `
  -Direction Inbound `
  -Protocol TCP `
  -LocalPort 50051 `
  -RemoteAddress 192.168.196.128,192.168.196.129 `
  -Action Allow `
  -Profile Any
```

Replace the remote addresses with your actual VM IP addresses.

Start the central server:

```powershell
go run ./cmd/server
```

The server listens on port `50051`.

### 2. Prepare Ubuntu VM 1

Install Go and Git if they are not already installed.

Clone the repository:

```bash
git clone https://github.com/vkarthikgourav/loggrid.git
cd loggrid
go mod download
```

Create a sample application log:

```bash
echo "2026-12-31 15:00:00 INFO Broker service started" > broker.log
```

Start the agent:

```bash
go run ./cmd/agent \
  --machine BROKER-01 \
  --app PaymentService \
  --file broker.log \
  --server 192.168.196.1:50051
```

### 3. Prepare Ubuntu VM 2

Clone the repository and download dependencies as described above.

Create another log file:

```bash
echo "2026-12-31 15:01:00 INFO Client service started" > client.log
```

Start its agent:

```bash
go run ./cmd/agent \
  --machine CLIENT-01 \
  --app InventoryService \
  --file client.log \
  --server 192.168.196.1:50051
```

### 4. Verify Network Connectivity

From each Ubuntu VM, test connectivity to the Windows host:

```bash
ping -c 4 192.168.196.1
```

Check whether the gRPC port is reachable:

```bash
nc -vz 192.168.196.1 50051
```

If `nc` is unavailable, install it:

```bash
sudo apt update
sudo apt install netcat-openbsd
```

If connectivity fails, check VMware network configuration, IP addresses, Windows Firewall rules, and whether the central server is running.

### 5. Test Live Log Collection

Keep both agents running. Append new entries from their respective Ubuntu VMs:

VM 1:

```bash
echo "2026-12-31 15:02:00 ERROR Payment gateway timeout" >> broker.log
```

VM 2:

```bash
echo "2026-12-31 15:03:00 WARN Inventory stock running low" >> client.log
```

On the Windows host, inspect the central storage:

```powershell
Get-Content .\logs.jsonl -Tail 10
```

You should see entries containing the machine ID, application ID, file path, timestamp, log level, and message.

### 6. Stop the Agents and Server

Press `Ctrl+C` in each Ubuntu agent terminal.

Press `Ctrl+C` in the Windows server terminal to initiate graceful server shutdown.

### Notes

- The example uses VMware NAT networking and assumes the host and VMs can reach each other on the selected network.
- Replace example IP addresses with the actual addresses assigned by your VMware network.
- Ensure TCP port `50051` is allowed only from trusted agent machines.
- This example uses insecure gRPC credentials. Use TLS and authentication before exposing the service to untrusted networks.
- The Windows host must remain running while agents are sending logs.

## Testing

Run all tests:

```bash
go test ./... -v
```

Run the race detector:

```bash
go test -race ./...
```

## Current Limitations

- Failed batches are retained in memory and can be lost if an agent process crashes.
- Retries can potentially produce duplicate entries if the server receives a batch but the client does not receive its response.
- File rotation and replacement detection are not implemented.
- Communication currently uses insecure gRPC credentials; TLS should be configured before production deployment.
- Storage currently uses a local JSONL file rather than a database.
- A failed final batch during shutdown is not persisted to disk and may be lost.

## Future Improvements

- Persistent agent-side buffering.
- TLS and authentication.
- Duplicate detection and idempotent ingestion.
- File rotation support.
- Database-backed storage.
- Monitoring and operational dashboards.

## Author

**Visinigiri Karthik Gourav**

GitHub: [vkarthikgourav](https://github.com/vkarthikgourav)