package main

import (
	"bufio"
	"fmt"
	"net/rpc"
	"os"
	"strings"
	"time"
)

// RPC argument and reply types
type SetArgs struct {
	Bucket string
	Key    string
	Value  []byte
}

type GetArgs struct {
	Bucket string
	Key    string
}

type GetReply struct {
	Value []byte
	Found bool
}

type DelArgs struct {
	Bucket string
	Key    string
}

type DelReply struct {
	Deleted bool
}

// Metadata service RPC types
type GetPrimaryArgs struct {
	ClientID string
}

type GetPrimaryReply struct {
	PrimaryID   int
	PrimaryPort int
	LastUpdate  time.Time
}

type SubscribeArgs struct {
	ClientID string
}

type SubscribeReply struct {
	Success     bool
	PrimaryID   int
	PrimaryPort int
}

type PrimaryInfoReply struct {
	PrimaryID   int
	PrimaryPort int
	IsPrimary   bool
}

// Cluster configuration
type ClusterClient struct {
	nodes          []string
	readIndex      int
	primaryPort    int
	clientID       string
	lastMetaUpdate time.Time
	lastDiscovery  time.Time
	nodeHealth     map[string]time.Time // Track last successful connection
}

func NewClusterClient() *ClusterClient {
	return &ClusterClient{
		nodes:       []string{"localhost:8001", "localhost:8002", "localhost:8003"},
		readIndex:   0,
		primaryPort: 8001, // default
		clientID:    fmt.Sprintf("client-%d", time.Now().UnixNano()),
		nodeHealth:  make(map[string]time.Time),
	}
}

func (c *ClusterClient) subscribeToMetadata() error {
	client, err := rpc.Dial("tcp", "localhost:9000")
	if err != nil {
		return fmt.Errorf("failed to connect to metadata service: %v", err)
	}
	defer client.Close()

	args := &SubscribeArgs{ClientID: c.clientID}
	reply := &SubscribeReply{}

	err = client.Call("MetadataService.Subscribe", args, reply)
	if err != nil {
		return fmt.Errorf("failed to subscribe to metadata: %v", err)
	}

	if reply.Success {
		c.primaryPort = reply.PrimaryPort
		c.lastMetaUpdate = time.Now()
		fmt.Printf("[METADATA] Subscribed - Primary is Node %d on port %d\n", reply.PrimaryID, reply.PrimaryPort)
	}

	return nil
}

func (c *ClusterClient) updatePrimaryFromMetadata() error {
	// Check metadata every 2 seconds for faster detection
	if time.Since(c.lastMetaUpdate) < 2*time.Second {
		return nil
	}
	return c.forceUpdatePrimaryFromMetadata()
}

func (c *ClusterClient) forceUpdatePrimaryFromMetadata() error {
	client, err := rpc.Dial("tcp", "localhost:9000")
	if err != nil {
		return fmt.Errorf("metadata service unavailable: %v", err)
	}
	defer client.Close()

	args := &GetPrimaryArgs{ClientID: c.clientID}
	reply := &GetPrimaryReply{}

	err = client.Call("MetadataService.GetPrimary", args, reply)
	if err != nil {
		return fmt.Errorf("failed to get primary from metadata: %v", err)
	}

	if reply.PrimaryPort != c.primaryPort {
		oldPort := c.primaryPort
		c.primaryPort = reply.PrimaryPort
		fmt.Printf("[METADATA] Primary changed: %d -> %d\n", oldPort, reply.PrimaryPort)
	} else {
		fmt.Printf("[METADATA] Primary confirmed: %d\n", reply.PrimaryPort)
	}
	c.lastMetaUpdate = time.Now()

	return nil
}

func (c *ClusterClient) discoverPrimary() error {
	// Only discover every 10 seconds to avoid overhead
	if time.Since(c.lastDiscovery) < 10*time.Second {
		return nil
	}

	for _, node := range c.nodes {
		client, err := rpc.Dial("tcp", node)
		if err != nil {
			continue
		}

		args := struct{}{}
		reply := PrimaryInfoReply{}

		err = client.Call("DBService.WhoIsPrimary", &args, &reply)
		client.Close()

		if err == nil && reply.PrimaryPort > 0 {
			c.primaryPort = reply.PrimaryPort
			c.lastDiscovery = time.Now()
			fmt.Printf("[INFO] Discovered primary on port %d\n", reply.PrimaryPort)
			return nil
		}
	}

	return fmt.Errorf("could not discover primary")
}

func (c *ClusterClient) markNodeHealthy(node string) {
	c.nodeHealth[node] = time.Now()
}

func (c *ClusterClient) isNodeHealthy(node string) bool {
	lastSeen, exists := c.nodeHealth[node]
	if !exists {
		return true // Assume healthy if we haven't checked yet
	}
	// Consider node unhealthy if we haven't connected successfully in 30 seconds
	return time.Since(lastSeen) < 30*time.Second
}

func (c *ClusterClient) getHealthyNodes() []string {
	healthyNodes := []string{}
	for _, node := range c.nodes {
		if c.isNodeHealthy(node) {
			healthyNodes = append(healthyNodes, node)
		}
	}
	// If no nodes are healthy, return all nodes to allow recovery attempts
	if len(healthyNodes) == 0 {
		return c.nodes
	}
	return healthyNodes
}

func (c *ClusterClient) getReadNode() string {
	// Round robin through healthy nodes only
	healthyNodes := c.getHealthyNodes()
	if len(healthyNodes) == 0 {
		// Fallback to all nodes if none are healthy
		healthyNodes = c.nodes
	}

	node := healthyNodes[c.readIndex%len(healthyNodes)]
	c.readIndex = (c.readIndex + 1) % len(healthyNodes)
	return node
}

func (c *ClusterClient) getPrimaryNode() string {
	return fmt.Sprintf("localhost:%d", c.primaryPort)
}

func (c *ClusterClient) executeWriteWithMetadata(operation string, args interface{}) error {
	maxRetries := 3
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			// Force metadata update on retry
			fmt.Printf("[RETRY %d] Updating primary from metadata...\n", attempt)
			c.forceUpdatePrimaryFromMetadata()
		} else {
			// Normal metadata update
			c.updatePrimaryFromMetadata()
		}

		primaryNode := c.getPrimaryNode()
		client, err := rpc.Dial("tcp", primaryNode)
		if err != nil {
			if attempt == maxRetries-1 {
				return fmt.Errorf("failed to connect to primary %s after %d attempts: %v", primaryNode, maxRetries, err)
			}
			fmt.Printf("[RETRY %d] Failed to connect to primary %s: %v\n", attempt+1, primaryNode, err)
			continue
		}

		// Execute the operation
		var callErr error
		switch operation {
		case "SET":
			setArgs := args.(*SetArgs)
			reply := false
			callErr = client.Call("DBService.Set", setArgs, &reply)
			client.Close()
			if callErr == nil {
				if reply {
					fmt.Printf("[PRIMARY:%d] Set successful: %s:%s = %s\n", c.primaryPort, setArgs.Bucket, setArgs.Key, string(setArgs.Value))
				} else {
					fmt.Println("Set failed")
				}
				return nil
			}
		case "DEL":
			delArgs := args.(*DelArgs)
			reply := DelReply{}
			callErr = client.Call("DBService.Del", delArgs, &reply)
			client.Close()
			if callErr == nil {
				if reply.Deleted {
					fmt.Printf("[PRIMARY:%d] Delete successful: %s:%s\n", c.primaryPort, delArgs.Bucket, delArgs.Key)
				} else {
					fmt.Printf("[PRIMARY:%d] Key not found: %s:%s\n", c.primaryPort, delArgs.Bucket, delArgs.Key)
				}
				return nil
			}
		}

		client.Close()

		if attempt == maxRetries-1 {
			return fmt.Errorf("write operation failed after %d attempts: %v", maxRetries, callErr)
		}
		fmt.Printf("[RETRY %d] Operation failed: %v\n", attempt+1, callErr)
	}
	return nil
}

func main() {
	fmt.Println("FastDB Cluster Client (Metadata-Aware)")
	fmt.Println("======================================")
	fmt.Println("Available nodes:")
	fmt.Println("  Node 1: localhost:8001")
	fmt.Println("  Node 2: localhost:8002")
	fmt.Println("  Node 3: localhost:8003")
	fmt.Println("  Metadata: localhost:9000")
	fmt.Println()
	fmt.Println("Reads will round-robin across all nodes.")
	fmt.Println("Writes will go to primary (discovered via metadata service).")
	fmt.Println()

	clusterClient := NewClusterClient()

	// Subscribe to metadata service
	err := clusterClient.subscribeToMetadata()
	if err != nil {
		fmt.Printf("Warning: %v, using default primary port 8001\n", err)
	}

	fmt.Println("Enter commands (SET bucket key value, GET bucket key, DEL bucket key, EXIT):")
	fmt.Println("Example: SET users 1 Alice")

	scanner := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}

		command := scanner.Text()
		if strings.TrimSpace(command) == "" {
			continue
		}

		if strings.ToUpper(strings.TrimSpace(command)) == "EXIT" {
			fmt.Println("Goodbye!")
			break
		}

		// Parse command
		parts := strings.Fields(command)
		if len(parts) == 0 {
			continue
		}

		cmd := strings.ToUpper(parts[0])

		switch cmd {
		case "SET":
			if len(parts) < 4 {
				fmt.Println("Error: SET requires bucket, key and value")
				fmt.Println("Usage: SET bucket key value")
				continue
			}

			bucket := parts[1]
			key := parts[2]
			value := strings.Join(parts[3:], " ")

			args := &SetArgs{
				Bucket: bucket,
				Key:    key,
				Value:  []byte(value),
			}

			err := clusterClient.executeWriteWithMetadata("SET", args)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			}

		case "GET":
			if len(parts) < 3 {
				fmt.Println("Error: GET requires bucket and key")
				fmt.Println("Usage: GET bucket key")
				continue
			}

			// Use round robin for reads with retry on failure
			maxReadRetries := 3
			var readNode string
			var client *rpc.Client
			var err error

			for readAttempt := 0; readAttempt < maxReadRetries; readAttempt++ {
				readNode = clusterClient.getReadNode()
				client, err = rpc.Dial("tcp", readNode)
				if err != nil {
					// Mark node as unhealthy and try next
					delete(clusterClient.nodeHealth, readNode)
					if readAttempt == maxReadRetries-1 {
						fmt.Printf("Error connecting to node %s: %v\n", readNode, err)
						continue
					}
					continue
				}
				break
			}

			if client == nil {
				continue
			}

			bucket := parts[1]
			key := parts[2]

			args := GetArgs{
				Bucket: bucket,
				Key:    key,
			}

			reply := GetReply{}

			err = client.Call("DBService.Get", &args, &reply)
			client.Close()

			if err != nil {
				// Mark node as unhealthy on RPC failure
				delete(clusterClient.nodeHealth, readNode)
				fmt.Printf("Error calling Get on %s: %v\n", readNode, err)
				continue
			}

			// Mark node as healthy on successful operation
			clusterClient.markNodeHealthy(readNode)

			if reply.Found {
				fmt.Printf("[%s] Get successful: %s:%s = %s\n", readNode, bucket, key, string(reply.Value))
			} else {
				fmt.Printf("[%s] Key not found: %s:%s\n", readNode, bucket, key)
			}

		case "DEL":
			if len(parts) < 3 {
				fmt.Println("Error: DEL requires bucket and key")
				fmt.Println("Usage: DEL bucket key")
				continue
			}

			bucket := parts[1]
			key := parts[2]

			args := &DelArgs{
				Bucket: bucket,
				Key:    key,
			}

			err := clusterClient.executeWriteWithMetadata("DEL", args)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			}

		default:
			fmt.Println("Error: Unknown command. Use SET, GET, DEL, or EXIT")
		}
	}
}
