package main

import (
	"fmt"
	"log"
	
	"github.com/marcelloh/fastdb"
)

func main() {
	fmt.Println("FastDB Consistent Hashing Test Cases")
	fmt.Println("===================================")
	
	// Open database
	db, err := fastdb.Open(":memory:", 0)
	if err != nil {
		log.Fatalf("Failed to open database: %v", err)
	}
	defer db.Close()

	// TC01: AddNode(ip)
	fmt.Println("\n=== TC01: AddNode(ip) ===")
	nodes := []string{"192.168.1.1:8080", "192.168.1.2:8080", "192.168.1.3:8080"}
	
	for _, node := range nodes {
		err := db.AddNode(node)
		if err != nil {
			log.Printf("Failed to add node %s: %v", node, err)
		} else {
			fmt.Printf("✓ Added node: %s\n", node)
		}
	}
	
	// Try to add duplicate node (should fail)
	err = db.AddNode("192.168.1.1:8080")
	if err != nil {
		fmt.Printf("✓ Correctly rejected duplicate node: %s (Error: %v)\n", "192.168.1.1:8080", err)
	} else {
		fmt.Printf("✗ Should have rejected duplicate node: %s\n", "192.168.1.1:8080")
	}

	// TC02: RemoveNode(ip)
	fmt.Println("\n=== TC02: RemoveNode(ip) ===")
	err = db.RemoveNode("192.168.1.2:8080")
	if err != nil {
		log.Printf("Failed to remove node: %v", err)
	} else {
		fmt.Printf("✓ Removed node: 192.168.1.2:8080\n")
	}
	
	// Try to remove a node that doesn't exist (should fail)
	err = db.RemoveNode("192.168.1.99:8080")
	if err != nil {
		fmt.Printf("✓ Correctly rejected removal of non-existent node: %s (Error: %v)\n", "192.168.1.99:8080", err)
	} else {
		fmt.Printf("✗ Should have rejected removal of non-existent node: %s\n", "192.168.1.99:8080")
	}

	// TC03: GetNodeId(key)
	fmt.Println("\n=== TC03: GetNodeId(key) ===")
	testKeys := []string{"user:123", "user:456", "user:789", "product:abc", "product:def"}
	
	for _, key := range testKeys {
		node, err := db.GetNodeId(key)
		if err != nil {
			log.Printf("Failed to get node for key %s: %v", key, err)
		} else {
			fmt.Printf("✓ Key '%s' routes to node: %s\n", key, node)
		}
	}

	// TC04: Set(key, value)
	fmt.Println("\n=== TC04: Set(bucket, key, value) ===")
	testData := map[string]map[string][]byte{
		"users": {
			"user:123": []byte("John Doe"),
			"user:456": []byte("Jane Smith"),
			"user:789": []byte("Bob Johnson"),
		},
		"products": {
			"product:abc": []byte("Laptop"),
			"product:def": []byte("Mouse"),
		},
	}
	
	for bucket, keyValues := range testData {
		for key, value := range keyValues {
			err := db.Set(bucket, key, value)
			if err != nil {
				log.Printf("Failed to set %s:%s: %v", bucket, key, err)
			} else {
				fmt.Printf("✓ Set %s:%s = %s\n", bucket, key, string(value))
			}
		}
	}

	// TC05: Get(key)
	fmt.Println("\n=== TC05: Get(bucket, key) ===")
	testKeys2 := map[string][]string{
		"users":    {"user:123", "user:456", "user:789"},
		"products": {"product:abc", "product:def"},
	}
	
	for bucket, keys := range testKeys2 {
		for _, key := range keys {
			value, found := db.Get(bucket, key)
			if !found {
				fmt.Printf("✗ Key %s:%s not found\n", bucket, key)
			} else {
				fmt.Printf("✓ Get %s:%s = %s\n", bucket, key, string(value))
			}
		}
	}

	// Bonus: Key distribution test
	fmt.Println("\n=== Key Distribution Analysis ===")
	nodeKeyCount := make(map[string]int)
	totalKeys := 100
	
	for i := 0; i < totalKeys; i++ {
		key := fmt.Sprintf("test_key_%d", i)
		node, err := db.GetNodeId(key)
		if err != nil {
			continue
		}
		nodeKeyCount[node]++
	}
	
	fmt.Printf("Distribution of %d test keys across remaining nodes:\n", totalKeys)
	for node, count := range nodeKeyCount {
		percentage := float64(count) / float64(totalKeys) * 100
		fmt.Printf("  Node %s: %d keys (%.1f%%)\n", node, count, percentage)
	}

	fmt.Println("\n🎉 All test cases completed!")
	fmt.Println("\nNote: The Set and Get operations show which node should handle each key")
	fmt.Println("in a distributed setup. In this single-node demo, data is stored locally")
	fmt.Println("but the routing decisions are made using consistent hashing.")
}