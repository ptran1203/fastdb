package fastdb

/* ------------------------------- Imports --------------------------- */

import (
	"errors"
	"fmt"
	"sync"

	"github.com/marcelloh/fastdb/persist"
)

/* ---------------------- Constants/Types/Variables ------------------ */

// DB represents a collection of key-value pairs that persist on disk or memory.
type DB struct {
	aof  *persist.AOF
	keys map[string]map[string][]byte
	mu   sync.RWMutex
	consistentHash *Consistent
	nodes map[string]bool
}

/* -------------------------- Methods/Functions ---------------------- */

/*
Open opens a database at the provided path.
If the file doesn't exist, it will be created automatically.
If the path is ':memory:' then the database will be opened in memory only.
*/
func Open(path string, syncIime int) (*DB, error) {
	var (
		aof *persist.AOF
		err error
	)

	keys := make(map[string]map[string][]byte)

	if path != ":memory:" {
		aof, keys, err = persist.OpenPersister(path, syncIime)
	}

	// Initialize consistent hash ring
	consistentHash := New()
	nodes := make(map[string]bool)

	// Return the DB pointer.
	return &DB{aof: aof, keys: keys, consistentHash: consistentHash, nodes: nodes}, err //nolint:wrapcheck // it is already wrapped
}

/*
Defrag optimises the file to reflect the latest state.
*/
func (fdb *DB) Defrag() error {
	fdb.mu.Lock()
	defer fdb.mu.Unlock()

	var err error

	err = fdb.aof.Defrag(fdb.keys)
	if err != nil {
		err = fmt.Errorf("defrag error: %w", err)
	}

	return err
}

/*
AddNode adds a new node (IP address) to the consistent hash ring for sharding.
Returns an error if the node already exists.
*/
func (fdb *DB) AddNode(ip string) error {
	fdb.mu.Lock()
	defer fdb.mu.Unlock()

	if fdb.nodes[ip] {
		return fmt.Errorf("node %s already exists", ip)
	}

	fdb.consistentHash.Add(ip)
	fdb.nodes[ip] = true

	return nil
}

/*
RemoveNode removes a node (IP address) from the consistent hash ring.
Returns an error if the node does not exist.
*/
func (fdb *DB) RemoveNode(ip string) error {
	fdb.mu.Lock()
	defer fdb.mu.Unlock()

	if !fdb.nodes[ip] {
		return fmt.Errorf("node %s does not exist", ip)
	}

	fdb.consistentHash.Remove(ip)
	delete(fdb.nodes, ip)

	return nil
}

/*
GetNodeId returns the node (IP address) responsible for handling a given key
using consistent hashing. Returns an error if the hash ring is empty.
*/
func (fdb *DB) GetNodeId(key string) (string, error) {
	fdb.mu.RLock()
	defer fdb.mu.RUnlock()

	node, err := fdb.consistentHash.Get(key)
	if err != nil {
		return "", fmt.Errorf("failed to get node for key %s: %w", key, err)
	}

	return node, nil
}

/*
Del deletes one map value in a bucket.
*/
func (fdb *DB) Del(bucket string, key string) (bool, error) {
	var err error

	fdb.mu.Lock()
	// Unlock the mutex when the function returns
	defer fdb.mu.Unlock()

	// bucket exists?
	_, found := fdb.keys[bucket]
	if !found {
		return found, nil
	}

	// key exists in bucket?
	_, found = fdb.keys[bucket][key]
	if !found {
		return found, nil
	}

	if fdb.aof != nil {
		lines := "del\n" + bucket + "_" + key + "\n"

		err = fdb.aof.Write(lines)
		if err != nil {
			return false, fmt.Errorf("del->write error: %w", err)
		}
	}

	delete(fdb.keys[bucket], key)

	if len(fdb.keys[bucket]) == 0 {
		delete(fdb.keys, bucket)
	}

	return true, nil
}

/*
Get returns one map value from a bucket using consistent hashing for sharding.
*/
func (fdb *DB) Get(bucket string, key string) ([]byte, bool) {
	fdb.mu.RLock()
	defer fdb.mu.RUnlock()

	// If nodes are available, check which node should handle this key
	if len(fdb.nodes) > 0 {
		shardKey := bucket + "_" + key
		node, err := fdb.consistentHash.Get(shardKey)
		if err == nil {
			// In a distributed system, you would forward the request to the appropriate node
			// For this implementation, we'll retrieve locally but log which node should handle it
			fmt.Printf("Key %s should be handled by node: %s\n", shardKey, node)
		}
	}

	data, ok := fdb.keys[bucket][key]

	return data, ok
}

/*
GetAll returns all map values from a bucket.
*/
func (fdb *DB) GetAll(bucket string) (map[string][]byte, error) {
	fdb.mu.RLock()
	defer fdb.mu.RUnlock()

	bmap, found := fdb.keys[bucket]
	if !found {
		return nil, errors.New("bucket not found")
	}

	return bmap, nil
}

/*
Info returns info about the storage.
*/
func (fdb *DB) Info() string {
	count := 0
	for i := range fdb.keys {
		count += len(fdb.keys[i])
	}

	return fmt.Sprintf("%d record(s) in %d bucket(s)", count, len(fdb.keys))
}

/*
Set stores one map value in a bucket using consistent hashing for sharding.
*/
func (fdb *DB) Set(bucket string, key string, value []byte) error {
	fdb.mu.Lock()
	defer fdb.mu.Unlock()

	// If nodes are available, check which node should handle this key
	if len(fdb.nodes) > 0 {
		shardKey := bucket + "_" + key
		node, err := fdb.consistentHash.Get(shardKey)
		if err != nil {
			return fmt.Errorf("failed to determine node for key %s: %w", shardKey, err)
		}
		// In a distributed system, you would forward the request to the appropriate node
		// For this implementation, we'll store locally but log which node should handle it
		fmt.Printf("Key %s should be handled by node: %s\n", shardKey, node)
	}

	if fdb.aof != nil {
		lines := "set\n" + bucket + "_" + key + "\n" + string(value) + "\n"

		err := fdb.aof.Write(lines)
		if err != nil {
			return fmt.Errorf("sel->write error: %w", err)
		}
	}

	_, found := fdb.keys[bucket]
	if !found {
		fdb.keys[bucket] = map[string][]byte{}
	}

	fdb.keys[bucket][key] = value

	return nil
}

/*
Close closes the database.
*/
func (fdb *DB) Close() error {
	if fdb.aof != nil {
		fdb.mu.Lock()
		defer fdb.mu.Unlock()

		err := fdb.aof.Close()
		if err != nil {
			return fmt.Errorf("close error: %w", err)
		}
	}

	fdb.keys = make(map[string]map[string][]byte)

	return nil
}
