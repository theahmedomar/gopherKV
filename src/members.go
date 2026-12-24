package main

import (
	"fmt"
	"net"
	"strings"
)

const minClusterSize = 3

// parseMembers splits the full member list, which must be the same on every
// node, into this node's address and its peers. A member's host is its ID.
func parseMembers(selfID, list string) (string, map[string]string, error) {
	members := make(map[string]string)
	for _, addr := range strings.Split(list, ",") {
		addr = strings.TrimSpace(addr)
		id, port, err := net.SplitHostPort(addr)
		if err != nil || id == "" || port == "" {
			return "", nil, fmt.Errorf("PEERS: %q is not host:port", addr)
		}
		if _, ok := members[id]; ok {
			return "", nil, fmt.Errorf("PEERS: %q is listed twice", id)
		}
		members[id] = addr
	}
	if len(members) < minClusterSize {
		return "", nil, fmt.Errorf("PEERS: need at least %d nodes, got %d", minClusterSize, len(members))
	}

	self, ok := members[selfID]
	if !ok {
		return "", nil, fmt.Errorf("NODE_ID %q is not in PEERS", selfID)
	}
	delete(members, selfID)
	return self, members, nil
}
