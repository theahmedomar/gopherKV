package main

import (
	"fmt"
	"net"
)

func getLocalIPs() ([]string, error) {
	var ips []string
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				ips = append(ips, ipnet.IP.String())
			}
		}
	}
	return ips, nil
}

func discoverNodes(serviceName string) (map[string]string, error) {
	nodes := make(map[string]string)
	ips, err := net.LookupHost(serviceName)
	if err != nil {
		return nil, fmt.Errorf("could not lookup host %s: %w", serviceName, err)
	}

	port := getEnv("PEER_PORT", "8080")

	for _, ip := range ips {
		nodeID := ip
		addr := fmt.Sprintf("%s:%s", ip, port)
		nodes[nodeID] = addr
	}

	return nodes, nil
}

func identifySelfAndPeers(localIPs []string, allNodes map[string]string) (string, map[string]string) {
	localIPSet := make(map[string]struct{})
	for _, ip := range localIPs {
		localIPSet[ip] = struct{}{}
	}

	for id := range allNodes {
		if _, isLocal := localIPSet[id]; isLocal {
			// Found self, now build the peers map
			peers := make(map[string]string)
			for peerID, peerAddr := range allNodes {
				if peerID != id {
					peers[peerID] = peerAddr
				}
			}
			return id, peers
		}
	}
	return "", nil
}
