package pulse

import (
	"context"
	"errors"
	"net"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

func validDomain(s string) bool {
	if len(s) == 0 || len(s) > 253 {
		return false
	}
	for _, label := range strings.Split(s, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, ch := range label {
			if !(ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-') {
				return false
			}
		}
	}
	return true
}
func validateEndpoints(cfg *Config) error {
	var urls []string
	for _, s := range cfg.Seeds {
		u, e := url.Parse(s)
		if e != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
			return errors.New("pulse: invalid voter base URL")
		}
		u.Path = ""
		if !slices.Contains(urls, u.String()) {
			urls = append(urls, u.String())
		}
	}
	cfg.Seeds = urls
	cfg.DiscoveryDomain = strings.TrimSuffix(strings.ToLower(cfg.DiscoveryDomain), ".")
	if cfg.DiscoveryDomain != "" && !validDomain(cfg.DiscoveryDomain) {
		return errors.New("pulse: invalid discovery domain")
	}
	if len(urls) == 0 && cfg.DiscoveryDomain == "" {
		return errors.New("pulse: configure voter seeds or a discovery domain")
	}
	return nil
}

func srvEndpoints(domain string, records []*net.SRV) []string {
	var endpoints []string
	for _, r := range records {
		name := strings.TrimSuffix(strings.ToLower(r.Target), ".")
		if r.Port == 0 || !validDomain(name) || (name != domain && !strings.HasSuffix(name, "."+domain)) {
			continue
		}
		endpoint := "https://" + net.JoinHostPort(name, strconv.Itoa(int(r.Port)))
		if !slices.Contains(endpoints, endpoint) {
			endpoints = append(endpoints, endpoint)
		}
	}
	sort.Strings(endpoints)
	return endpoints
}
func (c *Client) discover(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		lookup, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, records, err := net.DefaultResolver.LookupSRV(lookup, "pulse", "tcp", c.config.DiscoveryDomain)
		cancel()
		c.updateDiscovery(c.config.DiscoveryDomain, records, err)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// A temporary resolver failure keeps the last successful endpoint set.
func (c *Client) updateDiscovery(domain string, records []*net.SRV, err error) {
	if err != nil {
		return
	}
	endpoints := srvEndpoints(domain, records)
	c.mu.Lock()
	c.discovered = endpoints
	c.mu.Unlock()
	c.notify()
}

func (c *Client) peers() []string { return c.peerCandidates(false) }
func (c *Client) peerCandidates(discovery bool) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	peers := slices.Clone(c.config.Seeds)
	for _, p := range c.discovered {
		if !slices.Contains(peers, p) {
			peers = append(peers, p)
		}
	}
	if discovery && c.topo == nil && !c.config.DisableTopology {
		for _, p := range c.cachedPeers {
			if !slices.Contains(peers, p) {
				peers = append(peers, p)
			}
		}
	}
	if c.topo != nil {
		for _, p := range c.topo.ordered {
			if !slices.Contains(peers, p) {
				peers = append(peers, p)
			}
		}
	}
	if !discovery {
		peers = slices.DeleteFunc(peers, func(p string) bool {
			return c.foreign[p] || len(c.clusterID) > 0 && !c.config.DisableTopology && !c.verified[p] && (c.topo == nil || !slices.Contains(c.topo.ordered, p))
		})
	}
	if len(peers) == 0 {
		return nil
	}
	first := slices.Index(peers, c.active)
	if first < 0 {
		id, _ := strconv.ParseUint(c.producer[:16], 16, 64)
		first = int(id % uint64(len(peers)))
	}
	peers = append(peers[first:len(peers):len(peers)], peers[:first]...)
	return slices.Concat(slices.DeleteFunc(slices.Clone(peers), func(p string) bool { return c.unhealthy[p] }), slices.DeleteFunc(peers, func(p string) bool { return !c.unhealthy[p] }))
}
