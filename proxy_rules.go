package http_client

import (
	"errors"
	"net"
	"net/netip"
	"strings"
)

// proxyRule is an explicit exception. A leading dot matches subdomains only.
type proxyRule struct {
	host, port string
	prefix     netip.Prefix
	subdomains bool
}

// parseProxyRules rejects malformed exceptions instead of changing routing silently.
func parseProxyRules(entries []string) ([]proxyRule, error) {
	var rules []proxyRule
	for _, entry := range entries {
		s := strings.TrimSpace(entry)
		if s == "" {
			continue
		}
		if s == "*" {
			rules = append(rules, proxyRule{host: s})
			continue
		}
		if prefix, err := netip.ParsePrefix(s); err == nil {
			rules = append(rules, proxyRule{prefix: prefix})
			continue
		}
		var rule proxyRule
		if h, port, err := net.SplitHostPort(s); err == nil {
			if !validPort(port) {
				return nil, errors.New("http_client: invalid NO_PROXY port")
			}
			s, rule.port = h, port
		}
		// An IP exception matches only that address, never a DNS name ending in it.
		if ip, err := netip.ParseAddr(s); err == nil {
			ip = ip.Unmap()
			rule.prefix = netip.PrefixFrom(ip, ip.BitLen())
			rules = append(rules, rule)
			continue
		}
		if strings.HasPrefix(s, "*.") {
			s = strings.TrimPrefix(s, "*")
		}
		rule.subdomains = strings.HasPrefix(s, ".")
		host, err := proxyHost(strings.TrimPrefix(s, "."))
		if err != nil {
			return nil, errors.New("http_client: invalid NO_PROXY host or prefix")
		}
		rule.host = host
		rules = append(rules, rule)
	}
	return rules, nil
}

// bypasses matches literal IPs and DNS label boundaries, never resolved addresses.
func (p *proxyRoute) bypasses(addr string) bool {
	if len(p.bypass) == 0 {
		return false
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	host, err = proxyHost(host)
	if err != nil {
		return false
	}
	ip, ipErr := netip.ParseAddr(host)
	for _, rule := range p.bypass {
		if rule.port != "" && rule.port != port {
			continue
		}
		if rule.prefix.IsValid() {
			if rule.prefix.Contains(ip) {
				return true
			}
			continue
		}
		if rule.host == "*" || (!rule.subdomains && host == rule.host) {
			return true
		}
		if ipErr != nil && strings.HasSuffix(host, "."+rule.host) {
			return true
		}
	}
	return false
}
