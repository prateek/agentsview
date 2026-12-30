package s3protect

import (
	"errors"
	"net"
	"net/netip"
	"strings"

	"go.kenn.io/agentsview/internal/httputil"
	"golang.org/x/net/idna"
)

// EndpointIdentity normalizes alternate spellings of the same endpoint before sending credentials.
// Separate hostnames alone cannot establish independent custody.
func EndpointIdentity(raw string) (string, error) {
	u, err := httputil.ParseDestination(raw)
	if err != nil || u.Path != "" {
		return "", errors.New("expected a bare S3 endpoint")
	}
	host := u.Hostname()
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.IsLoopback() {
			host = "localhost"
		} else {
			host = ip.Unmap().String()
		}
	} else {
		dnsName, err := idna.Lookup.ToASCII(host)
		if err != nil {
			return "", err
		}
		host = strings.TrimSuffix(dnsName, ".")
	}
	return u.Scheme + "://" + net.JoinHostPort(host, u.Port()), nil
}
