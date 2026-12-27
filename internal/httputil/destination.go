package httputil

import (
	"errors"
	"net/url"
	"strconv"
	"strings"
)

// ParseDestination canonicalizes a server binding without changing an optional
// case-sensitive path. Callers enforce their own path and transport policies.
func ParseDestination(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || strings.HasSuffix(u.Host, ":") ||
		(u.Scheme != "http" && u.Scheme != "https") || u.User != nil ||
		u.ForceQuery || u.RawQuery != "" || strings.Contains(raw, "#") {
		return nil, errors.New("invalid destination URL")
	}
	u.Host = strings.ToLower(u.Host)
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, errors.New("invalid destination port")
		}
		u.Host = strings.TrimSuffix(u.Host, ":"+port)
		defaultPort := u.Scheme == "https" && n == 443 || u.Scheme == "http" && n == 80
		if !defaultPort {
			u.Host += ":" + strconv.FormatUint(n, 10)
		}
	}
	return u, nil
}
