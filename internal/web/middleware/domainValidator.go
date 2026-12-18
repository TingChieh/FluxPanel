// Package middleware provides HTTP middleware functions for the 3x-ui web panel,
// including domain validation utilities.
package middleware

import (
	"net"
	"net/http"
	"net/netip"
	"strings"

	"github.com/gin-gonic/gin"
)

// DomainValidatorMiddleware returns a Gin middleware that validates the request domain.
// It extracts the host from the request, strips any port number, and compares it
// against the configured domain. Requests from unauthorized domains are rejected
// with HTTP 403 Forbidden status.
func DomainValidatorMiddleware(domain string) gin.HandlerFunc {
	domain = normalizeHost(domain)
	return func(c *gin.Context) {
		host := requestHostname(c.Request.Host)
		if host == "" || host != domain {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}

		c.Next()
	}
}

func requestHostname(authority string) string {
	if strings.HasPrefix(authority, "[") {
		// Browsers omit the default port but keep the brackets on an IPv6 literal.
		if strings.HasSuffix(authority, "]") {
			authority += ":0"
		}
		addr, err := netip.ParseAddrPort(authority)
		if err != nil || !addr.Addr().Is6() {
			return ""
		}
		return addr.Addr().String()
	}
	if strings.Contains(authority, ":") {
		host, _, err := net.SplitHostPort(authority)
		if err != nil {
			return ""
		}
		return normalizeHost(host)
	}
	return normalizeHost(authority)
}

// Host names are case-insensitive and may end with the root's dot (RFC 4343, 1034).
func normalizeHost(host string) string {
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if strings.Contains(host, ":") {
		if ip, err := netip.ParseAddr(host); err == nil {
			return ip.String()
		}
	}
	return host
}
