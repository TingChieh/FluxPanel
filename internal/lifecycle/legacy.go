package lifecycle

import (
	"bytes"
	"encoding/json"
	"net/url"
	"strings"
)

func HasReservedForm(values url.Values) bool {
	for key, vs := range values {
		if reservedLifecycleKey(key) {
			return true
		}
		for _, s := range vs {
			if encodedLifecycleKey(key) && lifecycleJSON([]byte(s), 0) {
				return true
			}
		}
	}
	return false
}

func encodedLifecycleKey(s string) bool {
	switch strings.ToLower(s) {
	case "settings", "data", "clients", "client", "inbound":
		return true
	}
	return false
}

func reservedLifecycleKey(key string) bool {
	switch strings.ToLower(key) {
	case "lifecycle", "epoch", "targetid", "clientid", "owner", "policy", "generation", "sourceid", "quotabytes",
		"authorityid", "authorityepoch", "contractid", "memberrevision", "membership", "commandid", "expectedrevision",
		"expectedmemberrevision", "expectedcontractrevision", "stops", "activationperiod", "activationversion",
		"initialleases", "leaseseq", "enableepoch", "bootid", "spent", "armed", "window", "period", "revision",
		"delayedms", "endms", "streamid", "grants", "receipts":
		return true
	}
	return false
}

func HasReservedJSON(raw []byte) bool { return lifecycleJSON(raw, 0) }

func lifecycleJSON(raw []byte, depth int) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || (raw[0] != '{' && raw[0] != '[') {
		return false
	}
	if depth > 32 {
		return true
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var failed bool
	var scan func(string, int) bool
	scan = func(key string, d int) bool {
		if d > 64 {
			return true
		}
		tok, err := dec.Token()
		if err != nil {
			failed = true
			return false
		}
		switch tok {
		case json.Delim('{'):
			for !failed && dec.More() {
				k, err := dec.Token()
				if err != nil {
					failed = true
					return false
				}
				name, _ := k.(string)
				if reservedLifecycleKey(name) || scan(name, d+1) {
					return true
				}
			}
			if _, err = dec.Token(); err != nil {
				failed = true
			}
		case json.Delim('['):
			for !failed && dec.More() {
				if scan(key, d+1) {
					return true
				}
			}
			if _, err = dec.Token(); err != nil {
				failed = true
			}
		default:
			if s, ok := tok.(string); ok && encodedLifecycleKey(key) {
				return lifecycleJSON([]byte(s), depth+1)
			}
		}
		return false
	}
	return scan("", 0)
}
