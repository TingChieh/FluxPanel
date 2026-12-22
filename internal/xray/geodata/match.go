package geodata

import (
	"net/netip"
	"regexp"
	"strings"
)

// Match reports which targets a category covers, the way the core's router would.
// It streams the rules past the targets, so no category stays in memory.
func (s *Store) Match(name, code string, targets []string) (map[string]struct{}, error) {
	idx, err := s.index(name)
	if err != nil {
		return nil, err
	}
	spans := idx.spans[strings.ToLower(code)]
	if len(spans) == 0 {
		return nil, ErrUnknownCategory
	}
	s.scan.Lock()
	defer s.scan.Unlock()
	records, err := readSpans(s.dir, name, spans)
	if err != nil {
		return nil, err
	}
	if idx.kind == KindIP {
		return matchIPs(records, targets)
	}
	return matchDomains(records, targets)
}

func matchDomains(records [][]byte, targets []string) (map[string]struct{}, error) {
	hits := make(map[string]struct{})
	exact := make(map[string][]string)
	parents := make(map[string][]string)
	for _, target := range targets {
		host := strings.ToLower(target)
		if _, err := netip.ParseAddr(host); err == nil || host == "" {
			continue
		}
		exact[host] = append(exact[host], target)
		for parent, more := host, true; more; _, parent, more = strings.Cut(parent, ".") {
			parents[parent] = append(parents[parent], target)
		}
	}
	add := func(matched []string) {
		for _, target := range matched {
			hits[target] = struct{}{}
		}
	}
	err := eachPayload(records, func(payload []byte) error {
		raw, _, err := domainValue(payload)
		if err != nil || len(raw) == 0 {
			return err
		}
		switch domainKind(payload) {
		case "domain":
			add(parents[strings.ToLower(string(raw))])
		case "full":
			add(exact[strings.ToLower(string(raw))])
		case "keyword":
			keyword := strings.ToLower(string(raw))
			for host, matched := range exact {
				if strings.Contains(host, keyword) {
					add(matched)
				}
			}
		case "regexp":
			// The core refuses to start on a bad pattern; here it only matches nothing.
			pattern, err := regexp.Compile(string(raw))
			if err != nil {
				return nil
			}
			for host, matched := range exact {
				if pattern.MatchString(host) {
					add(matched)
				}
			}
		}
		return nil
	})
	return hits, err
}

func matchIPs(records [][]byte, targets []string) (map[string]struct{}, error) {
	prefixes := make(map[netip.Prefix]struct{})
	lengths := make(map[int]struct{})
	err := eachPayload(records, func(payload []byte) error {
		prefix, ok, err := cidrPrefix(payload)
		if err != nil || !ok {
			return err
		}
		prefixes[prefix.Masked()] = struct{}{}
		lengths[prefix.Bits()] = struct{}{}
		return nil
	})
	if err != nil {
		return nil, err
	}
	hits := make(map[string]struct{})
	for _, target := range targets {
		addr, err := netip.ParseAddr(target)
		if err != nil {
			continue
		}
		addr = addr.Unmap()
		for length := range lengths {
			prefix, err := addr.Prefix(length)
			if err != nil {
				continue
			}
			if _, ok := prefixes[prefix]; ok {
				hits[target] = struct{}{}
				break
			}
		}
	}
	return hits, nil
}

func eachPayload(records [][]byte, visit func(payload []byte) error) error {
	for _, record := range records {
		if _, err := walkEntry(record, visit); err != nil {
			return err
		}
	}
	return nil
}
