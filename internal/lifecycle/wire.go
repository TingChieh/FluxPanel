package lifecycle

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

var (
	ErrInvalid    = errors.New("invalid lifecycle v1 message")
	ErrTooLarge   = errors.New("lifecycle message exceeds limit")
	ErrDisabled   = errors.New("lifecycle issuance disabled")
	ErrRefused    = errors.New("lifecycle peer refused the request")
	ErrConflict   = errors.New("stale or conflicting lifecycle message")
	digestPattern = regexp.MustCompile("^[a-f0-9]{64}$")
)

func ValidID(s string) bool {
	return s != "" && len(s) <= 256 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\r\n\x00")
}

func validScalar(rule, s string) bool {
	switch rule {
	case "id":
		return ValidID(s)
	case "text", "":
		return true
	case "cap":
		return s == Capability
	case "digest":
		return digestPattern.MatchString(s)
	case "positive", "uint", "offset":
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != s {
			return false
		}
		if rule == "offset" {
			return n >= -2000 && n <= 2000
		}
		return n > 0 || rule == "uint" && n == 0
	}
	return false
}

// Numeric fields have already passed the canonical decimal and range checks.
func number(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }

type Message interface{ validate() bool }

// Check exact keys before encoding/json can fold names or discard duplicates.
// Decode into a new value so a retry cannot inherit omitted fields.
func Decode(raw []byte, dst Message) error {
	if len(raw) >= MaxBody {
		return ErrTooLarge
	}
	switch dst.(type) {
	case *LifecycleLease, *LifecycleSnapshot, *LifecycleReceipts:
		if len(raw) > MaxPage {
			return ErrTooLarge
		}
	}
	return decodeStrict(raw, dst)
}

func DecodeTransfer(raw []byte, dst *LifecycleApply) error {
	if len(raw) > MaxTransfer {
		return ErrTooLarge
	}
	return decodeStrict(raw, dst)
}

func decodeStrict(raw []byte, dst Message) error {
	v := reflect.ValueOf(dst)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return ErrInvalid
	}
	t := v.Elem().Type()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if !utf8.Valid(raw) || !checkValue(dec, t, "", 0) {
		return ErrInvalid
	}
	if _, err := dec.Token(); err != io.EOF {
		return ErrInvalid
	}
	next := reflect.New(t).Interface().(Message)
	if err := json.Unmarshal(raw, next); err != nil || !next.validate() {
		return ErrInvalid
	}
	v.Elem().Set(reflect.ValueOf(next).Elem())
	return nil
}

func checkValue(dec *json.Decoder, t reflect.Type, rule string, depth int) bool {
	if depth > 64 {
		return false
	}
	tok, err := dec.Token()
	if err != nil {
		return false
	}
	if t != nil && t.Kind() == reflect.Pointer {
		if tok == nil {
			return true
		}
		t = t.Elem()
	}
	if t != nil {
		switch t.Kind() {
		case reflect.Struct:
			if tok != json.Delim('{') {
				return false
			}
		case reflect.Slice:
			if tok != json.Delim('[') {
				return false
			}
		case reflect.String:
			s, ok := tok.(string)
			return ok && validScalar(rule, s)
		case reflect.Int:
			n, ok := tok.(json.Number)
			return ok && (rule != "version" || n == "1")
		case reflect.Bool:
			_, ok := tok.(bool)
			return ok
		default:
			return false
		}
	}
	switch tok {
	case json.Delim('{'):
		fields := map[string]reflect.StructField{}
		required := 0
		if t != nil {
			for _, f := range reflect.VisibleFields(t) {
				if f.Anonymous {
					continue
				}
				name, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
				fields[name] = f
				if opts != "omitempty" {
					required++
				}
			}
		}
		seen := map[string]bool{}
		for dec.More() {
			key, err := dec.Token()
			name, ok := key.(string)
			folded := strings.ToLower(name)
			if err != nil || !ok || seen[folded] {
				return false
			}
			seen[folded] = true
			f, known := fields[name]
			if t != nil && !known {
				return false
			}
			if known && !strings.HasSuffix(f.Tag.Get("json"), ",omitempty") {
				required--
			}
			if !checkValue(dec, f.Type, f.Tag.Get("wire"), depth+1) {
				return false
			}
		}
		if required != 0 {
			return false
		}
	case json.Delim('['):
		var elem reflect.Type
		limit := MaxBody
		if t != nil {
			elem = t.Elem()
			// Reject oversized lists before allocating the typed slice.
			switch elem {
			case reflect.TypeFor[LifecycleHour]():
				limit = 256
			case reflect.TypeFor[LifecycleRemoval]():
				limit = 1024
			case reflect.TypeFor[LifecycleApplied](), reflect.TypeFor[LifecycleReceipt](), reflect.TypeFor[LifecycleStatus](), reflect.TypeFor[LifecycleUsage](), reflect.TypeFor[LifecycleFinalAck]():
				limit = MaxEntries
			case reflect.TypeFor[int]():
				limit = 16
			}
		}
		for dec.More() {
			if limit == 0 {
				return false
			}
			limit--
			if !checkValue(dec, elem, "", depth+1) {
				return false
			}
		}
	default:
		return true
	}
	_, err = dec.Token()
	return err == nil
}

func canonicalObject(raw string) (string, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	if !checkValue(dec, nil, "", 0) {
		return "", ErrInvalid
	}
	dec = json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var data map[string]any
	if err := dec.Decode(&data); err != nil || data == nil {
		return "", ErrInvalid
	}
	if _, err := dec.Token(); err != io.EOF {
		return "", ErrInvalid
	}
	b, err := json.Marshal(data)
	return string(b), err
}

func (p LifecyclePeer) validate() bool   { return p.AuthorityID != p.TargetID }
func (e LifecycleEnroll) validate() bool { return e.AuthorityID != e.TargetID }
func (e LifecycleEnrollment) validate() bool {
	return e.LifecyclePeer.validate() && number(e.ReplyMS) >= number(e.ReceiveMS)
}

func (g LifecycleGrant) valid() bool {
	d := number(g.UntilMS) - number(g.IssuedMS)
	return d > 0 && d <= 30000 && number(g.OffsetMinMS) <= number(g.OffsetMaxMS)
}

func (l LifecycleLease) validate() bool {
	seen := map[string]bool{}
	for _, g := range l.Grants {
		if seen[g.ClientID] || !g.valid() {
			return false
		}
		seen[g.ClientID] = true
	}
	return l.LifecyclePeer.validate() && len(seen) > 0 && len(seen) <= MaxEntries
}

func (c LifecycleConflict) validate() bool { return c.LifecyclePeer.validate() }

func (p LifecyclePeer) Match(other LifecyclePeer) error {
	if p != other {
		return fmt.Errorf("%w: peer tuple", ErrConflict)
	}
	return nil
}
