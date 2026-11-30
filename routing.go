package pulse

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"strconv"
	"strings"
)

// Keep the routing encoding byte-for-byte compatible with TableDescriptor::routing_key_bytes.
func routeLine(m *topology, line []byte) (destination, bool) {
	if m == nil {
		return destination{}, false
	}
	parts := ilpParts(strings.TrimSuffix(string(line), "\r"), ' ', true)
	if len(parts) != 3 {
		return destination{}, false
	}
	names := ilpParts(parts[0], ',', false)
	if len(names) == 0 {
		return destination{}, false
	}
	table, ok := m.Tables[unescape(names[0])]
	if !ok {
		return destination{}, false
	}
	key := append([]byte("SMTS-SHARD-1\x00"), table.ID...)
	key = binary.BigEndian.AppendUint32(key, uint32(len(table.Keys)))
	var fields []string
	for _, k := range table.Keys {
		name := *k[0]
		kind := "timestamp"
		if name != "timestamp" {
			kind = *k[1]
		}
		key = appendSized(key, []byte(name))
		val := parts[2]
		if kind != "timestamp" {
			pairs := names[1:]
			if kind != "tag" {
				if fields == nil {
					fields = ilpParts(parts[1], ',', true)
				}
				pairs = fields
			}
			found := false
			for _, p := range pairs {
				a := ilpParts(p, '=', kind != "tag")
				if len(a) == 2 && unescape(a[0]) == name {
					val = a[1]
					found = true
					break
				}
			}
			if !found {
				return destination{}, false
			}
		}
		var value []byte
		var typ byte
		switch kind {
		case "timestamp", "integer":
			if kind == "integer" {
				typ = 2
				if !strings.HasSuffix(val, "i") {
					return destination{}, false
				}
				val = val[:len(val)-1]
			}
			n, e := strconv.ParseInt(val, 10, 64)
			if e != nil {
				return destination{}, false
			}
			value = num(uint64(n))
		case "tag":
			typ = 1
			value = []byte(unescape(val))
		case "float":
			typ = 3
			f, e := strconv.ParseFloat(val, 64)
			if e != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return destination{}, false
			}
			if f == 0 {
				f = 0
			}
			value = num(math.Float64bits(f))
		case "boolean":
			typ = 4
			switch strings.ToLower(val) {
			case "true", "t":
				value = []byte{1}
			case "false", "f":
				value = []byte{0}
			default:
				return destination{}, false
			}
		case "string":
			typ = 5
			if len(val) < 2 || val[0] != '"' || val[len(val)-1] != '"' {
				return destination{}, false
			}
			value = []byte(unescape(val[1 : len(val)-1]))
		default:
			return destination{}, false
		}
		key = append(key, typ)
		key = appendSized(key, value)
	}
	hash := sha256.Sum256(key)
	return destination{table.identity(), int(binary.BigEndian.Uint64(hash[:8]) % uint64(m.Count))}, true
}
func appendSized(b, v []byte) []byte {
	return append(binary.BigEndian.AppendUint32(b, uint32(len(v))), v...)
}
func ilpParts(s string, delim byte, quoted bool) []string {
	if !strings.ContainsAny(s, "\\\"") {
		return strings.Split(s, string(delim))
	}
	var parts []string
	start := 0
	quote := false
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '\\':
			i++
			if i == len(s) {
				return nil
			}
		case quoted && s[i] == '"':
			quote = !quote
		case !quote && s[i] == delim:
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	if quote {
		return nil
	}
	return append(parts, s[start:])
}
func unescape(s string) string {
	if !strings.Contains(s, "\\") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
