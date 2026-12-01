//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"errors"
	"strings"

	fibhttp "github.com/lesismal/fib/http"
)

// ifList is one parenthesised list of an If header (RFC 4918, 10.4), with
// the resource tag it came under, empty for an untagged list.
type ifList struct {
	resource   string
	conditions []ifCondition
}

// ifCondition is a state token or an entity tag, possibly negated.
type ifCondition struct {
	not   bool
	token string
	etag  string
}

var errBadIf = errors.New("webdav: malformed If header")

// parseIf parses an If header's value.
func parseIf(s string) ([]ifList, error) {
	var (
		lists    []ifList
		resource string
		tagged   bool
		seen     bool
	)
	for {
		s = strings.TrimLeft(s, " \t")
		if s == "" {
			break
		}
		switch s[0] {
		case '<':
			if seen && !tagged {
				return nil, errBadIf
			}
			end := strings.IndexByte(s, '>')
			if end < 0 {
				return nil, errBadIf
			}
			resource, tagged, seen = s[1:end], true, true
			s = s[end+1:]
			// A resource tag is followed by at least one list.
			if t := strings.TrimLeft(s, " \t"); t == "" || t[0] != '(' {
				return nil, errBadIf
			}
		case '(':
			seen = true
			list, rest, err := parseIfList(s[1:])
			if err != nil {
				return nil, err
			}
			list.resource = resource
			lists = append(lists, list)
			s = rest
		default:
			return nil, errBadIf
		}
	}
	if len(lists) == 0 {
		return nil, errBadIf
	}
	return lists, nil
}

// parseIfList parses the conditions of a list up to its ')'.
func parseIfList(s string) (ifList, string, error) {
	var list ifList
	not := false
	for {
		s = strings.TrimLeft(s, " \t")
		if s == "" {
			return list, "", errBadIf
		}
		switch {
		case s[0] == ')':
			if len(list.conditions) == 0 || not {
				return list, "", errBadIf
			}
			return list, s[1:], nil
		case len(s) >= 3 && strings.EqualFold(s[:3], "not"):
			if not {
				return list, "", errBadIf
			}
			not = true
			s = s[3:]
		case s[0] == '<':
			end := strings.IndexByte(s, '>')
			if end < 0 {
				return list, "", errBadIf
			}
			list.conditions = append(list.conditions, ifCondition{not: not, token: s[1:end]})
			not = false
			s = s[end+1:]
		case s[0] == '[':
			end := strings.IndexByte(s, ']')
			if end < 0 {
				return list, "", errBadIf
			}
			list.conditions = append(list.conditions, ifCondition{not: not, etag: s[1:end]})
			not = false
			s = s[end+1:]
		default:
			return list, "", errBadIf
		}
	}
}

// ifTestsETag reports whether the request's If header may test an entity
// tag, which evaluating it looks up on the FileSystem: one with a [.
func ifTestsETag(c *fibhttp.Context) bool {
	return strings.Contains(c.Request.Header.Get("If"), "[")
}
