package core

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// hello's methods name every method Handle answers, and no other, so Companion
// can tell what this build can do before it asks.
func TestHelloNamesEveryMethod(t *testing.T) {
	src, err := os.ReadFile("service.go")
	if err != nil {
		t.Fatal(err)
	}
	body := string(src)
	from := strings.Index(body, "func (s *Service) Handle(")
	end := strings.Index(body[from:], "\n}\n")
	var cases []string
	for _, m := range regexp.MustCompile(`case "([a-zA-Z.]+)":`).FindAllStringSubmatch(body[from:from+end], -1) {
		cases = append(cases, m[1])
	}
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	var named []string
	for _, m := range h.ok("hello", nil)["methods"].([]any) {
		named = append(named, m.(string))
	}
	slices.Sort(cases)
	slices.Sort(named)
	if !slices.Equal(cases, named) {
		t.Errorf("hello names %v, Handle answers %v", named, cases)
	}
}
