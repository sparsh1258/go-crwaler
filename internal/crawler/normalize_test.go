package crawler

import "testing"

func TestNormalize(t *testing.T) {
	cases := []struct{ in, want string }{
		{"https://go.dev", "https://go.dev/"},
		{"https://go.dev/", "https://go.dev/"},
		{"https://GO.dev/#top", "https://go.dev/"}, // host lowercased, fragment dropped
		{"https://go.dev:443/doc", "https://go.dev/doc"},
		{"http://go.dev:80/", "http://go.dev/"},
		{"https://go.dev/a#section", "https://go.dev/a"},
		{"https://go.dev/a/", "https://go.dev/a/"}, // trailing slash on non-root preserved
	}
	for _, c := range cases {
		if got := normalize(c.in); got != c.want {
			t.Errorf("normalize(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestNormalizeDedupsEquivalentForms(t *testing.T) {
	// All of these should collapse to the same canonical key.
	forms := []string{
		"https://Example.com",
		"https://example.com/",
		"https://example.com:443/",
		"https://example.com/#frag",
	}
	first := normalize(forms[0])
	for _, f := range forms[1:] {
		if got := normalize(f); got != first {
			t.Errorf("normalize(%q)=%q, expected to equal normalize(%q)=%q", f, got, forms[0], first)
		}
	}
}
