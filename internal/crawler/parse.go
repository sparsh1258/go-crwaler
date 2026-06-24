package crawler

import (
	"net/url"
	"regexp"
)

// hrefRe matches href="..." / href='...' attributes. The crawler is
// intentionally dependency-free (standard library only), so links are pulled
// with a focused regex rather than a full HTML parser. It tolerates single or
// double quotes and arbitrary attribute spacing.
var hrefRe = regexp.MustCompile(`(?i)href\s*=\s*["']([^"'#\s][^"']*)["']`)

// extractLinks returns the set of absolute URLs referenced by hrefs in body,
// resolving relative links against base. Results are de-duplicated.
func extractLinks(base *url.URL, body string) []string {
	matches := hrefRe.FindAllStringSubmatch(body, -1)
	seen := make(map[string]bool, len(matches))
	links := make([]string, 0, len(matches))
	for _, m := range matches {
		ref, err := url.Parse(m[1])
		if err != nil {
			continue
		}
		abs := base.ResolveReference(ref)
		if abs.Scheme != "http" && abs.Scheme != "https" {
			continue
		}
		abs.Fragment = ""
		s := abs.String()
		if !seen[s] {
			seen[s] = true
			links = append(links, s)
		}
	}
	return links
}
