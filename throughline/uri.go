package throughline

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
)

const (
	localPrefix     = "mem://"
	qualifiedPrefix = "mem://@"
)

// QualifyURI turns a host's local URI into the host-qualified form other
// hosts see: mem://user/x/y under label "laptop" becomes mem://@laptop/user/x/y.
// The server chooses the label: the hostname for the most recently seen host
// with that name, hostname~<first 8 of host_id> for older ones.
func QualifyURI(label, localURI string) (string, error) {
	if err := validLabel(label); err != nil {
		return "", err
	}
	if err := validLocalURI(localURI); err != nil {
		return "", err
	}
	return qualifiedPrefix + label + "/" + strings.TrimPrefix(localURI, localPrefix), nil
}

// ParseQualifiedURI splits a host-qualified URI into its host label and the
// local URI on that host. A local URI is an error, so callers can use it to
// tell the two apart.
func ParseQualifiedURI(uri string) (label, localURI string, err error) {
	rest, ok := strings.CutPrefix(uri, qualifiedPrefix)
	if !ok {
		return "", "", fmt.Errorf("uri %q is not host-qualified", uri)
	}
	label, path, ok := strings.Cut(rest, "/")
	if !ok {
		return "", "", fmt.Errorf("uri %q has no path after the host", uri)
	}
	if err := validLabel(label); err != nil {
		return "", "", err
	}
	localURI = localPrefix + path
	if err := validLocalURI(localURI); err != nil {
		return "", "", err
	}
	return label, localURI, nil
}

// IsQualifiedURI reports whether uri names a memory on another host.
func IsQualifiedURI(uri string) bool {
	return strings.HasPrefix(uri, qualifiedPrefix)
}

// validLocalURI checks the shape a host's own URI must have: mem:// followed
// by a non-empty path that does not start with "@" and holds no whitespace or
// control characters. Slug rules beyond that are continuity's, not the wire's.
func validLocalURI(uri string) error {
	path, ok := strings.CutPrefix(uri, localPrefix)
	if !ok || path == "" || strings.HasPrefix(path, "@") || strings.HasPrefix(path, "/") {
		return fmt.Errorf("invalid local uri %q", uri)
	}
	for _, r := range path {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("invalid local uri %q", uri)
		}
	}
	return nil
}

var hostnamePattern = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$`)

func validHostname(hostname string) error {
	if !hostnamePattern.MatchString(hostname) {
		return fmt.Errorf("invalid hostname %q", hostname)
	}
	return nil
}

// validLabel accepts a hostname, optionally followed by "~" and eight
// lowercase hex characters from the host_id.
func validLabel(label string) error {
	hostname, suffix, qualified := strings.Cut(label, "~")
	if err := validHostname(hostname); err != nil {
		return fmt.Errorf("invalid host label %q", label)
	}
	if qualified && !hostIDPrefixPattern.MatchString(suffix) {
		return fmt.Errorf("invalid host label %q", label)
	}
	return nil
}

var (
	uuidPattern         = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	hostIDPrefixPattern = regexp.MustCompile(`^[0-9a-f]{8}$`)
	hashPattern         = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// ValidSessionID reports whether id is a canonical lowercase UUID. A session
// id names a file on both sides, so it is checked before any filesystem
// access; requiring lowercase keeps one session from having two names on a
// case-insensitive filesystem.
func ValidSessionID(id string) bool {
	return uuidPattern.MatchString(id)
}
