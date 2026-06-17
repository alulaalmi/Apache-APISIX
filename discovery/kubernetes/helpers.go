package kubernetes

import (
	"crypto/tls"
	"os"
)

// osReadFile wraps os.ReadFile for testability.
var osReadFile = func(path string) ([]byte, error) {
	return os.ReadFile(path)
}

// tlsConfig creates a *tls.Config with optional InsecureSkipVerify.
// We wrap it since crypto/tls needs to be imported directly.
func tlsConfigFromOptions(insecureSkipVerify bool) *tls.Config {
	return &tls.Config{
		InsecureSkipVerify: insecureSkipVerify,
	}
}
