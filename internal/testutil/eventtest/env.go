//go:build integration

// Package eventtest shares remote infrastructure setup across integration suites.
// It only connects to configured infrastructure and never starts local services.
package eventtest

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func required(t *testing.T, key string) string {
	t.Helper()
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		t.Fatalf("%s is required; refusing to fallback or skip", key)
	}
	return value
}

func optional(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func certFile(t *testing.T, key, directory, name string) string {
	t.Helper()
	path := strings.TrimSpace(os.Getenv(key))
	if path == "" && directory != "" {
		path = filepath.Join(directory, name)
	}
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		t.Fatalf("%s requires a readable certificate/credential file", key)
	}
	return path
}

func requireRemote(t *testing.T, host string) {
	t.Helper()
	ip := net.ParseIP(host)
	if strings.EqualFold(host, "localhost") || (ip != nil && (ip.IsLoopback() || ip.IsUnspecified())) {
		t.Fatal("integration tests require a remote infrastructure host")
	}
}
