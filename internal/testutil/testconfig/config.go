//go:build integration

// Package testconfig loads tester-owned configuration without depending on external tooling.
package testconfig

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Load reads conf/test.json at the module root, or the file selected by TEST_CONFIG.
// It returns the configuration directory so certificate paths are independent of package cwd.
func Load(t *testing.T, target any) string {
	t.Helper()
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(root)
		if parent == root {
			t.Fatal("cannot locate module root")
		}
		root = parent
	}
	configured := strings.TrimSpace(os.Getenv("TEST_CONFIG"))
	path := configured
	if path == "" {
		path = "conf/test.json"
	}
	path = Path(root, path)
	file, err := os.Open(path)
	if os.IsNotExist(err) && configured == "" {
		t.Skip("integration configuration not provided: conf/test.json; see test.md")
	}
	if err != nil {
		t.Fatalf("open test configuration: %v", err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		t.Fatalf("invalid test configuration: %v", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		t.Fatal("test configuration must contain one JSON object")
	}
	return filepath.Dir(path)
}

// Path 将非空相对路径拼接到指定目录下，绝对路径保持不变。
func Path(directory, path string) string {
	if path == "" || filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(directory, path)
}

// File 解析 TLS 文件路径，并检查配置项非空且目标文件存在。
func File(t *testing.T, directory, field, path string) string {
	t.Helper()
	if strings.TrimSpace(path) == "" {
		t.Fatalf("%s is required when TLS is configured; see test.md", field)
	}
	path = Path(directory, path)
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		t.Fatalf("%s must reference a readable file; see test.md", field)
	}
	return path
}
