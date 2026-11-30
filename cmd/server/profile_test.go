package main

import (
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestProfilesCaptureAndPreserveExistingFiles(t *testing.T) {
	dir := t.TempDir()
	cpu, heap := filepath.Join(dir, "cpu.prof"), filepath.Join(dir, "heap.prof")
	finish, err := startProfiles(cpu, heap)
	if err != nil {
		t.Fatal(err)
	}
	if err := finish(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{cpu, heap} {
		file, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		profile, err := gzip.NewReader(file)
		if err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		size, err := io.Copy(io.Discard, profile)
		_ = profile.Close()
		_ = file.Close()
		if err != nil || size == 0 {
			t.Fatalf("profile %s: size %d, error %v", path, size, err)
		}
	}
	if _, err := startProfiles(cpu, ""); err == nil {
		t.Fatal("starting another CPU profile overwrote an existing file")
	}
	unused := filepath.Join(dir, "unused.prof")
	if _, err := startProfiles(unused, heap); err == nil {
		t.Fatal("starting with an existing heap profile succeeded")
	}
	if _, err := os.Stat(unused); !os.IsNotExist(err) {
		t.Fatalf("failed profile start left a CPU profile: %v", err)
	}
}
