package sandbox

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCompileCacheKeyStable(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.c"), []byte("int main(){return 0;}"), 0o644); err != nil {
		t.Fatal(err)
	}
	build := []Step{{Name: "compile", Command: []string{"gcc", "-O2", "main.c", "-o", "main"}}}
	k1, err := CompileCacheKey("c", build, dir)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := CompileCacheKey("c", build, dir)
	if err != nil {
		t.Fatal(err)
	}
	if k1 == "" || k1 != k2 {
		t.Fatalf("key unstable %s %s", k1, k2)
	}

	dir2 := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir2, "main.c"), []byte("int main(){return 1;}"), 0o644); err != nil {
		t.Fatal(err)
	}
	k3, err := CompileCacheKey("c", build, dir2)
	if err != nil {
		t.Fatal(err)
	}
	if k3 == k1 {
		t.Fatal("不同源码应不同 key")
	}
}

func TestCompileCachePutGet(t *testing.T) {
	root := t.TempDir()
	cache, err := NewCompileCache(CompileCacheConfig{
		Enabled: true, Dir: filepath.Join(root, "cache"), TTL: time.Hour, MaxEntries: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(root, "work")
	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(work, "main")
	if err := os.WriteFile(bin, []byte("ELF-fake"), 0o755); err != nil {
		t.Fatal(err)
	}
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "main.c"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	key, err := CompileCacheKey("c", []Step{{Command: []string{"gcc"}}}, srcDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Put(key, "c", work, []string{"main"}); err != nil {
		t.Fatal(err)
	}
	work2 := filepath.Join(root, "work2")
	if err := os.MkdirAll(work2, 0o755); err != nil {
		t.Fatal(err)
	}
	if !cache.Get(key, work2) {
		t.Fatal("should hit")
	}
	got, err := os.ReadFile(filepath.Join(work2, "main"))
	if err != nil || string(got) != "ELF-fake" {
		t.Fatalf("restore failed: %v %q", err, got)
	}
	hits, misses := cache.Stats()
	if hits != 1 || misses != 0 {
		t.Fatalf("stats hits=%d misses=%d", hits, misses)
	}
}

func TestCompileCacheTTLExpire(t *testing.T) {
	root := t.TempDir()
	cache, err := NewCompileCache(CompileCacheConfig{
		Enabled: true, Dir: filepath.Join(root, "cache"), TTL: time.Millisecond, MaxEntries: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(root, "work")
	_ = os.MkdirAll(work, 0o755)
	_ = os.WriteFile(filepath.Join(work, "main"), []byte("x"), 0o755)
	key := "abc"
	if err := cache.Put(key, "c", work, []string{"main"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	work2 := filepath.Join(root, "work2")
	_ = os.MkdirAll(work2, 0o755)
	if cache.Get(key, work2) {
		t.Fatal("expired should miss")
	}
}
