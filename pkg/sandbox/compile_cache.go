package sandbox

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// CompileCacheConfig 编译产物缓存配置。
type CompileCacheConfig struct {
	Enabled    bool
	Dir        string
	TTL        time.Duration
	MaxEntries int
}

const (
	defaultCompileCacheTTL = 7 * 24 * time.Hour
	defaultCompileCacheMax = 1024
	compileCacheMetaName   = "meta.json"
	compileCacheArtDir     = "artifacts"
)

// CompileCache 磁盘编译缓存：按源码与编译命令哈希复用产物。
type CompileCache struct {
	cfg    CompileCacheConfig
	mu     sync.Mutex
	hits   atomic.Int64
	misses atomic.Int64
}

type compileCacheMeta struct {
	CreatedAt int64    `json:"created_at"`
	Language  string   `json:"language"`
	Artifacts []string `json:"artifacts"`
}

// NewCompileCache 创建缓存；Enabled=false 或 Dir 空时返回可用的空操作实例。
func NewCompileCache(cfg CompileCacheConfig) (*CompileCache, error) {
	if cfg.TTL <= 0 {
		cfg.TTL = defaultCompileCacheTTL
	}
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = defaultCompileCacheMax
	}
	c := &CompileCache{cfg: cfg}
	if !cfg.Enabled || cfg.Dir == "" {
		c.cfg.Enabled = false
		return c, nil
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	go c.gcLoop()
	return c, nil
}

func (c *CompileCache) Enabled() bool {
	return c != nil && c.cfg.Enabled
}

func (c *CompileCache) Stats() (hits, misses int64) {
	if c == nil {
		return 0, 0
	}
	return c.hits.Load(), c.misses.Load()
}

// CompileCacheKey 根据语言、编译步与工作区目录生成稳定缓存键。
func CompileCacheKey(lang string, build []Step, srcDir string) (string, error) {
	h := sha256.New()
	_, _ = io.WriteString(h, "v1\n")
	_, _ = io.WriteString(h, strings.ToLower(strings.TrimSpace(lang))+"\n")
	for _, s := range build {
		_, _ = io.WriteString(h, "cmd:"+strings.Join(s.Command, "\x00")+"\n")
		envs := append([]string{}, s.Env...)
		sort.Strings(envs)
		_, _ = io.WriteString(h, "env:"+strings.Join(envs, "\x00")+"\n")
	}
	if err := hashDirTree(h, srcDir); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// hashDirTree 按相对路径排序后，将目录下每个普通文件的内容哈希写入 h；空目录不参与。
func hashDirTree(h io.Writer, root string) error {
	if root == "" {
		return nil
	}
	var paths []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.Type().IsRegular() {
			return nil // 只对普通文件取哈希，跳过软链/设备等
		}
		paths = append(paths, path)
		return nil
	})
	if err != nil {
		return err
	}
	sort.Strings(paths)
	for _, path := range paths {
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		_, _ = io.WriteString(h, "file:"+filepath.ToSlash(rel)+"\n")
		sum := sha256.Sum256(data)
		_, _ = io.WriteString(h, hex.EncodeToString(sum[:])+"\n")
	}
	return nil
}

// Get 命中则把产物还原到 workDir，返回 true。
func (c *CompileCache) Get(key, workDir string) bool {
	if !c.Enabled() || key == "" || workDir == "" {
		return false
	}
	entry := filepath.Join(c.cfg.Dir, key)
	meta, err := c.readMeta(entry)
	if err != nil || meta == nil {
		c.misses.Add(1)
		return false
	}
	if time.Since(time.Unix(meta.CreatedAt, 0)) > c.cfg.TTL {
		_ = os.RemoveAll(entry)
		c.misses.Add(1)
		return false
	}
	artRoot := filepath.Join(entry, compileCacheArtDir)
	for _, rel := range meta.Artifacts {
		src := filepath.Join(artRoot, rel)
		dst, err := SafeJoin(workDir, rel)
		if err != nil {
			c.misses.Add(1)
			return false
		}
		if err := copyFile(src, dst); err != nil {
			c.misses.Add(1)
			return false
		}
	}
	c.hits.Add(1)
	return true
}

// Put 将 workDir 中的产物写入缓存。
func (c *CompileCache) Put(key, lang, workDir string, artifacts []string) error {
	if !c.Enabled() || key == "" || len(artifacts) == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. 容量满则先淘汰最旧条目
	if err := c.evictIfNeededLocked(); err != nil {
		return err
	}

	// 2. 写入临时目录后原子改名，避免半成品被读到
	entry := filepath.Join(c.cfg.Dir, key)
	suffix := key
	if len(suffix) > 8 {
		suffix = suffix[:8]
	}
	tmp := entry + ".tmp." + suffix
	_ = os.RemoveAll(tmp)
	artRoot := filepath.Join(tmp, compileCacheArtDir)
	if err := os.MkdirAll(artRoot, 0o755); err != nil {
		return err
	}
	saved := make([]string, 0, len(artifacts))
	for _, rel := range artifacts {
		src, err := SafeJoin(workDir, rel)
		if err != nil {
			_ = os.RemoveAll(tmp)
			return err
		}
		if _, err := os.Stat(src); err != nil {
			continue
		}
		dst := filepath.Join(artRoot, rel)
		if err := copyFile(src, dst); err != nil {
			_ = os.RemoveAll(tmp)
			return err
		}
		saved = append(saved, rel)
	}
	if len(saved) == 0 {
		_ = os.RemoveAll(tmp)
		return nil
	}
	meta := compileCacheMeta{
		CreatedAt: time.Now().Unix(),
		Language:  lang,
		Artifacts: saved,
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	if err := os.WriteFile(filepath.Join(tmp, compileCacheMetaName), raw, 0o644); err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	_ = os.RemoveAll(entry)
	if err := os.Rename(tmp, entry); err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	return nil
}

func (c *CompileCache) readMeta(entry string) (*compileCacheMeta, error) {
	raw, err := os.ReadFile(filepath.Join(entry, compileCacheMetaName))
	if err != nil {
		return nil, err
	}
	var meta compileCacheMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

func (c *CompileCache) evictIfNeededLocked() error {
	entries, err := os.ReadDir(c.cfg.Dir)
	if err != nil {
		return err
	}
	type item struct {
		name string
		at   int64
	}
	var live []item
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") || strings.Contains(e.Name(), ".tmp.") {
			continue
		}
		meta, err := c.readMeta(filepath.Join(c.cfg.Dir, e.Name()))
		if err != nil {
			_ = os.RemoveAll(filepath.Join(c.cfg.Dir, e.Name()))
			continue
		}
		if time.Since(time.Unix(meta.CreatedAt, 0)) > c.cfg.TTL {
			_ = os.RemoveAll(filepath.Join(c.cfg.Dir, e.Name()))
			continue
		}
		live = append(live, item{name: e.Name(), at: meta.CreatedAt})
	}
	if len(live) < c.cfg.MaxEntries {
		return nil
	}
	sort.Slice(live, func(i, j int) bool { return live[i].at < live[j].at })
	need := len(live) - c.cfg.MaxEntries + 1
	for i := 0; i < need && i < len(live); i++ {
		_ = os.RemoveAll(filepath.Join(c.cfg.Dir, live[i].name))
	}
	return nil
}

func (c *CompileCache) gcLoop() {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for range ticker.C {
		c.mu.Lock()
		_ = c.evictIfNeededLocked()
		c.mu.Unlock()
	}
}

func copyFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, info.Mode())
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}
