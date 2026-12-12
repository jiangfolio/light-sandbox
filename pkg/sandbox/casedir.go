package sandbox

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/jiangbyte/light-sandbox/pkg/sandbox/linux"
)

var numericInName = regexp.MustCompile(`^(\d+)\.in$`)

type caseInfoFile struct {
	Cases []struct {
		ID    string `json:"id"`
		Input string `json:"input"`
	} `json:"cases"`
}

// resolveCases 解析测点：有 test_case_dir 则扫目录；否则单次空输入运行。
func (e *Engine) resolveCases(req *RunRequest) ([]resolvedCase, error) {
	if req == nil {
		return nil, fmt.Errorf("空请求")
	}
	dir := strings.TrimSpace(req.TestCaseDir)
	if dir == "" {
		return []resolvedCase{{ID: "1"}}, nil
	}
	root := e.cfg.TestCaseRoot
	if root == "" {
		return nil, fmt.Errorf("未配置 TestCaseRoot，无法使用 test_case_dir")
	}
	absDir, err := linux.SafeJoin(root, dir)
	if err != nil {
		return nil, fmt.Errorf("非法 test_case_dir")
	}
	st, err := os.Stat(absDir)
	if err != nil || !st.IsDir() {
		return nil, fmt.Errorf("测点目录不存在: %s", dir)
	}
	cases, err := discoverCaseDir(absDir)
	if err != nil {
		return nil, err
	}
	max := e.cfg.MaxTestCases
	if max <= 0 {
		max = DefaultMaxTestCases
	}
	if len(cases) > max {
		return nil, fmt.Errorf("测试点过多，最多 %d 个", max)
	}
	if len(cases) == 0 {
		return nil, fmt.Errorf("测点目录无可用输入: %s", dir)
	}
	return cases, nil
}

// discoverCaseDir 优先读 info.json；否则按数字 *.in 与其余 *.in 排序发现。
func discoverCaseDir(absDir string) ([]resolvedCase, error) {
	infoPath := filepath.Join(absDir, "info.json")
	if raw, err := os.ReadFile(infoPath); err == nil {
		var info caseInfoFile
		if err := json.Unmarshal(raw, &info); err != nil {
			return nil, fmt.Errorf("info.json 无效: %w", err)
		}
		if len(info.Cases) == 0 {
			return nil, fmt.Errorf("info.json 无 cases")
		}
		out := make([]resolvedCase, 0, len(info.Cases))
		for i, c := range info.Cases {
			id := strings.TrimSpace(c.ID)
			if id == "" {
				id = fmt.Sprintf("%d", i+1)
			}
			inName := strings.TrimSpace(c.Input)
			if inName == "" {
				return nil, fmt.Errorf("info.json cases[%d] 缺少 input", i)
			}
			full, err := linux.SafeJoin(absDir, inName)
			if err != nil {
				return nil, fmt.Errorf("info.json 非法 input: %s", inName)
			}
			if st, err := os.Stat(full); err != nil || st.IsDir() {
				return nil, fmt.Errorf("测点输入不存在: %s", inName)
			}
			out = append(out, resolvedCase{ID: id, StdinPath: full})
		}
		return out, nil
	}

	entries, err := os.ReadDir(absDir)
	if err != nil {
		return nil, fmt.Errorf("读取测点目录失败")
	}
	type item struct {
		id   string
		name string
		num  int
		hasN bool
	}
	var items []item
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !strings.HasSuffix(name, ".in") {
			continue
		}
		it := item{name: name, id: strings.TrimSuffix(name, ".in")}
		if m := numericInName.FindStringSubmatch(name); m != nil {
			n, _ := strconv.Atoi(m[1])
			it.num, it.hasN = n, true
		}
		items = append(items, it)
	}
	sort.SliceStable(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if a.hasN && b.hasN {
			if a.num != b.num {
				return a.num < b.num
			}
			return a.name < b.name
		}
		if a.hasN != b.hasN {
			return a.hasN
		}
		return a.name < b.name
	})
	out := make([]resolvedCase, 0, len(items))
	for _, it := range items {
		full := filepath.Join(absDir, it.name)
		out = append(out, resolvedCase{ID: it.id, StdinPath: full})
	}
	return out, nil
}
