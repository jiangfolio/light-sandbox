package sandbox

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/jiangbyte/light-sandbox/pkg/sandbox/linux"
)

const (
	// maxWorkspaceFiles 单次复制工作区文件的防御上限，避免超大树拖垮节点。
	maxWorkspaceFiles = 10000
	// maxWorkspaceBytes 单次复制工作区文件总字节上限（512 MiB）。
	maxWorkspaceBytes = 512 << 20
)

// copyFilesInto 将 NFS 工作区目录树复制进沙箱 workdir，逐项做路径穿越防护与规模上限。
func copyFilesInto(workDir, srcDir string) error {
	// 1. 遍历目录收集普通文件；软链/设备等一律跳过，避免逃逸
	var paths []string
	err := filepath.WalkDir(srcDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("读取工作区文件失败: %w", err)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		paths = append(paths, path)
		return nil
	})
	if err != nil {
		return err
	}
	sort.Strings(paths)
	if len(paths) > maxWorkspaceFiles {
		return fmt.Errorf("工作区文件过多，最多 %d 个", maxWorkspaceFiles)
	}

	// 2. 逐个复制：目标路径必须落在 workdir 内，累计大小超限即拒绝
	var total int64
	for _, src := range paths {
		rel, err := filepath.Rel(srcDir, src)
		if err != nil {
			return fmt.Errorf("非法工作区路径")
		}
		dst, err := linux.SafeJoin(workDir, rel)
		if err != nil {
			return fmt.Errorf("非法工作区路径: %s", filepath.ToSlash(rel))
		}
		st, err := os.Stat(src)
		if err != nil {
			return fmt.Errorf("读取工作区文件失败")
		}
		total += st.Size()
		if total > maxWorkspaceBytes {
			return fmt.Errorf("工作区文件总大小超限（%d MiB）", maxWorkspaceBytes>>20)
		}
		if err := copyFile(src, dst); err != nil {
			return fmt.Errorf("复制工作区文件失败: %s", filepath.ToSlash(rel))
		}
	}
	return nil
}
