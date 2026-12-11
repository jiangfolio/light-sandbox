package logic

import (
	"github.com/jiangbyte/light-sandbox/pb"
	"github.com/jiangbyte/light-sandbox/pkg/sandbox"
)

// FromPBRunRequest 将 pb.RunRequest（NATS 执行契约）转为引擎请求。
func FromPBRunRequest(in *pb.RunRequest) *sandbox.RunRequest {
	if in == nil {
		return &sandbox.RunRequest{}
	}
	files := make([]sandbox.FileContent, 0, len(in.Files))
	for _, f := range in.Files {
		if f == nil {
			continue
		}
		files = append(files, sandbox.FileContent{Path: f.Path, Content: append([]byte{}, f.Content...)})
	}
	steps := make([]sandbox.Step, 0, len(in.Steps))
	for _, s := range in.Steps {
		if s == nil {
			continue
		}
		steps = append(steps, sandbox.Step{
			Name:    s.Name,
			Command: append([]string{}, s.Command...),
			Env:     append([]string{}, s.Env...),
		})
	}
	lim := sandbox.Limits{}
	if in.Limits != nil {
		lim = sandbox.Limits{
			CPUMs:      in.Limits.CpuMs,
			ClockMs:    in.Limits.ClockMs,
			MemoryKb:   in.Limits.MemoryKb,
			StackKb:    in.Limits.StackKb,
			OutputKb:   in.Limits.OutputKb,
			Proc:       in.Limits.Proc,
			Network:    in.Limits.Network,
			FileSizeKb: in.Limits.FileSizeKb,
		}
	}
	return &sandbox.RunRequest{
		Language:    in.Language,
		Files:       files,
		Steps:       steps,
		Artifacts:   append([]string{}, in.Artifacts...),
		Stdin:       in.Stdin,
		TestCaseDir: in.TestCaseDir,
		StopOnFail:  in.StopOnFail,
		Env:         in.Env,
		Limits:      lim,
	}
}

// ToPBRunResponse 将引擎结果转为 pb.RunResponse。
func ToPBRunResponse(r *sandbox.RunResult) *pb.RunResponse {
	if r == nil {
		return &pb.RunResponse{
			Status:  string(sandbox.StatusInternalError),
			Message: "空结果",
			Steps:   []*pb.StepResult{},
		}
	}
	steps := make([]*pb.StepResult, 0, len(r.Steps))
	for _, s := range r.Steps {
		cases := make([]*pb.ExecResult, 0, len(s.Cases))
		for _, c := range s.Cases {
			cases = append(cases, &pb.ExecResult{
				Id: c.ID, Status: string(c.Status), ExitCode: int32(c.ExitCode), Signal: int32(c.Signal),
				TimeMs: c.TimeMs, WallTimeMs: c.WallTimeMs, MemoryKb: c.MemoryKb,
				Stdout: c.Stdout, Stderr: c.Stderr, Message: c.Message, OomKilled: c.OOMKilled,
			})
		}
		steps = append(steps, &pb.StepResult{
			Index: int32(s.Index), Name: s.Name, Cached: s.Cached,
			Status: string(s.Status), ExitCode: int32(s.ExitCode), Signal: int32(s.Signal),
			TimeMs: s.TimeMs, WallTimeMs: s.WallTimeMs, MemoryKb: s.MemoryKb,
			Stdout: s.Stdout, Stderr: s.Stderr, Message: s.Message, OomKilled: s.OOMKilled,
			Cases: cases,
		})
	}
	return &pb.RunResponse{
		Status:       string(r.Status),
		Message:      r.Message,
		Steps:        steps,
		CaseCount:    int32(r.CaseCount),
		CaseFinished: int32(r.CaseFinished),
		CasesFile:    r.CasesFile,
		OutputDir:    r.OutputDir,
	}
}
