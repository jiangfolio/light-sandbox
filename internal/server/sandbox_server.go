package server

import (
	"context"

	"github.com/jiangbyte/light-sandbox/internal/svc"
	"github.com/jiangbyte/light-sandbox/pb"
)

// SandboxServer gRPC 实现；执行入口已迁移至 NATS，仅保留健康检查。
type SandboxServer struct {
	pb.UnimplementedSandboxServer
	svcCtx *svc.ServiceContext
}

func NewSandboxServer(svcCtx *svc.ServiceContext) *SandboxServer {
	return &SandboxServer{svcCtx: svcCtx}
}

func (s *SandboxServer) Health(_ context.Context, _ *pb.HealthRequest) (*pb.HealthResponse, error) {
	h := s.svcCtx.Executor.Health()
	return &pb.HealthResponse{
		Ok:            h.OK,
		Cgroup:        h.Cgroup,
		CgroupVersion: h.CgroupVersion,
		CgroupRoot:    h.CgroupRoot,
		PoolSize:      int32(h.PoolSize),
		MaxConcurrent: int32(h.MaxConcurrent),
		InFlight:      h.InFlight,
		Seccomp:       h.Seccomp,
	}, nil
}
