package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/jiangbyte/light-sandbox/common/response"
	"github.com/jiangbyte/light-sandbox/internal/config"
	"github.com/jiangbyte/light-sandbox/internal/handler"
	"github.com/jiangbyte/light-sandbox/internal/server"
	"github.com/jiangbyte/light-sandbox/internal/svc"
	"github.com/jiangbyte/light-sandbox/pb"
	"github.com/jiangbyte/light-sandbox/pkg/sandbox/linux"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var configFile = flag.String("f", "etc/sandbox.yaml", "the config file")

func main() {
	// 0. 子进程引导模式：完成隔离后 exec，不进入服务监听
	linux.MaybeBootstrap()

	flag.Parse()

	var c config.Config
	conf.MustLoad(*configFile, &c, conf.UseEnv())
	if err := c.Validate(); err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(1)
	}

	response.Setup()
	ctx := svc.NewServiceContext(c)

	group := service.NewServiceGroup()
	defer group.Stop()

	if c.Http.Enabled {
		restServer := rest.MustNewServer(c.RestConf, response.RestOptions()...)
		handler.RegisterHandlers(restServer, ctx)
		group.Add(restServer)
		fmt.Printf("HTTP listening on %s:%d\n", c.Host, c.Port)
	}
	if c.Grpc.Enabled {
		rpc := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
			pb.RegisterSandboxServer(grpcServer, server.NewSandboxServer(ctx))
			reflection.Register(grpcServer)
		})
		group.Add(rpc)
		fmt.Printf("gRPC listening on %s\n", c.RpcServerConf.ListenOn)
	}
	// NATS 队列与 etcd 注册为必须接入项。
	group.Add(ctx.Registry)
	group.Add(ctx.Queue)

	fmt.Println("light-sandbox started")
	group.Start()
}
