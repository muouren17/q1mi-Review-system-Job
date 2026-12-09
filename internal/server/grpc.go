package server

import (
	v1 "review-job/api/helloworld/v1"
	"review-job/internal/conf"
	"review-job/internal/service"

	"github.com/go-kratos/kratos/v3/middleware/recovery"
	"github.com/go-kratos/kratos/v3/transport/grpc"
)

// NewGRPCServer constructs the gRPC server.
func NewGRPCServer(c *conf.Server, greeter *service.GreeterService) *grpc.Server {
	opts := []grpc.ServerOption{grpc.Middleware(recovery.Recovery())}
	transport := c.GetGrpc()
	if network := transport.GetNetwork(); network != "" {
		opts = append(opts, grpc.Network(network))
	}
	if addr := transport.GetAddr(); addr != "" {
		opts = append(opts, grpc.Address(addr))
	}
	if timeout := transport.GetTimeout(); timeout != nil {
		opts = append(opts, grpc.Timeout(timeout.AsDuration()))
	}
	srv := grpc.NewServer(opts...)
	v1.RegisterGreeterServer(srv, greeter)
	return srv
}
