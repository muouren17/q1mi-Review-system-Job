package service

import (
	"context"

	"review-job/api/helloworld/v1"
	"review-job/internal/biz"

	"github.com/google/wire"
)

// ProviderSet contains the service-layer constructors.
var ProviderSet = wire.NewSet(NewGreeterService)

type GreeterService struct {
	v1.UnimplementedGreeterServer

	usecase *biz.GreeterUsecase
}

func NewGreeterService(usecase *biz.GreeterUsecase) *GreeterService {
	return &GreeterService{usecase: usecase}
}

func (s *GreeterService) SayHello(_ context.Context, request *v1.HelloRequest) (*v1.HelloReply, error) {
	return &v1.HelloReply{Message: s.usecase.SayHello(request.GetName())}, nil
}
