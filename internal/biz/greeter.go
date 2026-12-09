package biz

import (
	"strings"

	"github.com/google/wire"
)

// ProviderSet contains the business-layer constructors.
var ProviderSet = wire.NewSet(NewGreeterUsecase)

// GreeterUsecase builds greetings.
type GreeterUsecase struct{}

func NewGreeterUsecase() *GreeterUsecase {
	return &GreeterUsecase{}
}

func (*GreeterUsecase) SayHello(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "World"
	}
	return "Hello, " + name
}
