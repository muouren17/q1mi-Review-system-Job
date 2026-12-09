package biz

import "testing"

func TestGreeterUsecaseSayHello(t *testing.T) {
	greeter := NewGreeterUsecase()
	tests := []struct {
		name string
		want string
	}{
		{name: "Alice", want: "Hello, Alice"},
		{name: "  Alice  ", want: "Hello, Alice"},
		{name: "", want: "Hello, World"},
		{name: " \t\n ", want: "Hello, World"},
	}

	for _, test := range tests {
		if got := greeter.SayHello(test.name); got != test.want {
			t.Errorf("SayHello(%q) = %q, want %q", test.name, got, test.want)
		}
	}
}
