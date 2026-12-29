# Build the simulator into bin/, where `go run ./cmd/sim` finds it.
.PHONY: build
build:
	go build -o bin/simserver$(shell go env GOEXE) ./sim/simserver

-include private/ops.mk
