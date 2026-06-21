BINARY := s3csv2ir.exe
PKG := ./...

.PHONY: build test test-race lint vet fmt tidy clean run

build:
	go build -o bin/$(BINARY) .

test:
	go test -count=1 $(PKG)

# Race detector requires a C toolchain (CGO_ENABLED=1).
test-race:
	CGO_ENABLED=1 go test -race -count=1 $(PKG)

vet:
	go vet $(PKG)

fmt:
	gofmt -w .

# Requires golangci-lint (https://golangci-lint.run); falls back to go vet.
lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run; \
	else \
		echo "golangci-lint not found; running go vet instead"; \
		go vet $(PKG); \
	fi

tidy:
	go mod tidy

clean:
	rm -rf bin

run: build
	./bin/$(BINARY) $(ARGS)
