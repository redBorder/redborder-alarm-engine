.PHONY: all build clean test lint rpm srpm distclean

NAME = redborder-alarm-engine
VERSION ?= $(shell git describe --abbrev=6 --tags HEAD --always 2>/dev/null || echo "1.0.0")

all: build

build:
	@mkdir -p bin
	go build -ldflags "-X main.Version=$(VERSION)" -o bin/$(NAME) .

test:
	go test -v ./...

lint:
	go vet ./...

clean:
	rm -rf bin/ rpmbuild/ *.rpm
	$(MAKE) -C packaging/rpm clean

rpm: clean
	$(MAKE) -C packaging/rpm rpm

srpm: clean
	$(MAKE) -C packaging/rpm srpm

distclean: clean
	$(MAKE) -C packaging/rpm distclean
