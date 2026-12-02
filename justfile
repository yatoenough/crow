appname := "crow"

default: build

alias b := build
alias t := test
alias r := run

build:
    mkdir -p build
    go build -v -o ./build/{{appname}} ./cmd/{{appname}}

run: build
    ./build/{{appname}}

test:
    go test -v ./...

