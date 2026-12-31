module github.com/Shrimpworks/reef-v2/engine

go 1.26.9

require (
	github.com/Shrimpworks/reef-v2/contracts/go v0.0.0
	github.com/tidwall/btree v1.8.2
	golang.org/x/text v0.42.0
	google.golang.org/grpc v1.86.0
)

require (
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	pgregory.net/rapid v1.3.0 // indirect
)

replace github.com/Shrimpworks/reef-v2/contracts/go => ../contracts/go
