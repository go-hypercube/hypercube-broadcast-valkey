module github.com/go-hypercube/hypercube-broadcast-valkey

go 1.27.5

require (
	github.com/go-hypercube/go-hypercube v0.0.0
	github.com/go-hypercube/hypercube-broadcast v0.0.0
	github.com/valkey-io/valkey-go v1.0.77
)

require golang.org/x/sys v0.49.0 // indirect

replace github.com/go-hypercube/hypercube-broadcast => ../hypercube-broadcast

replace github.com/go-hypercube/go-hypercube => ../go-hypercube
