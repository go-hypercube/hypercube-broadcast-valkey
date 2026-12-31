module github.com/go-hypercube/hypercube-broadcast-valkey

go 1.27.5

require (
	github.com/go-hypercube/hypercube-broadcast v0.2.2-0.20261230023429-cec2b39557d9
	github.com/valkey-io/valkey-go v1.0.77
)

require (
	github.com/go-hypercube/go-hypercube v0.0.0-20261230021522-fd51b11efdfc // indirect
	golang.org/x/sys v0.49.0 // indirect
)

replace github.com/go-hypercube/hypercube-broadcast => ../hypercube-broadcast

replace github.com/go-hypercube/go-hypercube => ../go-hypercube
