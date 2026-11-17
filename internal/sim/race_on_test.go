//go:build race

package sim

// raceEnabled is true when tests run with -race. Speed tests skip then,
// because the race detector makes everything 5 to 20 times slower.
const raceEnabled = true
