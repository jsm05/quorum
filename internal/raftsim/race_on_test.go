//go:build race

package raftsim

// raceEnabled cuts seed counts under -race, which is 5 to 20 times slower.
const raceEnabled = true
