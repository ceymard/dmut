// Package engine holds what is shared by every database dmut works with: applying a project,
// executing a plan, the test phase, logging with capture, collect and explode, and the options.
// It talks to the database through Backend, and imports no database driver.
package engine
