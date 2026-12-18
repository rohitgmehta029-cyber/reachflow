package main

// nopLogger silences the test environment so only the timeline prints.
type nopLogger struct{}

func newNopLogger() nopLogger                  { return nopLogger{} }
func (nopLogger) Debug(string, ...interface{}) {}
func (nopLogger) Info(string, ...interface{})  {}
func (nopLogger) Warn(string, ...interface{})  {}
func (nopLogger) Error(string, ...interface{}) {}
