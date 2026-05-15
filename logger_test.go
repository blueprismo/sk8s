package sk8s

import (
	"context"
	"log"
	"testing"
)

func TestLoggerFromContext_withoutValueReturnsDefault(t *testing.T) {
	t.Parallel()
	l := LoggerFromContext(context.Background())
	if l != log.Default() {
		t.Fatal("LoggerFromContext should return log.Default when ctx has no embedded handler")
	}
}

func TestLoggerFromContext_withContextFromTNotDefault(t *testing.T) {
	t.Parallel()
	ctx := ContextWithLoggerFromT(context.Background(), t)
	l := LoggerFromContext(ctx)
	if l == log.Default() {
		t.Fatal("expected a test-correlated logger, not log.Default")
	}
}
