package web

import (
	"bytes"
	"os"
	"testing"
)

// The published recording page must be the same file the server embeds.
func TestDocsPageIsTheEmbeddedPage(t *testing.T) {
	docs, err := os.ReadFile("../../docs/index.html")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(docs, Page) {
		t.Fatal("docs/index.html differs from internal/web/index.html; copy it again")
	}
}
