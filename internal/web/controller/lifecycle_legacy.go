package controller

import (
	"bytes"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/TingChieh/FluxPanel/internal/lifecycle"
)

// Legacy binders ignore unknown fields. Reject lifecycle intent before a
// partial legacy save can return success, including string-encoded imports.
func rejectLifecycleFields(c *gin.Context) {
	path := relAPIPath(c.FullPath())
	if c.Request.Method != http.MethodPost || !strings.HasPrefix(path, "/clients/") && !strings.HasPrefix(path, "/accounts/") && !strings.HasPrefix(path, "/inbounds/") {
		return
	}
	if lifecycle.HasReservedForm(c.Request.URL.Query()) {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	switch c.ContentType() {
	case "multipart/form-data":
		if err := c.Request.ParseMultipartForm(10 << 20); err != nil || lifecycle.HasReservedForm(c.Request.PostForm) {
			c.AbortWithStatus(http.StatusBadRequest)
		}
		return
	case "application/x-www-form-urlencoded":
		if err := c.Request.ParseForm(); err != nil || lifecycle.HasReservedForm(c.Request.PostForm) {
			c.AbortWithStatus(http.StatusBadRequest)
		}
		return
	}
	raw, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.AbortWithStatus(http.StatusRequestEntityTooLarge)
		return
	}
	c.Request.Body = io.NopCloser(bytes.NewReader(raw))
	if lifecycle.HasReservedJSON(raw) {
		c.AbortWithStatus(http.StatusBadRequest)
	}
}
