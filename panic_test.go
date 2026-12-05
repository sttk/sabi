package sabi

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPanicPhase(t *testing.T) {
	t.Run("String", func(t *testing.T) {
		assert.Equal(t, PanicInLogic.String(), "PanicInLogic")
		assert.Equal(t, PanicInPreCommit.String(), "PanicInPreCommit")
		assert.Equal(t, PanicInIsCommitted.String(), "PanicInIsCommitted")
		assert.Equal(t, PanicInCommit.String(), "PanicInCommit")
		assert.Equal(t, PanicInPostCommit.String(), "PanicInPostCommit")
		assert.Equal(t, PanicInRollback.String(), "PanicInRollback")
		assert.Equal(t, PanicInSetup.String(), "PanicInSetup")

		// Unknown values
		assert.Equal(t, PanicPhase(37).String(), "PanicPhase(37)")
		assert.Equal(t, PanicPhase(99).String(), "PanicPhase(99)")
	})
}
