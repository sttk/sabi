package sabi

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/sttk/errs"
)

func TestTxnFailureReport(t *testing.T) {
	t.Run("newTxnFailureReport with no logic error", func(t *testing.T) {
		report := newTxnFailureReport("foo", "FooDataConn", errs.Ok())

		assert.Equal(t, report.DataConnName, "foo")
		assert.Equal(t, report.DataConnType, "FooDataConn")
		assert.Equal(t, report.Cause.State, NoneByUncommitted)
		assert.Equal(t, report.Cause.Err, errs.Ok())
		assert.Equal(t, report.Rollback.State, NoneByNotRolledBack)
		assert.Equal(t, report.Rollback.Err, errs.Ok())
	})

	t.Run("newTxnFailureReport with a logic error", func(t *testing.T) {
		err := errs.New("logic error")
		report := newTxnFailureReport("foo", "FooDataConn", err)

		assert.Equal(t, report.DataConnName, "foo")
		assert.Equal(t, report.DataConnType, "FooDataConn")
		assert.Equal(t, report.Cause.State, LogicFailure)
		assert.Equal(t, report.Cause.Err, err)
		assert.Equal(t, report.Rollback.State, NoneByNotRolledBack)
		assert.Equal(t, report.Rollback.Err, errs.Ok())
	})

	t.Run("IsCauseOfFailure", func(t *testing.T) {
		report := newTxnFailureReport("foo", "FooDataConn", errs.Ok())
		assert.Equal(t, report.Cause.State, NoneByUncommitted)
		assert.False(t, report.IsCauseOfFailure())

		report.Cause.State = NoneByCommitted
		assert.False(t, report.IsCauseOfFailure())

		report.Cause.State = LogicFailure
		assert.True(t, report.IsCauseOfFailure())

		report.Cause.State = PreCommitFailure
		assert.True(t, report.IsCauseOfFailure())

		report.Cause.State = CommitFailure
		assert.True(t, report.IsCauseOfFailure())

		report.Cause.State = PostCommitFailure
		assert.True(t, report.IsCauseOfFailure())
	})

	t.Run("RecoveryForCommit", func(t *testing.T) {
		report := newTxnFailureReport("foo", "FooDataConn", errs.Ok())

		assert.Equal(t, report.Cause.State, NoneByUncommitted)
		{
			assert.Equal(t, report.Rollback.State, NoneByNotRolledBack)
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForCommit(), RerunLogicAndCommit)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForCommit(), ResolveCauseAndInconsistency)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)
		}

		report.Cause.State = NoneByCommitted
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForCommit(), NoActionRequired)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)
		}

		report.Cause.State = LogicFailure
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForCommit(), ResolveCauseThenRerunLogicAndCommit)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForCommit(), ResolveCauseAndInconsistency)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)
		}

		report.Cause.State = PreCommitFailure
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForCommit(), ResolveCauseThenRerunLogicAndCommit)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForCommit(), ResolveCauseAndInconsistency)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)
		}

		report.Cause.State = CommitFailure
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForCommit(), ResolveCauseThenRerunLogicAndCommit)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForCommit(), ResolveCauseAndInconsistency)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)
		}

		report.Cause.State = PostCommitFailure
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForCommit(), ResolveCauseThenRerunPostCommit)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)
		}

		report.Cause.State = TxnFailureCauseState(9)
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForCommit(), InvestigateBecauseImpossible)
		}
	})

	t.Run("RecoveryForRollback", func(t *testing.T) {
		report := newTxnFailureReport("foo", "FooDataConn", errs.Ok())

		assert.Equal(t, report.Cause.State, NoneByUncommitted)
		{
			assert.Equal(t, report.Rollback.State, NoneByNotRolledBack)
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForRollback(), NoActionRequired)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForRollback(), ResolveCauseAndInconsistency)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)
		}

		report.Cause.State = NoneByCommitted
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForRollback(), ManualRollbackRequired)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)
		}

		report.Cause.State = LogicFailure
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForRollback(), NoActionRequired)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForRollback(), ResolveCauseAndInconsistency)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)
		}

		report.Cause.State = PreCommitFailure
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForRollback(), NoActionRequired)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForRollback(), ResolveCauseAndInconsistency)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)
		}

		report.Cause.State = CommitFailure
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForRollback(), NoActionRequired)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForRollback(), ResolveCauseAndInconsistency)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)
		}

		report.Cause.State = PostCommitFailure
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForRollback(), ManualRollbackRequired)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)
		}

		report.Cause.State = TxnFailureCauseState(9)
		{
			report.Rollback.State = NoneByNotRolledBack
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = NoneByRolledBack
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = RollbackFailure
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)

			report.Rollback.State = TxnFailureRollbackState(99)
			assert.Equal(t, report.RecoveryForRollback(), InvestigateBecauseImpossible)
		}
	})

	t.Run("TxnFailureCauseState.String", func(t *testing.T) {
		assert.Equal(t, NoneByCommitted.String(), "NoneByCommitted")
		assert.Equal(t, NoneByUncommitted.String(), "NoneByUncommitted")
		assert.Equal(t, LogicFailure.String(), "LogicFailure")
		assert.Equal(t, PreCommitFailure.String(), "PreCommitFailure")
		assert.Equal(t, CommitFailure.String(), "CommitFailure")
		assert.Equal(t, PostCommitFailure.String(), "PostCommitFailure")

		// Unknown values
		assert.Equal(t, TxnFailureCauseState(6).String(), "TxnFailureCauseState(6)")
		assert.Equal(t, TxnFailureCauseState(9).String(), "TxnFailureCauseState(9)")
	})

	t.Run("TxnFailureRollbackState.String", func(t *testing.T) {
		assert.Equal(t, NoneByRolledBack.String(), "NoneByRolledBack")
		assert.Equal(t, NoneByNotRolledBack.String(), "NoneByNotRolledBack")
		assert.Equal(t, RollbackFailure.String(), "RollbackFailure")

		// Unknown values
		assert.Equal(t, TxnFailureRollbackState(13).String(), "TxnFailureRollbackState(13)")
		assert.Equal(t, TxnFailureRollbackState(99).String(), "TxnFailureRollbackState(99)")
	})

	t.Run("TxnFailureRecovery.String", func(t *testing.T) {
		assert.Equal(t, NoActionRequired.String(), "NoActionRequired")
		assert.Equal(t, RerunLogicAndCommit.String(), "RerunLogicAndCommit")
		assert.Equal(t, ResolveCauseThenRerunLogicAndCommit.String(), "ResolveCauseThenRerunLogicAndCommit")
		assert.Equal(t, ResolveCauseThenRerunPostCommit.String(), "ResolveCauseThenRerunPostCommit")
		assert.Equal(t, ResolveCauseAndInconsistency.String(), "ResolveCauseAndInconsistency")
		assert.Equal(t, InvestigateBecauseImpossible.String(), "InvestigateBecauseImpossible")
		assert.Equal(t, ManualRollbackRequired.String(), "ManualRollbackRequired")

		// Unknown values
		assert.Equal(t, TxnFailureRecovery(27).String(), "TxnFailureRecovery(27)")
		assert.Equal(t, TxnFailureRecovery(99).String(), "TxnFailureRecovery(99)")
	})
}
