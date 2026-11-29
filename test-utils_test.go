package sabi

import (
	"container/list"
	"regexp"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

type Logger struct {
	mutex sync.Mutex
	logs  list.List
}

func NewLogger() *Logger {
	return &Logger{}
}

func (lg *Logger) PushBack(logs ...string) {
	lg.mutex.Lock()
	defer lg.mutex.Unlock()

	for _, s := range logs {
		lg.logs.PushBack(s)
	}
}

func (lg *Logger) Logs() []string {
	logs := make([]string, 0, lg.logs.Len())
	iter := lg.logs.Front()
	for {
		if iter == nil {
			break
		}
		logs = append(logs, iter.Value.(string))
		iter = iter.Next()
	}
	return logs
}

func (lg *Logger) LogsWithBlackOutLineNo() []string {
	logs := make([]string, 0, lg.logs.Len())
	iter := lg.logs.Front()
	for {
		if iter == nil {
			break
		}
		logs = append(logs, blackOutLineNo(iter.Value.(string)))
		iter = iter.Next()
	}
	return logs
}

var blackOutLineNoRe = regexp.MustCompile(` line:[0-9]+`)

func blackOutLineNo(s string) string {
	return blackOutLineNoRe.ReplaceAllString(s, " line:***")
}

func TestBlackOutLineNo(t *testing.T) {
	t.Run("Simple replacement / single replacement", func(t *testing.T) {
		assert.Equal(t, blackOutLineNo("{file:aaa.go line:123}"), "{file:aaa.go line:***}")
	})

	t.Run("Simple replacement / multiple replacements", func(t *testing.T) {
		assert.Equal(t, blackOutLineNo("{file:aaa.go line:123} {file:bbb.go line:456 cause:...}"), "{file:aaa.go line:***} {file:bbb.go line:*** cause:...}")
	})

	t.Run("Actual example / single replacement", func(t *testing.T) {
		input := "TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:LogicFailure Err:github.com/sttk/errs.Err {reason:zzz file:test-commons_test.go line:99}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]"
		expected := "TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:LogicFailure Err:github.com/sttk/errs.Err {reason:zzz file:test-commons_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]"

		assert.Equal(t, blackOutLineNo(input), expected)
	})

	t.Run("Actual example / multiple replacements", func(t *testing.T) {
		input := "TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-commons_test.go line:114}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-commons_test.go line:220}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]"
		expected := "TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-commons_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-commons_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]"

		assert.Equal(t, blackOutLineNo(input), expected)
	})
}
