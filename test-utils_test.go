package sabi

import (
	"container/list"
	"fmt"
	"regexp"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/sttk/errs"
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

func printErr(err errs.Err) string {
	if err.IsOk() {
		return err.Error()
	}
	switch r := err.Reason().(type) {
	case Panicked:
		s := "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{"
		s += fmt.Sprintf("Phase:%s Name:%s Payload:%s Stack:*****", r.Phase, r.Name, r.Payload)
		s += fmt.Sprintf("} file:%s line:%d}", err.File(), err.Line())
		return s
	case ThreadPanicked:
		s := "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.ThreadPanicked{"
		s += fmt.Sprintf("Payload:%s Stack:*****", r.Payload)
		s += fmt.Sprintf("} file:%s line:%d}", err.File(), err.Line())
		return s
	case FailToRunLogic:
		s := "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.FailToRunLogic{Errors:["
		for i, ee := range r.Errors {
			if i > 0 {
				s += " "
			}
			s += fmt.Sprintf("{Index:%d Name:%s Err:%s}", ee.Index, ee.Name, printErr(ee.Err))
		}
		s += fmt.Sprintf("]} file:%s line:%d}", err.File(), err.Line())
		return s
	case FailToPreCommitDataConn:
		s := "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.FailToPreCommitDataConn{Errors:["
		for i, ee := range r.Errors {
			if i > 0 {
				s += " "
			}
			s += fmt.Sprintf("{Index:%d Name:%s Err:%s}", ee.Index, ee.Name, printErr(ee.Err))
		}
		s += fmt.Sprintf("]} file:%s line:%d}", err.File(), err.Line())
		return s
	case FailToCommitDataConn:
		s := "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.FailToCommitDataConn{Errors:["
		for i, ee := range r.Errors {
			if i > 0 {
				s += " "
			}
			s += fmt.Sprintf("{Index:%d Name:%s Err:%s}", ee.Index, ee.Name, printErr(ee.Err))
		}
		s += fmt.Sprintf("]} file:%s line:%d}", err.File(), err.Line())
		return s
	case FailToPostCommitDataConn:
		s := "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.FailToPostCommitDataConn{Errors:["
		for i, ee := range r.Errors {
			if i > 0 {
				s += " "
			}
			s += fmt.Sprintf("{Index:%d Name:%s Err:%s}", ee.Index, ee.Name, printErr(ee.Err))
		}
		s += fmt.Sprintf("]} file:%s line:%d}", err.File(), err.Line())
		return s
	default:
		return err.Error()
	}
}

func printTxnFailureReport(r TxnFailureReport) string {
	s := "{DataConnName:" + r.DataConnName + " DataConnType:" + r.DataConnType
	s += fmt.Sprintf(" Cause:{State:%v Err:%s}", r.Cause.State, printErr(r.Cause.Err))
	s += fmt.Sprintf(" Rollback:{State:%v Err:%s}", r.Rollback.State, printErr(r.Rollback.Err))
	s += "}"
	return s
}

func printTxnFailureReports(reports []TxnFailureReport) string {
	s := "["
	for i, r := range reports {
		if i > 0 {
			s += " "
		}
		s += printTxnFailureReport(r)
	}
	s += "]"
	return s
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

func TestPrintTxnFailureReports(t *testing.T) {
	type FailToDoSomething struct {
		Name string
	}

	t.Run("normal Err", func(t *testing.T) {
		err1 := errs.New(FailToDoSomething{Name: "foo"})
		err2 := errs.New(FailToDoSomething{Name: "bar"})

		reports := make([]TxnFailureReport, 2)
		reports[0] = newTxnFailureReport("foo", "*DataConnType1", err1)
		reports[1] = newTxnFailureReport("bar", "*DataConnType2", err2)

		assert.Equal(t, printTxnFailureReports(reports), "[{DataConnName:foo DataConnType:*DataConnType1 Cause:{State:LogicFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.FailToDoSomething{Name:foo} file:test-utils_test.go line:174}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*DataConnType2 Cause:{State:LogicFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.FailToDoSomething{Name:bar} file:test-utils_test.go line:175}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]")
	})

	t.Run("ThreadPanicked Err", func(t *testing.T) {
		err1 := errs.New(ThreadPanicked{Payload: "panic1", Stack: "stack2"})
		err2 := errs.New(ThreadPanicked{Payload: "panic2", Stack: "stack2"})

		reports := make([]TxnFailureReport, 2)
		reports[0] = newTxnFailureReport("foo", "*DataConnType1", err1)
		reports[1] = newTxnFailureReport("bar", "*DataConnType2", err2)

		assert.Equal(t, printTxnFailureReports(reports), "[{DataConnName:foo DataConnType:*DataConnType1 Cause:{State:LogicFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.ThreadPanicked{Payload:panic1 Stack:*****} file:test-utils_test.go line:185}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*DataConnType2 Cause:{State:LogicFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.ThreadPanicked{Payload:panic2 Stack:*****} file:test-utils_test.go line:186}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]")
	})

	t.Run("Panicked Err", func(t *testing.T) {
		err1 := errs.New(Panicked{Phase: PanicInLogic, Name: "foo", Payload: "panic1", Stack: "stack2"})
		err2 := errs.New(Panicked{Phase: PanicInLogic, Name: "bar", Payload: "panic2", Stack: "stack2"})

		reports := make([]TxnFailureReport, 2)
		reports[0] = newTxnFailureReport("foo", "*DataConnType1", err1)
		reports[1] = newTxnFailureReport("bar", "*DataConnType2", err2)

		assert.Equal(t, printTxnFailureReports(reports), "[{DataConnName:foo DataConnType:*DataConnType1 Cause:{State:LogicFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInLogic Name:foo Payload:panic1 Stack:*****} file:test-utils_test.go line:196}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*DataConnType2 Cause:{State:LogicFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInLogic Name:bar Payload:panic2 Stack:*****} file:test-utils_test.go line:197}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]")
	})
}
