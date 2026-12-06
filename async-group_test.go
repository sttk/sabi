package sabi

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/sttk/errs"
)

func TestAsyncGroup(t *testing.T) {
	t.Run("zero", func(t *testing.T) {
		var ag AsyncGroup

		ierrs := ag.join()
		assert.Len(t, ierrs, 0)
	})

	t.Run("single ok", func(t *testing.T) {
		var ag AsyncGroup

		var executed atomic.Bool
		fn := func() errs.Err {
			time.Sleep(50 * time.Millisecond)
			executed.Store(true)
			return errs.Ok()
		}

		ag.index = 123
		ag.name = "foo"
		ag.Add(fn)

		errors := ag.join()
		assert.True(t, executed.Load())
		assert.Len(t, errors, 0)
	})

	t.Run("single fail", func(t *testing.T) {
		var ag AsyncGroup

		type FailToDoSomething struct{}

		var executed atomic.Bool
		fn := func() errs.Err {
			time.Sleep(50 * time.Millisecond)
			executed.Store(true)
			return errs.New(FailToDoSomething{})
		}

		ag.index = 123
		ag.name = "foo"
		ag.Add(fn)

		errors := ag.join()
		assert.True(t, executed.Load())
		assert.Len(t, errors, 1)

		assert.Equal(t, errors[0].Index, 123)
		assert.Equal(t, errors[0].Name, "foo")
		switch errors[0].Err.Reason().(type) {
		case FailToDoSomething:
		default:
			assert.Fail(t, errors[0].Err.Error())
		}
	})

	t.Run("multiple ok", func(t *testing.T) {
		var ag AsyncGroup

		var executed0 atomic.Bool
		var executed1 atomic.Bool
		var executed2 atomic.Bool

		fn0 := func() errs.Err {
			time.Sleep(200 * time.Millisecond)
			executed0.Store(true)
			return errs.Ok()
		}
		fn1 := func() errs.Err {
			time.Sleep(400 * time.Millisecond)
			executed1.Store(true)
			return errs.Ok()
		}
		fn2 := func() errs.Err {
			time.Sleep(50 * time.Millisecond)
			executed2.Store(true)
			return errs.Ok()
		}

		ag.index = 123
		ag.name = "foo"
		ag.Add(fn0)

		ag.index = 456
		ag.name = "bar"
		ag.Add(fn1)

		ag.index = 789
		ag.name = "baz"
		ag.Add(fn2)

		errors := ag.join()
		assert.Len(t, errors, 0)

		assert.True(t, executed0.Load())
		assert.True(t, executed1.Load())
		assert.True(t, executed2.Load())
	})

	t.Run("multiple process and single fail", func(t *testing.T) {
		var ag AsyncGroup

		type Reason0 struct{}
		type Reason1 struct{}
		type Reason2 struct{}

		var executed0 atomic.Bool
		var executed1 atomic.Bool
		var executed2 atomic.Bool

		fn0 := func() errs.Err {
			time.Sleep(200 * time.Millisecond)
			executed0.Store(true)
			return errs.Ok()
		}
		fn1 := func() errs.Err {
			time.Sleep(400 * time.Millisecond)
			executed1.Store(true)
			return errs.New(Reason1{})
		}
		fn2 := func() errs.Err {
			time.Sleep(50 * time.Millisecond)
			executed2.Store(true)
			return errs.Ok()
		}

		ag.index = 123
		ag.name = "foo"
		ag.Add(fn0)

		ag.index = 456
		ag.name = "bar"
		ag.Add(fn1)

		ag.index = 789
		ag.name = "baz"
		ag.Add(fn2)

		errors := ag.join()
		assert.Len(t, errors, 1)

		assert.Equal(t, errors[0].Index, 456)
		assert.Equal(t, errors[0].Name, "bar")
		assert.Equal(t, blackOutLineNo(errors[0].Err.Error()), "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Reason1 file:async-group_test.go line:***}")

		assert.True(t, executed0.Load())
		assert.True(t, executed1.Load())
		assert.True(t, executed2.Load())
	})

	t.Run("multiple fails", func(t *testing.T) {
		var ag AsyncGroup

		type Reason0 struct{}
		type Reason1 struct{}
		type Reason2 struct{}

		var executed0 atomic.Bool
		var executed1 atomic.Bool
		var executed2 atomic.Bool

		fn0 := func() errs.Err {
			time.Sleep(200 * time.Millisecond)
			executed0.Store(true)
			return errs.New(Reason0{})
		}
		fn1 := func() errs.Err {
			time.Sleep(400 * time.Millisecond)
			executed1.Store(true)
			return errs.New(Reason1{})
		}
		fn2 := func() errs.Err {
			time.Sleep(50 * time.Millisecond)
			executed2.Store(true)
			return errs.New(Reason2{})
		}

		ag.index = 123
		ag.name = "foo"
		ag.Add(fn0)

		ag.index = 456
		ag.name = "bar"
		ag.Add(fn1)

		ag.index = 789
		ag.name = "baz"
		ag.Add(fn2)

		errors := ag.join()
		assert.Len(t, errors, 3)

		assert.True(t, executed0.Load())
		assert.True(t, executed1.Load())
		assert.True(t, executed2.Load())

		assert.Equal(t, errors[0].Index, 789)
		assert.Equal(t, errors[0].Name, "baz")
		assert.Equal(t, blackOutLineNo(errors[0].Err.Error()), "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Reason2 file:async-group_test.go line:***}")

		assert.Equal(t, errors[1].Index, 123)
		assert.Equal(t, errors[1].Name, "foo")
		assert.Equal(t, blackOutLineNo(errors[1].Err.Error()), "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Reason0 file:async-group_test.go line:***}")

		assert.Equal(t, errors[2].Index, 456)
		assert.Equal(t, errors[2].Name, "bar")
		assert.Equal(t, blackOutLineNo(errors[2].Err.Error()), "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Reason1 file:async-group_test.go line:***}")
	})

	t.Run("panic", func(t *testing.T) {
		var ag AsyncGroup

		var executed0, executed1, executed2 atomic.Bool

		fn0 := func() errs.Err {
			time.Sleep(80 * time.Millisecond)
			executed0.Store(true)
			return errs.Ok()
		}
		fn1 := func() errs.Err {
			time.Sleep(40 * time.Millisecond)
			executed1.Store(true)
			panic("fn1 panicked")
		}
		fn2 := func() errs.Err {
			time.Sleep(10 * time.Millisecond)
			executed2.Store(true)
			return errs.Ok()
		}

		ag.index = 12
		ag.name = "foo"
		ag.Add(fn0)
		ag.index = 34
		ag.name = "bar"
		ag.Add(fn1)
		ag.index = 56
		ag.name = "baz"
		ag.Add(fn2)

		errors := ag.join()
		assert.Len(t, errors, 1)
		assert.True(t, executed0.Load())
		assert.True(t, executed1.Load())
		assert.True(t, executed2.Load())

		switch r := errors[0].Err.Reason().(type) {
		case ThreadPanicked:
			assert.Equal(t, r.Payload, "fn1 panicked")
			assert.NotEmpty(t, r.Stack)
		default:
			panic("bad")
		}
	})
}
