// Copyright (C) 2023-2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

package sabi

import (
	"fmt"
	"runtime/debug"

	"github.com/sttk/errs"
)

// PanicPhase represents the phase in which a panic occurred.
type PanicPhase uint

const (
	// PanicInLogic indicates that a panic occurred in the application's business logic.
	PanicInLogic PanicPhase = iota + 30
	// PanicInPreCommit indicates that a panic occurred in PreCommit of a data connection.
	PanicInPreCommit
	// PanicInIsCommitted indicates that a panic occurred in IsCommitted of a data connection.
	PanicInIsCommitted
	// PanicInCommit indicates that a panic occurred in Commit of a data connection.
	PanicInCommit
	// PanicInPostCommit indicates that a panic occurred in PostCommit of a data connection.
	PanicInPostCommit
	// PanicInRollback indicates that a panic occurred in Rollback of a data connection.
	PanicInRollback
	// PanicInSetup indicates that a panic occurred in Setup of a data source.
	PanicInSetup
)

// String returns the string representation of the PanicPhase.
//
// It maps the PanicPhase enum value to its corresponding string literal name,
// which is useful for logging, debugging, or displaying where a panic occurred.
func (phase PanicPhase) String() string {
	switch phase {
	case PanicInLogic:
		return "PanicInLogic"
	case PanicInPreCommit:
		return "PanicInPreCommit"
	case PanicInIsCommitted:
		return "PanicInIsCommitted"
	case PanicInCommit:
		return "PanicInCommit"
	case PanicInPostCommit:
		return "PanicInPostCommit"
	case PanicInRollback:
		return "PanicInRollback"
	case PanicInSetup:
		return "PanicInSetup"
	default:
		return fmt.Sprintf("PanicPhase(%d)", uint(phase))
	}
}

type /* error reasons */ (
	// Panicked represents an error reason indicating that a panic occurred in the goroutine that
	// called a method of a data connection (e.g., PreCommit, Commit, PostCommit, or Rollback), a
	// method of a data source (Setup), or the business logic, and was recovered.
	Panicked struct {
		// Phase is the phase in which the panic occurred.
		Phase PanicPhase
		// Name is the name assigned to the data connection in which the panic occurred.
		// If the panic occurred in the business logic, it is a name assigned to the logic
		// function (e.g., "logic-0").
		Name string
		// Payload is the panic payload message.
		Payload string
		// Stack is the stack trace of the goroutine at the point where the panic was
		// recovered, as returned by debug.Stack. It includes the call history leading
		// up to the panic.
		Stack string
	}
)

func runLogicSafely[D any](data D, name string, fn func(D) errs.Err) (err errs.Err, panicked any) {
	defer func() {
		if p := recover(); p != nil {
			if panicked == nil {
				panicked = p
			}
			err = errs.New(Panicked{
				Phase:   PanicInLogic,
				Name:    name,
				Payload: fmt.Sprintf("%v", p),
				Stack:   string(debug.Stack()),
			})
		}
	}()

	return fn(data), nil
}

func isCommittedSafely(dc DataConn, name string) (flag bool, err errs.Err, panicked any) {
	defer func() {
		if p := recover(); p != nil {
			if panicked == nil {
				panicked = p
			}
			err = errs.New(Panicked{
				Phase:   PanicInIsCommitted,
				Name:    name,
				Payload: fmt.Sprintf("%v", p),
				Stack:   string(debug.Stack()),
			})
		}
	}()

	return dc.IsCommitted(), errs.Ok(), nil
}

func callSafely(
	ag *AsyncGroup, phase PanicPhase, fn func(*AsyncGroup) errs.Err,
) (err errs.Err, panicked any) {
	defer func() {
		if p := recover(); p != nil {
			if panicked == nil {
				panicked = p
			}
			err = errs.New(Panicked{
				Phase:   phase,
				Name:    ag.name,
				Payload: fmt.Sprintf("%v", p),
				Stack:   string(debug.Stack()),
			})
		}
	}()

	return fn(ag), nil
}

func rollbackSafely(dc DataConn, ag *AsyncGroup) (err errs.Err, recovered any) {
	defer func() {
		if p := recover(); p != nil {
			recovered = p
			err = errs.New(Panicked{
				Phase:   PanicInRollback,
				Name:    ag.name,
				Payload: fmt.Sprintf("%v", p),
				Stack:   string(debug.Stack()),
			})
		}
	}()

	return dc.Rollback(ag), nil
}

func onTxnFailureSafely(dc DataConn, ag *AsyncGroup, reports []TxnFailureReport) (recovered any) {
	defer func() {
		if p := recover(); p != nil {
			recovered = p
		}
	}()

	dc.OnTxnFailure(ag, reports)
	return nil
}

func closeSafely(dc DataConn) (recovered any) {
	defer func() {
		if p := recover(); p != nil {
			recovered = p
		}
	}()

	dc.Close()
	return nil
}

func abendSafely(dc DataConn) {
	defer func() {
		_ = recover()
	}()

	dc.Abend()
}

func closeDataSrcSafely(ds DataSrc) (recovered any) {
	if ds == nil {
		return nil
	}

	defer func() {
		if r := recover(); r != nil {
			recovered = r
		}
	}()

	ds.Close()
	return nil
}
