// Copyright (C) 2023-2027 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

package sabi

import (
	"github.com/sttk/errs"
)

type /* error reasons */ (
	// FailToSetupLocalDataSrcs represents an error reason indicating that one or more
	// local data sources registered to a DataAcc (or LogicRunner) failed to initialize during
	// their setup phase. It wraps the list of individual initialization errors.
	FailToSetupLocalDataSrcs struct {
		// Errors is a slice of ErrEntry containing errors encountered during setup.
		Errors []ErrEntry
	}

	// NoDataSrcToCreateDataConn represents an error reason indicating that there is no
	// registered data source matching the requested name, making it impossible to create
	// the requested data connection.
	NoDataSrcToCreateDataConn struct {
		// Name is the registered name of the requested data source.
		Name string
		// TypeName is the type name of the requested data connection.
		TypeName string
	}

	// FailToCastDataHub represents an error reason indicating that the user-defined DataHub
	// object could not be type-cast to the data interface type required by the logic function.
	FailToCastDataHub struct {
		// FromTypeName is the actual type name of the DataHub object being cast.
		FromTypeName string
		// ToTypeName is the expected data interface type name that the cast failed to match.
		ToTypeName string
	}

	// GettingDataConnIsNotAllowedOutsideLogicExecution represents that using the GetDataConn
	// method is prohibited outside LogicRunner#Run/Txn, LogicRun#Run/RunForce/RunOrBlock,
	// LogicTxn#Run/RunForce/RunOrBlock.
	GettingDataConnIsNotAllowedOutsideLogicExecution struct {
		// Name is the registered name of the requested data connection.
		Name string
	}

	// LogicExecutionAlreadyInProgress represents that a new logic execution was requested
	// before the previous one finished (e.g., End or EndTxn has not been called).
	LogicExecutionAlreadyInProgress struct{}

	// AbnormalState represents that the data hub is in an abnormal state and cannot be used.
	AbnormalState struct{}

	// GlobalSetupNotCalled represents that a logic execution was started on a LogicRunner
	// that was created while global data sources were registered with Uses but had not
	// been set up.
	//
	// Setup or SetupWithOrder must be called before the first LogicRunner is created.
	// Creating a LogicRunner fixes the global data sources, so calling either function
	// afterwards returns AlreadySetupGlobalDataSrcs.
	GlobalSetupNotCalled struct{}
)

// DataAcc provides access to data connections and coordinates data sources within a logic
// execution scope. It manages the creation, caching, and retrieval of DataConn instances
// by name and type, and supports executing nested logic blocks.
type DataAcc struct {
	localDataSrcManager dataSrcManager
	dataSrcMap          map[string]dataSrcContainer
	dataConnManager     dataConnManager
	fixed               bool
	dataHub             any
}

func newDataAcc() *DataAcc {
	if !globalDataSrcsFixed.Load() { // To avoid cache line contention
		globalDataSrcsFixed.Store(true)
	}

	dsMap := make(map[string]dataSrcContainer, len(globalDataSrcManager.listReady))
	globalDataSrcManager.copyDsReadyToMap(dsMap)

	return &DataAcc{
		localDataSrcManager: newDataSrcManager(true),
		dataSrcMap:          dsMap,
		dataConnManager:     newDataConnManager(),
		fixed:               false,
	}
}

func newDataAccWithCommitOrder(names []string) *DataAcc {
	if !globalDataSrcsFixed.Load() { // To avoid cache line contention
		globalDataSrcsFixed.Store(true)
	}

	dsMap := make(map[string]dataSrcContainer, len(globalDataSrcManager.listReady))
	globalDataSrcManager.copyDsReadyToMap(dsMap)

	return &DataAcc{
		localDataSrcManager: newDataSrcManager(true),
		dataSrcMap:          dsMap,
		dataConnManager:     newDataConnManagerWithCommitOrder(names),
		fixed:               false,
	}
}

func (acc *DataAcc) isAbnormal() bool {
	return acc.localDataSrcManager.isAbnormal
}

func (acc *DataAcc) uses(name string, ds DataSrc) {
	if acc.fixed {
		return
	}

	acc.localDataSrcManager.add(name, ds)
}

func (acc *DataAcc) disuses(name string) (panicked any) {
	if acc.fixed {
		return nil
	}

	if cont, ok := acc.dataSrcMap[name]; ok && cont.local {
		if cont, ok = globalDataSrcManager.getReadyDs(name); ok {
			acc.dataSrcMap[name] = cont
		} else {
			delete(acc.dataSrcMap, name)
		}
	}

	panicked = acc.localDataSrcManager.remove(name)
	return panicked
}

func (acc *DataAcc) close() (panicked any) {
	clear(acc.dataSrcMap)

	panicked = acc.dataConnManager.close()

	if p := acc.localDataSrcManager.close(); p != nil && panicked == nil {
		panicked = p
	}

	return panicked
}

func (acc *DataAcc) begin() (errs.Err, any) {
	if len(globalDataSrcManager.listUnready) > 0 {
		return errs.New(GlobalSetupNotCalled{}), nil
	}
	if acc.fixed {
		return errs.New(LogicExecutionAlreadyInProgress{}), nil
	}
	acc.fixed = true

	errors, panicked := acc.localDataSrcManager.setup()
	if len(errors) > 0 { // includes an Err if panicked, too
		// Keeps fixed true if panicked, because this DataAcc is now abnormal.
		if panicked != nil {
			acc.fixed = false
		}
		return errs.New(FailToSetupLocalDataSrcs{Errors: errors}), panicked
	}

	acc.localDataSrcManager.copyDsReadyToMap(acc.dataSrcMap)
	return errs.Ok(), nil
}

func (acc *DataAcc) end() (panicked any) {
	panicked = acc.dataConnManager.close()
	if panicked != nil {
		return panicked
	}

	acc.fixed = false
	return nil
}

func (acc *DataAcc) abend() {
	acc.localDataSrcManager.isAbnormal = true
	clear(acc.dataSrcMap)
	acc.dataConnManager.abend()
	acc.localDataSrcManager.closeOnPanic(nil)
}

// GetDataConn retrieves an active connection of the specified type C from the DataAcc.
// If the connection already exists in this scope, it is returned. Otherwise, it instantiates
// a new connection from the registered data source and caches it.
// It returns the connection and an error if no matching data source is found, connection
// creation fails, or the connection cannot be cast to type C.
//
// This method is not goroutine-safe. Get all the connections you need before starting
// goroutines in a logic function.
func (acc *DataAcc) GetDataConn[C DataConn](name string) (C, errs.Err) {
	if !acc.fixed {
		var c C
		return c, errs.New(GettingDataConnIsNotAllowedOutsideLogicExecution{Name: name})
	}
	return acc.dataConnManager.getOrAdd(name, func() (C, errs.Err) {
		dsCont, ok := acc.dataSrcMap[name]
		if !ok {
			var c C
			return c, errs.New(NoDataSrcToCreateDataConn{
				Name:     name,
				TypeName: typeNameOfTypeParam[C](),
			})
		}
		return dsCont.createDataConn[C]()
	})
}

// Run executes a nested business logic function using the DataHub object associated with
// this DataAcc. It type-casts the DataHub object to type D and passes it to the provided
// logic function.
// It returns an error if the DataHub cannot be cast to type D or if the logic function fails.
func (acc *DataAcc) Run[D any](logic func(D) errs.Err) errs.Err {
	data, ok := acc.dataHub.(D)
	if !ok {
		return errs.New(FailToCastDataHub{
			FromTypeName: typeNameOf(acc.dataHub),
			ToTypeName:   typeNameOfTypeParam[D](),
		})
	}

	return logic(data)
}

// Start begins a method chain for executing nested non-transactional business logic functions
// using LogicRun.
func (acc *DataAcc) Start() *LogicRun {
	return newLogicRun(acc, true)
}
