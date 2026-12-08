// Copyright (C) 2023-2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

package sabi

import (
	"slices"

	"github.com/sttk/errs"
)

type /* error reasons */ (
	// FailToCreateDataConn represents an error reason indicating that a registered data source
	// encountered an error while attempting to establish or instantiate a new data connection.
	FailToCreateDataConn struct {
		// Name is the registered name of the data source.
		Name string
		// TypeName is the type name of the data connection being created.
		TypeName string
	}

	// CreatedDataConnIsNil represents an error reason indicating that the data source's
	// connection instantiation completed without returning an error, but the returned
	// connection object was nil.
	CreatedDataConnIsNil struct {
		// Name is the registered name of the data source.
		Name string
		// TypeName is the type name of the expected data connection.
		TypeName string
	}

	// FailToCastCreatedDataConn represents an error reason indicating that the DataConn object
	// created by the data source could not be type-cast to the type required by the logic function.
	FailToCastCreatedDataConn struct {
		// Name is the registered name of the data source that created the DataConn object.
		Name string
		// FromTypeName is the actual type name of the DataConn object being cast.
		FromTypeName string
		// ToTypeName is the expected type name of the DataConn that the cast failed to match.
		ToTypeName string
	}
)

// DataSrc is an interface representing a factory or connection pool for data sources
// (such as databases, external APIs, or files) that need initialization and cleanup.
// It manages the lifecycle of the data source before connections are created, and
// provides a way to instantiate connections for transactions.
type DataSrc interface {
	// Setup initializes the data source, such as establishing connection pools or
	// loading configurations. It accepts a pointer to an AsyncGroup to facilitate
	// asynchronous setup tasks in concurrent scenarios. It returns an error if
	// the initialization fails.
	Setup(ag *AsyncGroup) errs.Err

	// Close releases any resources, connections, or files held by the data source
	// during its shutdown phase, preventing resource leaks. It may also be called
	// after Setup has failed or panicked, so it must be safe to call even if Setup
	// completed only partially.
	Close()

	// CreateDataConn instantiates and returns a new DataConn, which represents a
	// database connection or session that can participate in transactions.
	// It returns the connection and an error if the connection cannot be created.
	CreateDataConn() (DataConn, errs.Err)
}

type dataSrcContainer struct {
	name  string
	ds    DataSrc
	local bool
}

func (dsCont *dataSrcContainer) createDataConn[C DataConn]() (C, errs.Err) {
	dc, err := dsCont.ds.CreateDataConn()
	if err.IsNotOk() {
		var c C
		return c, errs.New(FailToCreateDataConn{
			Name:     dsCont.name,
			TypeName: typeNameOfTypeParam[C](),
		}, err)
	}
	if dc == nil {
		var c C
		return c, errs.New(CreatedDataConnIsNil{
			Name:     dsCont.name,
			TypeName: typeNameOfTypeParam[C](),
		})
	}
	c, ok := dc.(C)
	if !ok {
		dc.Close()
		var c C
		return c, errs.New(FailToCastCreatedDataConn{
			Name:         dsCont.name,
			FromTypeName: typeNameOf(dc),
			ToTypeName:   typeNameOfTypeParam[C](),
		})
	}
	return c, errs.Ok()
}

type dataSrcManager struct {
	listUnready []dataSrcContainer // Elements whose .ds is nil are possible.
	listReady   []dataSrcContainer // Elements whose .ds is nil are impossible.
	local       bool
	isAbnormal  bool
}

func newDataSrcManager(local bool) dataSrcManager {
	return dataSrcManager{
		listUnready: make([]dataSrcContainer, 0),
		listReady:   make([]dataSrcContainer, 0),
		local:       local,
		isAbnormal:  false,
	}
}

func (mgr *dataSrcManager) add(name string, ds DataSrc) {
	if mgr.isAbnormal {
		return
	}
	mgr.listUnready = append(mgr.listUnready, dataSrcContainer{local: mgr.local, name: name, ds: ds})
}

func (mgr *dataSrcManager) remove(name string) {
	var firstPanic any

	mgr.listReady = slices.DeleteFunc(mgr.listReady, func(cont dataSrcContainer) bool {
		if cont.name == name {
			if p := closeDataSrcSafely(cont.ds); p != nil && firstPanic == nil {
				firstPanic = p
			}
			return true
		} else {
			return false
		}
	})
	mgr.listUnready = slices.DeleteFunc(mgr.listUnready, func(cont dataSrcContainer) bool {
		return (cont.name == name || cont.ds == nil)
	})

	if firstPanic != nil {
		panic(firstPanic)
	}
}

func (mgr *dataSrcManager) close() {
	var firstPanic any

	for i := len(mgr.listReady) - 1; i >= 0; i-- {
		if p := closeDataSrcSafely(mgr.listReady[i].ds); p != nil && firstPanic == nil {
			firstPanic = p
		}
	}
	mgr.listReady = nil
	mgr.listUnready = nil

	if firstPanic != nil {
		panic(firstPanic)
	}
}

type nullableInt struct {
	value int
	valid bool
}

func makeIndices(n int) []nullableInt {
	r := make([]nullableInt, n)
	for i := range r {
		r[i].value = i
		r[i].valid = true
	}
	return r
}

func (mgr *dataSrcManager) closeOnPanic(indices []nullableInt) {
	mgr.isAbnormal = true

	for i := len(indices) - 1; i >= 0; i-- {
		ni := indices[i]
		if !ni.valid {
			continue
		}
		if mgr.listUnready[ni.value].ds == nil {
			continue
		}
		closeDataSrcSafely(mgr.listUnready[ni.value].ds)
	}

	for i := len(mgr.listReady) - 1; i >= 0; i-- {
		closeDataSrcSafely(mgr.listReady[i].ds)
	}

	mgr.listReady = nil
	mgr.listUnready = nil
}

func (mgr *dataSrcManager) setup() (errors []ErrEntry) {
	if len(mgr.listUnready) == 0 {
		return errors
	}

	var firstPanic any
	ag := AsyncGroup{}

	dedup := make(map[string]struct{}, len(mgr.listReady)+len(mgr.listUnready))
	for i := range mgr.listReady {
		dedup[mgr.listReady[i].name] = struct{}{}
	}

	for i := range mgr.listUnready {
		if mgr.listUnready[i].ds == nil {
			continue
		}
		if _, ok := dedup[mgr.listUnready[i].name]; ok {
			mgr.listUnready[i].ds = nil
			continue
		}
		dedup[mgr.listUnready[i].name] = struct{}{}

		ag.name = mgr.listUnready[i].name
		ag.index = i
		err, p := callSafely(&ag, PanicInSetup, mgr.listUnready[i].ds.Setup)
		if p != nil && firstPanic == nil {
			firstPanic = p
		}
		if err.IsNotOk() {
			ag.addErr(ag.index, ag.name, err)
			break
		}
	}

	nDone := ag.index + 1
	errors = ag.join()

	if firstPanic != nil {
		mgr.closeOnPanic(makeIndices(nDone))
		panic(firstPanic)
	}

	if len(errors) == 0 {
		for i := range mgr.listUnready {
			if mgr.listUnready[i].ds != nil {
				mgr.listReady = append(mgr.listReady, mgr.listUnready[i])
			}
		}
		mgr.listUnready = nil
		return errors
	}

	for i := nDone - 1; i >= 0; i-- {
		if mgr.listUnready[i].ds == nil {
			continue
		}
		if p := closeDataSrcSafely(mgr.listUnready[i].ds); p != nil && firstPanic == nil {
			firstPanic = p
		}
	}

	if firstPanic != nil {
		mgr.closeOnPanic(nil)
		panic(firstPanic)
	}

	return errors
}

func (mgr *dataSrcManager) setupWithOrder(names []string) (errors []ErrEntry) {
	if len(mgr.listUnready) == 0 {
		return errors
	}

	orderedNames := make([]string, 0, len(names))
	indexMap := make(map[string]int, len(names))
	for _, nm := range names {
		if _, ok := indexMap[nm]; !ok {
			indexMap[nm] = len(orderedNames)
			orderedNames = append(orderedNames, nm)
		}
	}
	cap := max(len(orderedNames), len(mgr.listUnready))
	orderedIndexes := make([]nullableInt, len(orderedNames), cap)

	dedup := make(map[string]struct{}, len(mgr.listReady)+len(mgr.listUnready))
	for i := range mgr.listReady {
		dedup[mgr.listReady[i].name] = struct{}{}
	}

	for listIndex := range mgr.listUnready {
		if mgr.listUnready[listIndex].ds == nil {
			continue
		}
		nm := mgr.listUnready[listIndex].name
		if _, ok := dedup[nm]; ok {
			mgr.listUnready[listIndex].ds = nil
			continue
		}
		dedup[nm] = struct{}{}

		if orderIndex, ok := indexMap[nm]; ok {
			orderedIndexes[orderIndex].value = listIndex
			orderedIndexes[orderIndex].valid = true
			delete(indexMap, nm)
		} else {
			orderedIndexes = append(orderedIndexes, nullableInt{value: listIndex, valid: true})
		}
	}

	nDone := 0
	var firstPanic any
	ag := AsyncGroup{}

	for orderIndex, nullableListIndex := range orderedIndexes {
		nDone = orderIndex + 1
		if !nullableListIndex.valid {
			continue
		}
		listIndex := nullableListIndex.value
		//if mgr.listUnready[listIndex].ds == nil { // impossible
		//	continue
		//}
		ag.name = mgr.listUnready[listIndex].name
		ag.index = listIndex
		err, p := callSafely(&ag, PanicInSetup, mgr.listUnready[listIndex].ds.Setup)
		if p != nil && firstPanic == nil {
			firstPanic = p
		}
		if err.IsNotOk() {
			ag.addErr(ag.index, ag.name, err)
			break
		}
	}

	errors = ag.join()

	if firstPanic != nil {
		mgr.closeOnPanic(orderedIndexes[0:nDone])
		panic(firstPanic)
	}

	if len(errors) == 0 {
		for _, nullableListIndex := range orderedIndexes {
			if !nullableListIndex.valid {
				continue
			}
			listIndex := nullableListIndex.value
			//if mgr.listUnready[listIndex].ds == nil { // impossible
			//  continue
			//}
			mgr.listReady = append(mgr.listReady, mgr.listUnready[listIndex])
		}
		mgr.listUnready = nil
		return errors
	}

	for orderIndex := nDone - 1; orderIndex >= 0; orderIndex-- {
		nullableListIndex := orderedIndexes[orderIndex]
		if !nullableListIndex.valid {
			continue
		}
		listIndex := nullableListIndex.value
		//if mgr.listUnready[listIndex].ds == nil { // impossible
		//  continue
		//}
		if p := closeDataSrcSafely(mgr.listUnready[listIndex].ds); p != nil && firstPanic == nil {
			firstPanic = p
		}
	}

	if firstPanic != nil {
		mgr.closeOnPanic(nil)
		panic(firstPanic)
	}

	return errors
}

func (mgr *dataSrcManager) copyDsReadyToMap(contMap map[string]dataSrcContainer) {
	for i := range mgr.listReady {
		contPtr := &mgr.listReady[i]
		contMap[contPtr.name] = *contPtr
	}
}

func (mgr *dataSrcManager) getReadyDs(name string) (dataSrcContainer, bool) {
	for i := 0; i < len(mgr.listReady); i++ {
		if mgr.listReady[i].name == name {
			return mgr.listReady[i], true
		}
	}
	return dataSrcContainer{}, false
}
