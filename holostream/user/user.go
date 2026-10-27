package user

import (
	"log"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/batchExperiments/staticBatchingBenchmarks"
)

/******************************************************************************
				 This is the user space to define the dataflow
******************************************************************************/

// Default dataflow
func DefaultDataflow() *dataflow.Dataflow {

	log.Println("[Job INFO] run keyby baseline dataflow")
	return staticBatchingBenchmarks.Keyby_Baseline_Query()
}
