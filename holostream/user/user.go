package user

import (
	"log"
	"os"

	"github.com/CS-551/HoloStream/api/dataflow"
	batching "github.com/CS-551/HoloStream/batchExperiments/mapFilterPipeline"
	"github.com/CS-551/HoloStream/batchExperiments/staticBatchingBenchmarks"
	taxiQuery "github.com/CS-551/HoloStream/query/taxi/query"
)

/******************************************************************************
				 This is the user space to define the dataflow
******************************************************************************/

// Default dataflow
func DefaultDataflow() *dataflow.Dataflow {

	// HOLO_QUERY picks which pipeline to run
	if os.Getenv("HOLO_QUERY") == "taxi" {
		log.Println("[Job INFO] run taxi dataflow")
		return taxiQuery.CreateTaxiDataFlow(400)
	}

	if os.Getenv("HOLO_QUERY") == "kafka-map-filter" {
		log.Println("[Job INFO] run kafka-map-filter dataflow")
		return batching.KafkaMapFilterDataflow()
	}

	log.Println("[Job INFO] run keyby baseline dataflow")
	return staticBatchingBenchmarks.Keyby_Baseline_Query()
}
