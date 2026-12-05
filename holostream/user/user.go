package user

import (
	"log"
	"os"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/batchExperiments/joinPipeline"
	batching "github.com/CS-551/HoloStream/batchExperiments/mapFilterPipeline"
	"github.com/CS-551/HoloStream/batchExperiments/staticBatchingBenchmarks"
	"github.com/CS-551/HoloStream/batchExperiments/taxiPipeline"
)

/******************************************************************************
				 This is the user space to define the dataflow
******************************************************************************/

// Default dataflow
func DefaultDataflow() *dataflow.Dataflow {

	if os.Getenv("HOLO_QUERY") == "join" {
		return joinPipeline.JoinDataflow()
	}

	// HOLO_QUERY picks which pipeline to run
	if os.Getenv("HOLO_QUERY") == "kafka-map-filter" {
		log.Println("[Job INFO] run kafka-map-filter dataflow")
		return batching.KafkaMapFilterDataflow()
	}

	// Team 8: taxi benchmark (kafkaSource -> parse -> clean -> tripMetrics -> routeStats -> sink)
	if os.Getenv("HOLO_QUERY") == "taxi" {
		log.Println("[Job INFO] run taxi dataflow")
		return taxiPipeline.TaxiDataflow()
	}

	log.Println("[Job INFO] run keyby baseline dataflow")
	return staticBatchingBenchmarks.Keyby_Baseline_Query()
}
