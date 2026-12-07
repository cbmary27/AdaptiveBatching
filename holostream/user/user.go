package user

import (
	"log"
	"os"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/batchExperiments/joinPipeline"
	batching "github.com/CS-551/HoloStream/batchExperiments/mapFilterPipeline"
	"github.com/CS-551/HoloStream/batchExperiments/skewPipeline"
	"github.com/CS-551/HoloStream/batchExperiments/staticBatchingBenchmarks"
	"github.com/CS-551/HoloStream/batchExperiments/taxiPipeline"
)

/******************************************************************************
				 This is the user space to define the dataflow
******************************************************************************/

// Default dataflow
func DefaultDataflow() *dataflow.Dataflow {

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

	// Team 8: two-stream join benchmark (trip + location streams joined by replay ID)
	if os.Getenv("HOLO_QUERY") == "join" {
		log.Println("[Job INFO] run join dataflow")
		return joinPipeline.JoinDataflow()
	}

	// Team 8: skewed keyBy benchmark (kafkaSource -> parse x2 -> keyBy device -> aggregate x3 -> sink)
	if os.Getenv("HOLO_QUERY") == "skew" {
		log.Println("[Job INFO] run skew dataflow")
		return skewPipeline.SkewDataflow()
	}

	// Team 8: HOLO_QUERY=keyby (or unset) is the keyby baseline
	log.Println("[Job INFO] run keyby baseline dataflow")
	return staticBatchingBenchmarks.Keyby_Baseline_Query()
}
