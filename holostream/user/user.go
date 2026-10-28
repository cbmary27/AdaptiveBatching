package user

import (
	"log"

	"github.com/CS-551/HoloStream/api/dataflow"
	batching "github.com/CS-551/HoloStream/batchExperiments/mapFilterPipeline"
)

func DefaultDataflow() *dataflow.Dataflow {
	log.Println("[Job INFO] run kafka map-filter dataflow")
	return batching.KafkaMapFilterDataflow()
}
