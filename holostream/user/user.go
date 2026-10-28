package user

import (
	"log"

	"github.com/CS-551/HoloStream/api/dataflow"
	batching "github.com/CS-551/HoloStream/batchExperiments/mapFilterPipeline"
)

/******************************************************************************
				 This is the user space to define the dataflow
******************************************************************************/

func DefaultDataflow() *dataflow.Dataflow {
	log.Println(
		"[Job INFO] run shared Kafka map-filter pipeline (parallelism 1 by default)",
	)

	return batching.KafkaMapFilterDataflow()
}