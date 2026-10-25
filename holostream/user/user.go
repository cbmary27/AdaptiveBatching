package user

import (
	"log"
	"os"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/query/batching"
	"github.com/CS-551/HoloStream/query/examples"
)

func DefaultDataflow() *dataflow.Dataflow {

	name := os.Getenv("HOLO_QUERY")
	log.Printf("[Job INFO] run dataflow %q", name)

	switch name {
	case "kafka-map-filter":
		return batching.KafkaMapFilterDataflow()
	default:
		return examples.Example_Count_Query()
	}
}