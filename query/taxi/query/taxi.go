package taxi

import (
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
)

// Define the taxi frequent route dataflow
// Input windowDuration: duration of the tumbling window
func CreateTaxiDataFlow(windowDuration time.Duration) *dataflow.Dataflow {

	// Initialize a new dataflow
	df := dataflow.NewDataflow()

	/**************************************************************************
							1. Define source operator
	- Use TaxiTripFileSource() or TaxiTripSourceForTest() defined in utils.go
	  to create the source operator:
	  - TaxiTripFileSource() reads dataset from csv file. This is for you to
	    test your query with the real-world dataset and is NOT used for
		submission.
	  - TaxiTripSourceForTest() generates the synthetic taxi trip data for test
	    purposes. YOU SHOULD SUBMIT YOUR QUERY USING THIS SOURCE to pass the
		provided test case.
	- Assign timestamp and watermark for the source operator
	  - Use V7 (dropoffDatetime) as the event time.
	  - You can set WatermarkInterval to 200ms and maxAllowedDelay to 0. We
	    will discuss event time and watermark concepts in the following
		discussions and lectures.
	- Set parallelism as 1 for the source operator.
	- Add the source operator to the dataflow.
	**************************************************************************/

	// TODO: your code here

	/**************************************************************************
			    2. Define a FlatMap operator to calculate route IDs
	- Input type: TaxiTrip (defined in models/models.go)
	- Output type: Route (defined in models/models.go)
	- Calculate the cell IDs for pickup and dropoff locations using GetCellID
	  function defined in utils.go.
	- Drop the taxi trip record if either pickup or dropoff location is
	  outside the area of interest.
	- Create a Route object(defined in models/models.go) for each valid taxi
	  trip record. Calculate unique routeId for each route using formula:
	  routeId = 90600*startCellId + endCellId
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	// TODO: your code here

	/**************************************************************************
		   3. Define the tumbling window to calculate route frequency
	- Input type: Route (defined in models/models.go)
	- Output type: tuple.Tuple2[int64, int64] (routeId, routeFrequency)
	- Partition the input stream by routeId (KeyBy function).
	- Define the Aggregator and use ValueState to track/accumulate the frequency
	  of each route within each tumbling window.
	- Define the tumbling window using the KeyBy function, Aggregator, and the
	  passed-in windowDuration as parameters.
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	// TODO: your code here

	/**************************************************************************
		4. Define the tumbling window to calculate top 3 frequent routes
	- Input type: output type you defined in previous tumbling window
	- Output type: tuple.Tuple4[int64,int64, int64, int64] (window ending time
	  and top 3 routeIds in decreasing order).
	- Partition the input stream by window ending time (KeyBy function). You can
	  use t.GetTimestamp() to get window ending time for input t.
	- Define the Aggregator and use ValueState to track the top 3 frequent
	  routes within each tumbling window. If there's not enough routes, you can
	  use routeId 0 to fill the output. If two routes have the same frequency,
	  the route with the smaller RouteId should be ranked higher to ensure
	  deterministic results.
	- Define the tumbling window using the KeyBy function, Aggregator, and the
	  same passed-in windowDuration as parameters.
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	// TODO: your code here

	/**************************************************************************
							5. Define sink operator
	- Input type: output type you defined in previous tumbling window
	- Use the sink function defined in utils.go to create the sink operator:
	  - DummySink(): a do-nothing sink for deployment/testing purpose (Not for
	    submission).
	  - SinkForTest(): a sink function that collects results into a global
	    variable for correctness checking. YOU SHOULD SUBMIT YOUR QUERY
		USING THIS SINK to pass the provided test case.
	- Set parallelism as 1 for the sink operator.
	- Add the sink operator to the dataflow.
	**************************************************************************/

	// TODO: your code here

	/**************************************************************************
						6. Connect the operators using streams
	- Use dataflow.Add1To1Stream function to connect the operators defined in
	  previous steps.
	- Ensure the data types of connected operators match.
	**************************************************************************/

	// TODO: your code here

	return df
}
