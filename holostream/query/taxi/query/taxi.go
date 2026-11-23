package taxi

import (
	"sort"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	timestampAssigner "github.com/CS-551/HoloStream/api/timestampAssigner"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/query/taxi/models"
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

	//using the test source function
	TaxiTripSource := taxiSource()
	// TaxiTripSource := TaxiTripFileSource()

	//assigning timestamp from the TimestampAssigner defined in timestampAssigner.go
	//since the function for assigning timestamp and watermark requires input of type tsAssigner
	tsAssigner := timestampAssigner.NewTimestampAssigner[*models.TaxiTrip](
		func(t *models.TaxiTrip) int64 {
			return t.V7
		},
	)

	//setting parallelism to 1
	TaxiTripSource.SetParallelism(1)
	//assigning timestamp
	//api from source.go
	TaxiTripSource.AssignTimestampAndWatermark(
		//setting the event timestamp for each taxi trip
		tsAssigner,
		//setting watermark interval to 200ms and max allowed delay to 0
		200*time.Millisecond,
		0,
	)

	//adding the source to the dataflow
	dataflow.AddOperator(df, TaxiTripSource)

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

	flatMap_routeID := dataflow.NewFlatmap[*models.TaxiTrip, *models.Route](
		//operator name
		"RouteID_FlatMap",
		//function which has the execution logic for the flatmap operator
		func(t *models.TaxiTrip, co collector.Collector) {

			//calculate the startID with the pickup lon and lan
			startCellId, isValid := GetCellID(t.V11, t.V12)
			//calculate the endID with the dropoff lon and lan
			endCellId, isEndValid := GetCellID(t.V13, t.V14)

			if !isValid || !isEndValid {
				//drop the record
				return
			}

			//else we continue with the logic

			//calculating routeID
			routeID := 90600*startCellId + endCellId

			//initializing a route object and keeping placeholder values for now
			routeObj := &models.Route{
				V1: startCellId,
				V2: endCellId,
				V3: routeID,
			}
			//output the route object into the stream
			co.Emit(routeObj)
		},
	)

	flatMap_routeID.SetParallelism(1)
	//adding the flatmap operator to the dataflow
	dataflow.AddOperator(df, flatMap_routeID)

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

	//tumbling windows - the windows don't overlap
	//fixed size windows

	//defining the key assigner for the tumbling window
	keyAssigner := ka.NewKeyAssigner(
		func(in *models.Route) int64 {
			return in.V3
		},
	)

	//defining the aggregator for the tumbling window
	windowAggregator := dataflow.NewAggregator(

		func() *stateType.ValueState[*tuple.Tuple2[int64, int64]] {
			return stateType.NewValueState(tuple.NewTuple2(int64(0), int64(0)))
		},

		//acc is the current state of the accumulator, route is the new input record
		func(acc *stateType.ValueState[*tuple.Tuple2[int64, int64]], route *models.Route) *stateType.ValueState[*tuple.Tuple2[int64, int64]] {
			val, _ := acc.Get()
			//set the routeId
			val.V1 = route.V3
			//increment the frequency
			val.V2 += 1
			acc.Set(val)
			return acc
		},

		//returning (routeId, frequency)
		func(acc *stateType.ValueState[*tuple.Tuple2[int64, int64]]) *tuple.Tuple2[int64, int64] {
			val, _ := acc.Get()
			return val
		},

		nil,

		// //summing up accumulators
		// func(acc1 *stateType.ValueState[*tuple.Tuple2[int64, int64]], acc2 *stateType.ValueState[*tuple.Tuple2[int64, int64]]) *stateType.ValueState[*tuple.Tuple2[int64, int64]] {
		// 	val1, _ := acc1.Get()
		// 	val2, _ := acc2.Get()
		// 	//summing up the frquencies for the same routeID
		// 	val1.V2 += val2.V2
		// 	acc1.Set(val1)
		// 	return acc1
		// },
	)

	//defining the tumbling window operator
	tumblingWindow1 := dataflow.NewTumblingWindow(
		"tumblingWindow1",
		keyAssigner,
		windowAggregator,
		windowDuration, //about this, its from the example in the README
	)
	tumblingWindow1.SetParallelism(1)
	dataflow.AddOperator(df, tumblingWindow1)

	//two functions
	//calculare route frequency
	//statetype
	//valuestate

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
	  the route with the larger RouteId should be ranked higher to ensure
	  deterministic results.
	- Define the tumbling window using the KeyBy function, Aggregator, and the
	  same passed-in windowDuration as parameters.
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	// TODO: your code here

	//defining the key assigner for the tumbling window
	keyAssigner2 := ka.NewKeyAssigner(
		func(in *tuple.Tuple2[int64, int64]) int64 {
			return in.GetTimestamp()
		},
	)

	//defining the aggregator for the tumbling window
	//need to find a way to find the top three in the window
	//keep a running maximum of the top three
	//as each record comes in, compare with the top three maximums stored

	//can use something akin to a list of lists
	//valueState only allows tuple
	//the state can be a container of tuple2 records + ned

	//using tuple7 with int64 now because earlier test failed with unsupported pointer type inside
	//*cannot use tuple inside of a tuple

	windowAggregator2 := dataflow.NewAggregator(

		//newFunc
		//initial state
		//can use the tuple4 to store the state
		func() *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]] {
			return stateType.NewValueState(
				tuple.NewTuple7(
					int64(0), //timestamp
					int64(0), //routeID 1
					int64(0), //frquency 1
					int64(0), // and so on for 2 and 3 ...
					int64(0),
					int64(0),
					int64(0),
				),
			)
		},

		//addFunc
		func(acc *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]], prevResult *tuple.Tuple2[int64, int64]) *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]] {

			//getting the current state value
			val, _ := acc.Get()

			//creating a temp list which ahs the current top 3 + the input from the previous window
			//should be okay using tuple2 here since its not passed between operators
			temp_list := []*tuple.Tuple2[int64, int64]{
				tuple.NewTuple2(val.V2, val.V3),
				tuple.NewTuple2(val.V4, val.V5),
				tuple.NewTuple2(val.V6, val.V7),
				prevResult,
			}

			//then we sort with respect to the frequency
			//*Slice is used to tell sort - largest frequency first and if equal, then with highest routeID
			sort.Slice(temp_list, func(i, j int) bool {
				if temp_list[i].V2 != temp_list[j].V2 {
					return temp_list[i].V2 > temp_list[j].V2
				}
				return temp_list[i].V1 > temp_list[j].V1
			})

			//setting the timestamp
			val.V1 = prevResult.GetTimestamp()
			//then we can take the top 3 from the list, which is now in order
			val.V2 = temp_list[0].V1
			val.V3 = temp_list[0].V2
			val.V4 = temp_list[1].V1
			val.V5 = temp_list[1].V2
			val.V6 = temp_list[2].V1
			val.V7 = temp_list[2].V2

			acc.Set(val)
			return acc
		},

		//outFunc
		//returning the result in the correct output shape
		func(acc *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]]) *tuple.Tuple4[int64, int64, int64, int64] {
			val, _ := acc.Get()

			return tuple.NewTuple4(val.V1, val.V2, val.V4, val.V6)
		},

		nil,

		//mergeFunc
		//same logic as addFunc but now we compare between the values of the two states
		// func(acc1 *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]], acc2 *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]]) *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]] {
		// 	val1, _ := acc1.Get()
		// 	val2, _ := acc2.Get()

		// 	temp_list := []*tuple.Tuple2[int64, int64]{
		// 		tuple.NewTuple2(val1.V2, val1.V3),
		// 		tuple.NewTuple2(val1.V4, val1.V5),
		// 		tuple.NewTuple2(val1.V6, val1.V7),
		// 		tuple.NewTuple2(val2.V2, val2.V3),
		// 		tuple.NewTuple2(val2.V4, val2.V5),
		// 		tuple.NewTuple2(val2.V6, val2.V7),
		// 	}

		// 	sort.Slice(temp_list, func(i, j int) bool {
		// 		if temp_list[i].V2 != temp_list[j].V2 {
		// 			return temp_list[i].V2 > temp_list[j].V2
		// 		}
		// 		return temp_list[i].V1 > temp_list[j].V1
		// 	})

		// 	//both have the same timestamp, since they are from the same window
		// 	val1.V1 = val2.V1
		// 	val1.V2 = temp_list[0].V1
		// 	val1.V3 = temp_list[0].V2
		// 	val1.V4 = temp_list[1].V1
		// 	val1.V5 = temp_list[1].V2
		// 	val1.V6 = temp_list[2].V1
		// 	val1.V7 = temp_list[2].V2

		// 	acc1.Set(val1)
		// 	return acc1
		// },
	)

	//defining the tumbling window operator
	tumblingWindow2 := dataflow.NewTumblingWindow(
		"tumblingWindow2",
		keyAssigner2,
		windowAggregator2,
		windowDuration,
	)
	tumblingWindow2.SetParallelism(1)
	dataflow.AddOperator(df, tumblingWindow2)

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

	sink := SinkForTest()

	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	/**************************************************************************
						6. Connect the operators using streams
	- Use dataflow.Add1To1Stream function to connect the operators defined in
	  previous steps.
	- Ensure the data types of connected operators match.
	**************************************************************************/

	// TODO: your code here

	dataflow.Add1To1Stream(df, TaxiTripSource, flatMap_routeID)
	dataflow.Add1To1Stream(df, flatMap_routeID, tumblingWindow1)
	dataflow.Add1To1Stream(df, tumblingWindow1, tumblingWindow2)
	dataflow.Add1To1Stream(df, tumblingWindow2, sink)

	return df
}
