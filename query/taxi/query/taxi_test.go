package taxi

import (
	"log"
	"testing"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
)

// [Note] UPDATE THE QUERY ACCORDINGLY IN THIS FILE IF Taxi LOGIC CHANGES

// In this test, we use a fixed input set to test the correctness of taxi, by
// comparing output of the query with expected results

// type TaxiTrip = tuple.Tuple14[
// string,  // V1: medallion
// string,  // V2: hackLicense
// string,  // V3: vendorID
// int64,   // V4: rateCode
// string,  // V5: storeAndFwdFlag
// int64,   // V6: pickupDatetime
// int64,   // V7: dropoffDatetime
// int64,   // V8: passengerCount
// int64,   // V9: tripTimeSecs
// float64, // V10: tripDistance
// float64, // V11: pickupLongitude
// float64, // V12: pickupLatitude
// float64, // V13: dropoffLongitude
// float64, // V14: dropoffLatitude
// ]

func TestTaxiCorrectness(t *testing.T) {
	Results = make([]tuple.Tuple4[
		int64, int64, int64, int64,
	], 0)

	//************************************************************
	// DEPLOYMENT
	//************************************************************
	// Sync channel to signal the end of the test
	done := make(chan struct{})
	log.Println("[E2E] Starting the deployment")
	config := configuration.Default()
	numWorkers := 5
	_, workers, _ := testutils.DeployJob(numWorkers, TaxiTest, config)

	// Monitor Sink watermark progress to detect the end of the test
	var sink dataflow.Operator
	for _, w := range workers {
		if w.AssignedTask.IsSink() {
			sink = w.AssignedTask
			break
		}
	}
	expectedWM := int64(1200)
	// Wait till we receive the ending watermark
	go testutils.MonitorEndOfTest(sink, done, expectedWM)

	// Wait for the test to be compeleted
	<-done
	log.Println("[E2E] Test completed")

	//************************************************************
	// CHECK CORRECTNESS
	//************************************************************

	// Check number of result
	expectedCount := len(SampleResults)
	if len(Results) != expectedCount {
		t.Errorf(
			"Incorrect amount of results=%d, expect=%d",
			len(Results),
			expectedCount,
		)
	}

	// Check if the result exists
	for i, r := range Results {
		if SampleResults[i].V1 != r.V1 ||
			SampleResults[i].V2 != r.V2 ||
			SampleResults[i].V3 != r.V3 ||
			SampleResults[i].V4 != r.V4 {
			t.Errorf(
				"Incorrect result, expected %v, got %v ",
				SampleResults[i],
				r,
			)
		}
	}
	log.Println("Actual results:", Results)

	//************************************************************
	// CLEANUP
	//************************************************************

	testutils.CleanUpDataFolder()
}

func TaxiTest() *dataflow.Dataflow {
	return CreateTaxiDataFlow(400)
}
