package taxi

import (
	"log"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
)

// Team 8: the taxi query with the sample trips repeated REPEAT_COPIES times
// (timestamps shifted by REPEAT_SHIFT per copy) at about 4800 trips/s, so
// batches fill and network buffers grow. Each copy should give the
// SampleResults windows shifted by rep*REPEAT_SHIFT.

// ***How the batch size is changed: HOLO_BATCH_SCHEDULE is read by every
// collector when it is set up (startTestBatchSchedule in
// api/collector/batchSize.go). With an interval like 2s, each collector
// starts at the config batch size (32KB) and calls SetBatchSize every
// interval: 64KB after 2s, 128KB after 4s. Batches bigger than the current
// network buffer make the sender and receiver buffers grow
// (32KB -> 64KB -> 128KB). HOLO_BATCH_SCHEDULE=0 or unset keeps 32KB.

func TestTaxiRate(t *testing.T) {
	Results = make([]tuple.Tuple4[
		int64, int64, int64, int64,
	], 0)

	// Use the repeated source
	taxiSource = TaxiTripRepeatedSourceForTest
	defer func() { taxiSource = TaxiTripSourceForTest }()

	//************************************************************
	// DEPLOYMENT
	//************************************************************
	done := make(chan struct{})
	log.Println("[E2E] Starting the deployment")
	config := configuration.Default()
	numWorkers := 5
	start := time.Now()
	_, workers, _ := testutils.DeployJob(numWorkers, TaxiTest, config)

	var sink dataflow.Operator
	for _, w := range workers {
		if w.AssignedTask.IsSink() {
			sink = w.AssignedTask
			break
		}
	}
	// The last trip of the last copy
	expectedWM := int64((REPEAT_COPIES-1)*REPEAT_SHIFT + 1200)
	go testutils.MonitorEndOfTest(sink, done, expectedWM)

	<-done
	log.Printf("[E2E] Test completed, %d trips in %.2fs",
		REPEAT_COPIES*len(SampleInput), time.Since(start).Seconds())

	//************************************************************
	// CHECK CORRECTNESS
	//************************************************************

	// Expected: SampleResults shifted by rep*REPEAT_SHIFT for every copy
	expectedMap := make(map[int64]tuple.Tuple3[int64, int64, int64])
	for rep := 0; rep < REPEAT_COPIES; rep++ {
		for _, e := range SampleResults {
			expectedMap[e.V1+int64(rep)*REPEAT_SHIFT] = *tuple.NewTuple3(e.V2, e.V3, e.V4)
		}
		// The trip at 1200 is alone in window [1200,1600), which the next copy's
		// watermark closes (never closed in TestTaxiCorrectness)
		if rep < REPEAT_COPIES-1 {
			expectedMap[int64(rep+1)*REPEAT_SHIFT] = *tuple.NewTuple3[int64, int64, int64](27373995, 0, 0)
		}
	}
	actualMap := make(map[int64]tuple.Tuple3[int64, int64, int64])
	for _, r := range Results {
		if _, dup := actualMap[r.V1]; dup {
			t.Errorf("Duplicate result for window ending %d", r.V1)
		}
		actualMap[r.V1] = *tuple.NewTuple3(r.V2, r.V3, r.V4)
	}

	missing, wrong := 0, 0
	for window, exp := range expectedMap {
		got, ok := actualMap[window]
		if !ok {
			missing++
			if missing <= 5 {
				t.Errorf("Missing result for window ending %d", window)
			}
			continue
		}
		if got != exp {
			wrong++
			if wrong <= 5 {
				t.Errorf("Incorrect result for window ending %d: expected %v, got %v",
					window, exp, got)
			}
		}
	}
	// Windows not in SampleResults (for example [1200,1600) of each copy)
	extra := 0
	for window, got := range actualMap {
		if _, ok := expectedMap[window]; !ok {
			extra++
			if extra <= 5 {
				log.Printf("[E2E] Extra result for window ending %d: %v", window, got)
			}
		}
	}
	log.Printf("[E2E] Results %d, expected %d, missing %d, wrong %d, extra %d",
		len(Results), len(expectedMap), missing, wrong, extra)
	if extra > 0 {
		t.Errorf("%d results for windows not in the expected results", extra)
	}

	//************************************************************
	// CLEANUP
	//************************************************************

	testutils.CleanUpDataFolder()
}
