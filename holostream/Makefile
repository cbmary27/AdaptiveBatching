
PROTO_DIR := ./internal/grpc
PROTO_FILES := $(wildcard $(PROTO_DIR)/*.proto)

# Build binaries
build: build_worker build_coordinator build_client build_kafka_producer build_baseline_producer build_spike_producer build_batching_producer build_taxi_producer build_bench_producer

build_worker: cmd/worker/worker.go
	go build -o ./bin/worker cmd/worker/worker.go

build_coordinator: cmd/coordinator/coordinator.go
	go build -o ./bin/coordinator cmd/coordinator/coordinator.go

build_client: cmd/client/client.go
	go build -o ./bin/client cmd/client/client.go

build_kafka_producer: cmd/kafkaProducer/kafkaProducer.go
	go build -o ./bin/kafkaProducer cmd/kafkaProducer/kafkaProducer.go

build_baseline_producer: batchExperiments/staticBatchingBenchmarks/producer/producer.go
	go build -o ./bin/baselineProducer ./batchExperiments/staticBatchingBenchmarks/producer

build_spike_producer: batchExperiments/staticBatchingBenchmarks/spike_Load/spike_producer.go
	go build -o ./bin/spikeProducer ./batchExperiments/staticBatchingBenchmarks/spike_Load

build_batching_producer: batchExperiments/mapFilterPipeline/producer/producer.go
	go build -o ./bin/batchingProducer ./batchExperiments/mapFilterPipeline/producer

# Team 8: name used by scripts/batching/run_kmf.sh
build_mapfilter_producer: build_batching_producer

build_taxi_producer: batchExperiments/taxiPipeline/producer/producer.go
	go build -o ./bin/taxiProducer ./batchExperiments/taxiPipeline/producer

# Team 8: one producer with load phases for every benchmark pipeline
# (used by scripts/experiments/)
build_bench_producer: cmd/benchProducer/benchProducer.go
	go build -o ./bin/benchProducer ./cmd/benchProducer

build_skew_producer: batchExperiments/skewPipeline/producer/producer.go
	go build -o ./bin/skewProducer ./batchExperiments/skewPipeline/producer

# Team 8: readings file for the experiment harness (scripts/experiments/pipelines/skew.env)
skew_data: build_skew_producer
	mkdir -p data
	./bin/skewProducer -out data/skew_hot80.csv -records 500000 -devices 10000 -hot 0.8@2

# Team 8: two producers (trip + location sides) for the join benchmark
# (used by scripts/batching/run_join_mn.sh)
build_join_producer: batchExperiments/joinPipeline/producer/producer.go
	go build -o ./bin/joinProducer ./batchExperiments/joinPipeline/producer

# Build gRPC
pb: $(PROTO_FILES)
	protoc \
		--go_out=. \
		--go_opt=paths=source_relative \
		--go-grpc_out=. \
		--go-grpc_opt=paths=source_relative \
		$^

# Clean
clean:
	rm -rf ./bin

clean_pb:
	rm -rf ./internal/controlplane/*.pb.go