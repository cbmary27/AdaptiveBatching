package main

import (
	"flag"
	"github.com/CS-551/HoloStream/api/collector"
	j "github.com/CS-551/HoloStream/batchExperiments/joinPipeline"
	taxi "github.com/CS-551/HoloStream/batchExperiments/taxiPipeline"
	kk "github.com/CS-551/HoloStream/kafka"
	"log"
	"math"
	"time"
)

func main() {
	topic := flag.String("topic", "join-trips", "Kafka topic")
	side := flag.String("side", "trip", "trip or payment")
	phases := flag.String("phases", "10000:60s", "rate:duration,... per stream")
	startNS := flag.Int64("start-ns", 0, "common Unix nanosecond start")
	flag.Parse()
	ps, e := taxi.ParsePhases(*phases)
	if e != nil {
		log.Fatal(e)
	}
	if *side != "trip" && *side != "payment" {
		log.Fatal("invalid side")
	}
	for _, p := range ps {
		if math.IsNaN(p.Rate) || math.IsInf(p.Rate, 0) {
			log.Fatal("invalid rate")
		}
	}
	p := kk.NewKafkaProducer[*j.Record](*topic, 0, 1, kk.DefaultKafkaProducerConfig(), func(out collector.Collector) {
		start := time.Now()
		if *startNS > 0 {
			start = time.Unix(0, *startNS)
			time.Sleep(time.Until(start))
		}
		var seq int64
		var offset time.Duration
		for i, ph := range ps {
			n := int64(math.Round(ph.Rate * ph.Duration.Seconds()))
			phaseStart := start.Add(offset)
			log.Printf("[PHASE] %d side=%s rate=%.0f duration=%s target=%d", i+1, *side, ph.Rate, ph.Duration, n)
			var sent int64
			for elapsed := time.Duration(0); elapsed < ph.Duration; {
				elapsed = min(elapsed+10*time.Millisecond, ph.Duration)
				time.Sleep(time.Until(phaseStart.Add(elapsed)))
				target := int64(math.Round(ph.Rate * elapsed.Seconds()))
				for sent < target {
					d, t := j.TripValues(seq)
					if *side == "payment" {
						d = j.PaymentValue(seq)
						t = 1 + seq%3
					}
					out.Emit(&j.Record{V1: time.Now().UnixNano(), V2: seq, V3: d, V4: t})
					seq++
					sent++
				}
			}
			offset += ph.Duration
		}
		log.Printf("[WORKLOAD] side=%s records_emitted=%d elapsed=%s", *side, seq, time.Since(start))
	})
	p.Run()
}
